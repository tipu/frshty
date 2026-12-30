import json
import pathlib
import shutil
import subprocess

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import web.pages as pages

HARNESS = r"""
const src = require("fs").readFileSync("templates/work.html", "utf8");
const script = src.slice(src.lastIndexOf("<script>") + 8, src.lastIndexOf("</script>"));
let options = null, wide = true;
global.frshtyApp = o => { options = o; return { component() { return this; }, mount() {} }; };
global.PasteImages = { tray: () => ({}), pending: () => false };
global.localStorage = { getItem: () => null, setItem() {} };
global.location = { search: "", href: "http://board.test/tasks", origin: "http://board.test" };
global.history = { state: null, replaceState(s, t, url) { location.href = String(url); location.search = url.search; } };
global.window = { matchMedia: () => ({ matches: wide }) };
global.document = { querySelector: () => null };
new Function(script)();
function board() {
  const vm = Object.assign({ $nextTick() {}, $refs: {} }, options.data());
  for (const [k, f] of Object.entries(options.methods)) vm[k] = f.bind(vm);
  for (const [k, f] of Object.entries(options.computed)) Object.defineProperty(vm, k, { get: () => f.call(vm) });
  vm.refresh = vm.loadThreads = () => {};
  return vm;
}
const out = {};
const vm = board();
out.order = vm.groupOrder;
vm.groups = Object.assign(vm.groups, { needs_you: [{ id: 1, peer: "" }], needs_ack: [{ id: 2, peer: "" }, { id: 2, peer: "labsite" }],
                                       agent_working: [{ id: 9, peer: "" }] });
const click = (it, extra) => { let stopped = false; vm.onTitle(Object.assign({ button: 0, preventDefault() { stopped = true; } }, extra), it); return stopped; };
out.modified = [click({ id: 2, peer: "" }, { ctrlKey: true }), vm.openKey];
wide = false; out.narrow = [click({ id: 2, peer: "" }), vm.openKey]; wide = true;
out.plain = [click({ id: 2, peer: "" }), vm.openKey, vm.paneSrc];
vm.advancePane({ id: 1, peer: "" });
out.otherFiled = vm.openKey;
const pane = {};
vm.$refs = { pane: { contentWindow: pane } };
const file = (id, peer, source, origin) => vm.onPaneMessage({ origin: origin || location.origin, source, data: { frshtyTask: "filed", id, peer } });
file(2, "", {}); out.foreignSource = vm.openKey;
file(2, "", pane, "http://evil.test"); out.foreignOrigin = vm.openKey;
file(2, "", pane); out.next = [vm.openKey, vm.paneSrc, vm.groups.needs_ack.length, location.href];
const restored = board(); restored.restorePane(); out.restored = restored.openKey;
file(2, "labsite", pane); out.previous = vm.openKey;
file(1, "", pane); out.empty = [vm.openKey, location.href];
vm.authReports = { "": { rows: [{ state: "ok" }] } }; vm.diskReports = { "": { high: false, suggestions: [{}] } };
out.healthy = [vm.authShown.length, vm.diskShown.length];
vm.showHealth = true; out.healthyAsked = [vm.authShown.length, vm.diskShown.length]; vm.showHealth = false;
vm.authReports = { "": { rows: [{ state: "ok" }, { state: "broken" }] } }; vm.diskReports = { "": { high: true, suggestions: [] } };
out.broken = [vm.authShown.length, vm.diskShown.length];
out.brokenRows = [vm.authShown[0].broken, vm.authShown[0].shown.map(r => r.state)];
const early = board();
early.refresh = options.methods.refresh.bind(early); early._refreshSeq = 0; early.syncIntake = () => {};
early.fetchSource = async peer => ({ peer, error: "", data: { groups: { needs_ack: [{ id: 5 }, { id: 6 }] } } });
location.search = "?open=5";
out.earlyBefore = early.openKey;
early.refresh().then(() => {
out.earlyAfter = early.openKey;
const up = board();
up.instanceName = up.boardInstance = "quartz";
up.localMeta = { projects: [], agents: ["claude", "codex"], slackAvailable: false, personalLoaded: true };
out.composer = [up.composeShown, (up.intakeAgent = "codex", up.composeShown)];
out.composerWithoutHost = [early.targetMeta.personalLoaded, early.composeShown];
console.log(JSON.stringify(out));
});
"""


@pytest.fixture(scope="module")
def board():
    node = shutil.which("node")
    if not node:
        pytest.skip("node is not installed")
    run = subprocess.run([node, "-e", HARNESS], capture_output=True, text=True)
    assert run.returncode == 0, run.stderr
    return json.loads(run.stdout)


class TestReadingPane:
    def test_the_groups_that_wait_on_the_operator_come_first(self, board):
        assert board["order"][:3] == ["needs_you", "needs_ack", "proposed"]

    def test_a_plain_click_in_a_wide_window_opens_the_pane(self, board):
        assert board["plain"] == [True, "local#2", "/tasks/2?embed=1"]

    def test_a_modified_click_or_a_narrow_window_follows_the_link(self, board):
        assert board["modified"] == [False, ""]
        assert board["narrow"] == [False, ""]

    def test_filing_another_task_keeps_the_open_one(self, board):
        assert board["otherFiled"] == "local#2"

    def test_the_board_ignores_a_message_that_is_not_from_its_pane(self, board):
        assert board["foreignSource"] == "local#2"
        assert board["foreignOrigin"] == "local#2"

    def test_filing_the_open_task_opens_the_next_one(self, board):
        key, src, left, url = board["next"]
        assert key == "labsite#2"
        assert src == "/tasks/2?peer=labsite&embed=1"
        assert left == 1
        assert url == "http://board.test/tasks?open=labsite%3A2"

    def test_a_reload_restores_the_open_task(self, board):
        assert board["restored"] == "labsite#2"

    def test_the_last_row_goes_back_and_an_empty_queue_closes_the_pane(self, board):
        assert board["previous"] == "local#1"
        assert board["empty"] == ["", "http://board.test/tasks"]


    def test_the_pane_restores_only_after_the_board_loads(self, board):
        assert board["earlyBefore"] == ""
        assert board["earlyAfter"] == "local#5"

    def test_the_project_choices_show_when_the_default_host_is_down(self, board):
        assert board["composerWithoutHost"] == [False, True]

    def test_a_saved_agent_that_is_not_the_default_always_shows(self, board):
        assert board["composer"] == [False, True]


@pytest.mark.parametrize("page", sorted(p.name for p in pathlib.Path("templates").glob("*.html")
                                        if ':features="features"' in p.read_text()
                                        and not p.name.startswith("redesign_")))
def test_every_page_gives_the_rail_its_features(page):
    text = pathlib.Path("templates", page).read_text()
    assert "cfg.features" in text or "config.features" in text or ".features ||" in text


class TestHealthReports:
    def test_a_healthy_report_shows_only_on_request(self, board):
        assert board["healthy"] == [0, 0]
        assert board["healthyAsked"] == [1, 1]

    def test_a_problem_always_shows(self, board):
        assert board["broken"] == [1, 1]

    def test_an_alert_lists_only_the_broken_sign_ins(self, board):
        assert board["brokenRows"] == [1, ["broken"]]


class TestHome:
    def _get(self, monkeypatch, features):
        app = FastAPI()
        app.include_router(pages.router)
        monkeypatch.setattr(pages, "_config", {"features": features})
        return TestClient(app, follow_redirects=False).get("/")

    @pytest.mark.parametrize("features", [{}, {"tickets": False}])
    def test_the_root_opens_tasks_when_tickets_are_off(self, monkeypatch, features):
        r = self._get(monkeypatch, features)
        assert (r.status_code, r.headers["location"]) == (307, "/tasks")

    def test_the_root_keeps_the_feed_when_tickets_are_on(self, monkeypatch):
        r = self._get(monkeypatch, {"tickets": True})
        assert r.status_code == 200
        assert "<title>" in r.text


def test_the_detail_page_reports_to_the_board_only_in_the_pane():
    page = pathlib.Path("templates/work_detail.html").read_text()
    assert ':bare="embed"' in page
    assert "if (!this.embed) return;" in page
    assert 'const FILED_ACTIONS = ["ack", "archive", "decline", "cancel"];' in page
