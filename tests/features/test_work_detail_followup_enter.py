import json
import pathlib
import shutil
import subprocess

import pytest

HARNESS = r"""
const src = require("fs").readFileSync("templates/work_detail.html", "utf8");
const script = src.slice(src.lastIndexOf("<script>") + 8, src.lastIndexOf("</script>"));
let options = null;
global.frshtyApp = o => { options = o; return { config: {}, component() { return this; }, mount() {} }; };
global.PasteImages = { tray: () => ({}), submitBlock: () => "", payload: () => [] };
global.localStorage = { getItem: () => null, setItem() {} };
global.location = { search: "", pathname: "/tasks/7", href: "", origin: "http://board.test" };
global.window = { parent: { postMessage() {} }, addEventListener() {} };
global.document = { querySelector: () => null, addEventListener() {} };
new Function(script)();
const calls = [];
global.fetch = async (url, init) => {
  calls.push([url, JSON.parse(init.body).text]);
  return { ok: true, json: async () => ({ item_id: 8 }) };
};
const handler = model => {
  const tag = src.match(new RegExp("<textarea[^]*?</textarea>", "g")).find(t => t.includes(`v-model="${model}"`));
  return tag.match(/@keydown\.enter="([^"]*)"/)[1];
};
function page() {
  const vm = options.data();
  for (const [k, f] of Object.entries(options.methods)) vm[k] = f.bind(vm);
  Object.assign(vm, { item: { id: 7 }, embed: true, api: u => u, taskHref: id => "/tasks/" + id, refresh: async () => {} });
  return vm;
}
async function press(vm, model, extra, times) {
  calls.length = 0;
  let stopped = false;
  const event = Object.assign({ preventDefault() { stopped = true; } }, extra);
  const run = new Function("vm", "$event", "f", `with (vm) { ${handler(model)} }`);
  for (let i = 0; i < (times || 1); i++) run(vm, event, { id: 3, kind: "work_item" });
  await new Promise(r => setTimeout(r, 5));
  return [stopped, calls.slice()];
}
(async () => {
  const out = {};
  for (const [name, model, fill] of [
    ["composer", "fupText", (vm, t) => { vm.fupText = t; }],
    ["draft", "fuText[f.id]", (vm, t) => { vm.fuText[3] = t; }],
  ]) {
    const go = async (text, extra, times) => { const vm = page(); fill(vm, text); return press(vm, model, extra, times); };
    out[name] = { enter: await go("ship it", {}), shift: await go("ship it", { shiftKey: true }),
                  composing: await go("ship it", { isComposing: true }),
                  safari: await go("ship it", { keyCode: 229 }), repeat: await go("ship it", { repeat: true }),
                  empty: await go("  ", {}), held: await go("ship it", {}, 3) };
  }
  const vm = page(); vm.fupText = "ship it";
  await press(vm, "fupText", {});
  out.afterLaunch = await press(vm, "fupText", {});
  console.log(JSON.stringify(out));
})();
"""

URLS = {"composer": "/api/work/items/7/followup", "draft": "/api/work/followups/3/send"}


@pytest.fixture(scope="module")
def keys():
    node = shutil.which("node")
    if not node:
        pytest.skip("node is not installed")
    run = subprocess.run([node, "-e", HARNESS], capture_output=True, text=True)
    assert run.returncode == 0, run.stderr
    return json.loads(run.stdout)


@pytest.mark.parametrize("box", sorted(URLS))
class TestFollowupEnter:
    def test_enter_sends(self, keys, box):
        assert keys[box]["enter"] == [True, [[URLS[box], "ship it"]]]

    def test_shift_enter_and_composition_keep_the_browser_default(self, keys, box):
        assert keys[box]["shift"] == [False, []]
        assert keys[box]["composing"] == [False, []]
        assert keys[box]["safari"] == [False, []]

    def test_enter_in_an_empty_box_sends_nothing(self, keys, box):
        assert keys[box]["empty"] == [True, []]

    def test_a_repeated_enter_sends_nothing(self, keys, box):
        assert keys[box]["repeat"] == [True, []]

    def test_a_second_enter_during_a_send_sends_nothing(self, keys, box):
        assert keys[box]["held"] == [True, [[URLS[box], "ship it"]]]


def test_enter_after_a_launch_does_not_launch_again(keys):
    assert keys["afterLaunch"] == [True, []]


@pytest.mark.parametrize("path", ["templates/work.html", "templates/work_detail.html",
                                  "templates/thread_detail.html", "static/frshty-redesign.js"])
def test_every_compose_box_ignores_a_composition_and_a_repeat(path):
    text = pathlib.Path(path).read_text()
    assert "e.isComposing || e.keyCode === 229 || e.shiftKey" in text
    assert "if (!e.repeat) submit();" in text
