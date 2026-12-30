import importlib.util
import json
import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SPEC = importlib.util.spec_from_file_location("instance_deploy_script", ROOT / "scripts" / "instance.py")
instance = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(instance)

VERSION, HEAD = "v2", "c2"


class Host:
    """A fake Docker host. A container is {image labels, mounts, running}."""

    def __init__(self, containers, image=(VERSION, HEAD), new_starts=True):
        self.boxes = {name: {"version": version, "mounted": mounted, "running": True}
                      for name, (version, mounted) in containers.items()}
        self.image = image
        self.new_starts = new_starts
        self.calls = []
        self.pids = 100
        self.pid = {name: "1" for name in containers}

    def run(self, cmd, **kwargs):
        self.calls.append(cmd)
        out, code = "", 0
        verb = cmd[1]
        if verb == "ps" and "label=frshty.instance" in cmd:
            out = "".join(f"{n}\t{n.split('-')[1]}\n" for n, b in self.boxes.items() if b["running"])
            out += "alpha-browser\talpha\n"
        elif verb == "ps" and "-a" in cmd:
            out = "".join(f"{n}\t{b.get('key', 'alpha')}\n" for n, b in self.boxes.items())
        elif verb == "ps":
            out = ""
        elif verb == "inspect":
            box = self.boxes.get(cmd[2])
            if cmd[2] == instance.IMAGE or box is None:
                version, commit = self.image
                labels = {instance.CONTAINER_LABEL: version, instance.COMMIT_LABEL: commit}
                data = {"Config": {"Labels": labels, "Env": ["PATH=/bin"]}}
            else:
                self.pids += self.new_starts == "same pid"
                data = {"State": {"StartedAt": str(self.pids)}, "Image": "sha256:old", "Mounts": [{"Destination": "/app"}] if box["mounted"] else [],
                        "Config": {"Labels": {instance.CONTAINER_LABEL: box["version"], "frshty.instance": "alpha"},
                                   "Env": ["PATH=/bin", "FRSHTY_ROOT=/state"], "Cmd": ["/app/config/alpha.toml"]},
                        "HostConfig": {"NetworkMode": "host", "RestartPolicy": {"Name": "unless-stopped"},
                                       "Init": True, "Binds": ["home:/home/u"], "Memory": 5, "MemorySwap": 5}}
            out = json.dumps([data])
        elif verb == "rename":
            self.boxes[cmd[3]] = self.boxes.pop(cmd[2])
            self.pid[cmd[3]] = self.pid.pop(cmd[2], "")
        elif verb == "stop":
            self.boxes[cmd[-1]]["running"] = False
        elif verb == "start":
            self.boxes[cmd[-1]]["running"] = True
        elif verb == "rm":
            self.boxes.pop(cmd[-1], None)
        elif verb == "run":
            name = cmd[cmd.index("--name") + 1]
            self.boxes[name] = {"version": self.image[0], "mounted": False, "running": True}
            self.pid[name] = "7" if self.new_starts else ""
        elif verb == "exec" and "pgrep" in cmd:
            out = self.pid.get(cmd[2], "") if self.boxes.get(cmd[2], {}).get("running") else ""
            if self.new_starts == "new pid" and out in ("7", "8"):
                self.pid[cmd[2]] = "8" if out == "7" else "7"
        elif verb == "exec" and "kill" in cmd:
            self.pids += 1
            self.pid[cmd[2]] = str(self.pids)
        return subprocess.CompletedProcess(cmd, code, stdout=out, stderr="")

    def did(self, *words):
        return [c for c in self.calls if all(w in c for w in words)]


@pytest.fixture
def deploy(monkeypatch, tmp_path):
    def go(host, builds=0):
        built = []

        def build():
            built.append(1)
            if builds == 0:
                host.image = (VERSION, HEAD)
            return builds

        monkeypatch.setattr(instance.subprocess, "run", host.run)
        monkeypatch.setattr(instance, "container_version", lambda: VERSION)
        monkeypatch.setattr(instance, "head_commit", lambda: HEAD)
        monkeypatch.setattr(instance, "build", build)
        monkeypatch.setattr(instance, "copy_code", lambda name: host.calls.append(["copy", name]))
        monkeypatch.setattr(instance, "BOOT_SECONDS", 0)
        monkeypatch.setattr(instance, "run_args", lambda *a, **k: ["docker", "run", "--name", "frshty-alpha"])
        monkeypatch.setattr(instance, "load", lambda path: {})
        monkeypatch.setattr(instance, "CONTAINERS_ROOT", tmp_path)
        monkeypatch.setattr(instance.time, "sleep", lambda _: None)
        monkeypatch.delenv("FRSHTY_PEER_SELF", raising=False)
        return instance.deploy(), len(built)
    return go


def test_a_code_change_only_reloads_a_mounted_container(deploy):
    host = Host({"frshty-alpha": (VERSION, True)}, image=(VERSION, "c1"))
    assert deploy(host) == (0, 0)
    assert host.did("kill", "-HUP", "frshty-alpha")
    assert not host.did("copy") and not host.did("run") and not host.did("kill", "alpha-browser")


def test_a_code_change_is_copied_into_a_container_that_runs_image_code(deploy):
    host = Host({"frshty-alpha": (VERSION, False)}, image=(VERSION, "c1"))
    assert deploy(host) == (0, 1)
    copied, reloaded = host.calls.index(["copy", "frshty-alpha"]), host.calls.index(
        ["docker", "exec", "frshty-alpha", "kill", "-HUP", "1"])
    assert copied < reloaded
    assert not host.did("run")


def test_an_old_container_is_replaced_with_its_own_settings(deploy):
    host = Host({"frshty-alpha": ("v1", False)}, image=("v1", "c1"))
    assert deploy(host) == (0, 1)
    run = host.did("run")[0]
    assert "FRSHTY_ROOT=/state" in run and "PATH=/bin" not in run
    assert "home:/home/u" in run and "frshty.instance=alpha" in run
    assert not any(w.startswith(instance.CONTAINER_LABEL) for w in run)
    assert list(host.boxes) == ["frshty-alpha"]


@pytest.mark.parametrize("mounted", [True, False])
@pytest.mark.parametrize("new_starts", [False, "new pid", "same pid"])
def test_a_new_container_that_does_not_stay_up_is_undone(deploy, mounted, new_starts):
    host = Host({"frshty-alpha": ("v1", mounted)}, new_starts=new_starts)
    assert deploy(host)[0] == 1
    assert host.boxes == {"frshty-alpha": {"version": "v1", "mounted": mounted, "running": True}}


def test_a_failed_build_touches_no_container(deploy):
    host = Host({"frshty-alpha": ("v1", False)}, image=("v1", "c1"))
    assert deploy(host, builds=1) == (1, 1)
    assert not host.did("stop") and not host.did("kill")


def test_a_replacement_that_was_cut_off_is_finished(deploy):
    host = Host({"frshty-alpha-replaced": (VERSION, False)})
    host.boxes["frshty-alpha-replaced"]["running"] = False
    assert deploy(host)[0] == 0
    assert host.boxes["frshty-alpha"]["running"]


def test_a_cut_off_replacement_with_a_dead_new_container_goes_back(deploy):
    host = Host({"frshty-alpha": (VERSION, False), "frshty-alpha-replaced": (VERSION, True)})
    host.boxes["frshty-alpha"]["running"] = False
    assert deploy(host)[0] == 0
    assert list(host.boxes) == ["frshty-alpha"] and host.boxes["frshty-alpha"]["mounted"]


def test_an_instance_whose_key_ends_in_replaced_is_no_backup(deploy):
    host = Host({"frshty-alpha": (VERSION, True), "frshty-alpha-replaced": (VERSION, True)})
    host.boxes["frshty-alpha-replaced"]["key"] = "alpha-replaced"
    deploy(host)
    assert set(host.boxes) == {"frshty-alpha", "frshty-alpha-replaced"}


def test_a_container_does_not_replace_itself(monkeypatch):
    host = Host({"frshty-alpha": ("v1", False)})
    monkeypatch.setattr(instance.subprocess, "run", host.run)
    monkeypatch.setenv("FRSHTY_PEER_SELF", "alpha")
    assert instance.replace("frshty-alpha") is False
    assert host.calls == []


def test_the_version_names_each_file_a_container_cannot_reload():
    assert len(instance.container_version().split("-")) == len(instance.CONTAINER_FILES)
    assert len(instance.head_commit()) == 40


def test_copied_code_leaves_out_config_and_the_prune_keeps_it(monkeypatch, tmp_path):
    sent = {}
    real = subprocess.run

    def run(cmd, **kwargs):
        if cmd[0] != "docker":
            return real(cmd, **kwargs)
        if "tar" in cmd:
            real(["tar", "-x", "-C", str(tmp_path)], stdin=kwargs["stdin"], check=True)
        else:
            sent.update(code=cmd[-1], files=kwargs["input"])
        return subprocess.CompletedProcess(cmd, 0, "", "")

    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "alpha.toml").write_text("mine")
    (tmp_path / "scripts").mkdir()
    (tmp_path / "scripts" / "gone.py").write_text("old")
    monkeypatch.setattr(instance.subprocess, "run", run)
    instance.copy_code("frshty-alpha")
    real(["python3", "-c", sent["code"].replace("/app", str(tmp_path))], input=sent["files"], text=True, check=True)
    assert (tmp_path / "frshty.py").exists()
    assert not (tmp_path / "scripts" / "gone.py").exists()
    assert [p.name for p in (tmp_path / "config").iterdir()] == ["alpha.toml"]


def git(cwd, *args):
    return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
                          cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def checkout(tmp_path):
    origin = tmp_path / "origin.git"
    git(tmp_path, "init", "-q", "--bare", "-b", "main", str(origin))
    work = tmp_path / "work"
    git(tmp_path, "init", "-q", "-b", "main", str(work))
    (work / "scripts").mkdir()
    (work / "scripts" / "auto_deploy.sh").write_text((ROOT / "scripts" / "auto_deploy.sh").read_text())
    (work / "scripts" / "deploy_local.sh").write_text((ROOT / "scripts" / "deploy_local.sh").read_text())
    (work / "scripts" / "instance.py").write_text(
        "import os, sys\nopen(os.environ['RAN'], 'a').write(sys.argv[1] + '\\n')\n"
        "sys.exit(int(os.environ.get('CODE', '0')))\n")
    git(work, "add", ".")
    git(work, "commit", "-qm", "one")
    git(work, "remote", "add", "origin", str(origin))
    git(work, "push", "-q", "origin", "main")
    return work


def one_pass(work, tmp_path, code=0, retry=0):
    ran = tmp_path / "ran"
    env = {**os.environ, "RAN": str(ran), "CODE": str(code), "RETRY_SECONDS": str(retry)}
    env.pop("FRSHTY_CHECKOUT", None)
    r = subprocess.run(["bash", str(work / "scripts" / "auto_deploy.sh")], env=env, capture_output=True, text=True)
    return r.returncode, len(ran.read_text().split()) if ran.exists() else 0


def test_auto_deploy_runs_once_per_commit(checkout, tmp_path):
    assert one_pass(checkout, tmp_path) == (0, 1)
    assert one_pass(checkout, tmp_path) == (0, 1)
    other = tmp_path / "other"
    git(tmp_path, "clone", "-q", str(tmp_path / "origin.git"), str(other))
    (other / "new.txt").write_text("new")
    git(other, "add", ".")
    git(other, "commit", "-qm", "two")
    git(other, "push", "-q", "origin", "main")
    assert one_pass(checkout, tmp_path) == (0, 2)
    assert (checkout / "new.txt").exists()


@pytest.mark.parametrize("mine,theirs", [
    ("local.log", "local.log"), ("logs", "logs/new.txt"), ("local.log/a", "local.log")])
def test_deploy_refuses_to_overwrite_an_ignored_file(checkout, tmp_path, mine, theirs):
    (checkout / ".git" / "info" / "exclude").write_text("local.log\nlogs\n")
    (checkout / mine).parent.mkdir(exist_ok=True)
    (checkout / mine).write_text("mine")
    other = tmp_path / "other"
    git(tmp_path, "clone", "-q", str(tmp_path / "origin.git"), str(other))
    (other / theirs).parent.mkdir(exist_ok=True)
    (other / theirs).write_text("theirs")
    git(other, "add", ".")
    git(other, "commit", "-qm", "two")
    git(other, "push", "-q", "origin", "main")
    assert one_pass(checkout, tmp_path) == (1, 0)
    assert (checkout / mine).read_text() == "mine"


def test_auto_deploy_tries_a_failed_commit_again(checkout, tmp_path):
    assert [one_pass(checkout, tmp_path, code=1) for _ in range(4)] == [(1, 1), (1, 2), (1, 3), (1, 4)]


def test_auto_deploy_waits_between_attempts(checkout, tmp_path):
    assert one_pass(checkout, tmp_path, code=1, retry=600) == (1, 1)
    assert one_pass(checkout, tmp_path, retry=600) == (0, 1)
