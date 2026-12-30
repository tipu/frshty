# Containers and deployment

Every instance can run in a container of its own, built from one image.

```
scripts/instance.py build                     # one image for every instance
scripts/instance.py check config/frshty.toml  # prove key and git access, then exit
scripts/instance.py up config/frshty.toml     # run it; restarts with docker
scripts/instance.py logs config/frshty.toml
scripts/instance.py down config/frshty.toml
scripts/instance.py ensure                    # recreate every container that no longer exists
scripts/instance.py reload                    # restart frshty.py in every instance on new code
scripts/instance.py deploy                    # bring every instance to the committed HEAD
```

The image holds the tools: git, gh, docker, psql, uv, pipenv, node, pnpm, Playwright with Chromium, Xvfb, ffmpeg and the model CLIs. On a Linux host, the `agy` binary in the host's `~/.local/bin` replaces the one in the image. A macOS binary cannot run in the container, so a macOS host uses the one in the image. Both read the host login in `~/.gemini`. Each agent runs under `scripts/task_display.py`, which reserves a private display number and sets `DISPLAY` to it. Xvfb starts only when a process of the agent first connects to that display, for example a headed browser or an `ffmpeg -f x11grab` recorder, and stops when the agent exits. An agent that opens no window runs no Xvfb. The display number is one no other process on the host holds, so two agents never share a display. The code comes from the main checkout of this repository, mounted read-only at `/app`; the checkout's `config/` and `.env` stay hidden. `reload` sends SIGHUP to each instance container, which restarts frshty.py on the new code and keeps the tmux sessions of running agents. Before the restart, frshty.py stops claiming jobs and waits up to `DRAIN_SECONDS` in `core/drain.py` (600 seconds) for its live jobs to finish, so `reload` can take that long. The drain needs a container started by `up` after this change, because the container's supervisor process does not reload. `scripts/deploy_local.sh` merges main into the checkout and runs `deploy`. `deploy` rebuilds the image and replaces the containers when the Dockerfile, `scripts/container_boot.py` or `core/drain.py` changed, and frshty.py then resumes the open agent sessions. In every other case it reloads. A container of `scripts/server_host.sh` runs the code of its image, so `deploy` also rebuilds the image after each commit and copies the code into the running container. Run `up` again when a change to `scripts/instance.py` alters the container settings.

`scripts/auto_deploy.sh --loop` keeps a host on main without a manual step. It asks origin for main every 60 seconds and runs `deploy_local.sh` when main changed. Run it from the main checkout under systemd, launchd or a container with a restart policy, but not inside an instance container. A commit that fails to deploy is tried again after 10, 40 and 90 minutes, and then at least every 6 hours.

`.github/workflows/auto-merge.yml` merges a pull request into main when its tests pass. It takes only a pull request that the repository owner opened from a branch of the repository. When main moved after the tests ran, the workflow merges main into the branch and runs the tests again. A draft waits, and so does a pull request that changes a workflow file.

A container sees its own workspace at the host path the config names, the model CLI logins (`~/.claude`, `~/.codex`, `~/.gemini`, and a copy of `~/.claude.json` and `~/.gitconfig`), and one host directory of its own, `~/.frshty-containers/<key>/`. `state/` there is its frshty state, mounted at the same path and named by `FRSHTY_ROOT`, so every worktree it registers in a shared repository names a path the host can see. `ssh/` is mounted at `~/.ssh`; an `ssh/hosts.conf` there adds hosts such as a Mac or Windows box that a proof reaches over ssh. The host's `~/.ssh` and `~/.frshty` never enter a container. Every instance container gets the host's Docker socket for the `docker exec`, `docker logs` and `docker compose` steps of a proof. The socket gives root on the host.

On first boot the container generates an ed25519 key in `ssh/` and adds it to the account the instance works as: the GitHub account in `[github].account`, through a `GH_TOKEN` the launcher reads with `gh auth token --user`, or the Bitbucket user in `[bitbucket]`. A restart reuses the key and adds nothing. The GitHub token needs the `admin:public_key` scope and the Bitbucket API token needs `read:ssh-key:bitbucket` and `write:ssh-key:bitbucket`. Without them the container refuses to start and says which scope is missing.

The container uses the host network. An optional `[container]` block sets its port, worker and model limits, extra mounts, and extra files to copy into its home directory; `scripts/instance.py` documents each key. The work board of a container belongs to its own instance, through `FRSHTY_BOARD_INSTANCE`. The container reads its config from `~/.frshty-containers/<key>/config/<key>.toml`: `up` copies the config it is given there, and refuses when a different file is already there. List every container in `~/.frshty-containers/peers.toml` to see all of them on one board; each container skips its own entry.

The restart policy `unless-stopped` brings a container back after a crash or a reboot, but `docker rm` deletes the container, and nothing recreates it. `ensure` reads every `~/.frshty-containers/*/config/*.toml` and runs `up` for each config whose container does not exist. It leaves a container that exists in any state, running or exited, as it is. `down` writes the marker file `~/.frshty-containers/<key>/down`, and `up` removes it. `ensure` skips an instance that holds the marker, so an instance taken down on purpose stays down. For each container it recreates, `ensure` prints one line to the journal and writes one `container_recreated` event to the instance's feed, which the global feed shows. On a Linux host, a systemd user timer runs `ensure` every minute. The unit runs the checkout at `~/Documents/dev/frshty/frshty`; edit `scripts/systemd/frshty-ensure.service` first when the checkout lives elsewhere. Install it from the checkout:

```
mkdir -p ~/.config/systemd/user
cp scripts/systemd/frshty-ensure.service scripts/systemd/frshty-ensure.timer ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now frshty-ensure.timer
loginctl enable-linger "$USER"                # run the timer without a login session
journalctl --user -u frshty-ensure.service    # one line per recreated container
```

`scripts/instance.py gateway-up --port 7130` starts one more container, the gateway. It runs no instance. It reads the instances from `~/.frshty-containers/peers.toml`, adds an instance dropdown to the top right of every page, and forwards each page, action and terminal to the container of the picked instance. The choice lives in a browser cookie. `reload` restarts the gateway when it exists; a host with one instance runs no gateway.
