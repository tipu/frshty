# Run frshty instances on a rented server

These scripts move frshty instances from the desktop host to a rented Ubuntu 24.04 server. Run every script from the desktop host as the user `tipu`. Each script takes the server's IP address first. `sync.sh` and `cutover.sh` then take the keys of the instances to move, for example `personal`.

The server gets the same user, uid and paths as the desktop host: user `tipu`, uid 1000, home `/home/tipu`. Every config, mount and worktree names an absolute path, so the same paths make them work without edits.

## Order

| Step | Command | What it does |
| --- | --- | --- |
| 1 | `bootstrap.sh <ip>` | Logs in as root with the provider's password. Installs Docker, Xvfb, x11vnc and the Slack desktop app. Creates `tipu` with this host's `~/.ssh/id_ed25519.pub`. Turns off ssh password login. Opens only ssh in ufw. |
| 2 | `sync.sh <ip> <key>...` | Copies the instance directories, `~/Documents/dev`, the model CLI logins and `~/.mitmproxy` with rsync. It adds each config's `workspace.root`, `container.mounts` and `llm.claude.config_dir`. Copies `slack_int/tokens.json` and `slack_int/messages/` only where the server has none, so it never overwrites the server's own capture. Refuses when an instance's container exists on the server, because the server's state is then live. Writes the `down` marker for each instance before the copy, so `ensure` does not start it. Safe to run again before cutover. |
| 3 | `ssh tipu@<ip> bash -s < slack_remote.sh` | Starts three user units: `slack-xvfb` (Xvfb on display :70), `slack-mitm` (mitmdump on 127.0.0.1:8899) and `slack-desktop` (Slack through the proxy). Trusts the mitmproxy CA in `~/.pki/nssdb`. |
| 4 | `slack_login.sh <ip>` | Opens the server's Slack window in `vncviewer` through an ssh tunnel. Sign in to each workspace there. The capture addon writes the tokens to `~/Documents/dev/slack_int/tokens.json` on the server. |
| 5 | `cutover.sh <ip> <key>...` | Takes the instances `down` on this host, runs `sync.sh` again so the stopped databases copy whole, writes the server's `peers.toml` from each config's `container.port`, builds the image on the server, runs `up` for each instance and the gateway on port 7130, and turns on the `frshty-ensure` timer there. |

Steps 1 to 4 change nothing on this host. Run step 5 only after Slack captures on the server. Until then the server holds the `down` markers and runs no instance, so two hosts never claim the same jobs.

## Slack

frshty reads Slack from the capture files that `slack_capture.py` writes. That addon sees traffic only from a Slack desktop app that runs through mitmdump. The server has no screen, so the app runs on Xvfb display :70. The Xvfb cookie lives at `~/.frshty-containers/personal/state/slack-xvfb/xauth`, so the personal board's `/vnc` page lists the display after cutover. Before cutover, `slack_login.sh` gives the same view.

The server has no keyring, so the app runs with `--password-store=basic` and keeps its login in `~/.config/Slack`. Sign in again through `slack_login.sh` when Slack logs the session out.

## Reach the board

ufw opens only ssh. Forward the board port to this host:

```
ssh -N -L 7130:127.0.0.1:7130 tipu@<ip>
```

Then open `http://127.0.0.1:7130`.
