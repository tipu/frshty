#!/usr/bin/env bash
set -euo pipefail

DISPLAY_NUM="${SLACK_DISPLAY:-70}"
SLACK_INT="$HOME/Documents/dev/slack_int"
XDIR="$HOME/.frshty-containers/personal/state/slack-xvfb"
UNITS="$HOME/.config/systemd/user"
export XDG_RUNTIME_DIR="/run/user/$(id -u)"

python3 -m venv "$SLACK_INT/.venv"
"$SLACK_INT/.venv/bin/pip" install -q -r "$SLACK_INT/requirements.txt"

if [ ! -f "$HOME/.mitmproxy/mitmproxy-ca.pem" ]; then
  timeout 10 "$SLACK_INT/.venv/bin/mitmdump" -p 18899 >/dev/null 2>&1 || true
fi
mkdir -p "$HOME/.pki/nssdb"
[ -f "$HOME/.pki/nssdb/cert9.db" ] || certutil -d "sql:$HOME/.pki/nssdb" -N --empty-password
certutil -d "sql:$HOME/.pki/nssdb" -D -n mitmproxy 2>/dev/null || true
certutil -d "sql:$HOME/.pki/nssdb" -A -t "CT,C,C" -n mitmproxy -i "$HOME/.mitmproxy/mitmproxy-ca-cert.pem"

mkdir -p "$XDIR" "$UNITS"
cat > "$XDIR/xauth.sh" <<SH
#!/usr/bin/env bash
set -euo pipefail
AUTH=$XDIR/xauth
rm -f "\$AUTH"; touch "\$AUTH"; chmod 600 "\$AUTH"
xauth -f "\$AUTH" add :$DISPLAY_NUM . "\$(od -An -N16 -tx1 /dev/urandom | tr -d " \n")"
SH
chmod +x "$XDIR/xauth.sh"

cat > "$UNITS/slack-xvfb.service" <<UNIT
[Unit]
Description=Hidden Xvfb display :$DISPLAY_NUM for the Slack desktop app

[Service]
Type=simple
ExecStartPre=$XDIR/xauth.sh
ExecStart=/usr/bin/Xvfb :$DISPLAY_NUM -auth $XDIR/xauth -screen 0 1600x1000x24 -nolisten tcp
Restart=always
RestartSec=5

[Install]
WantedBy=default.target
UNIT

cat > "$UNITS/slack-mitm.service" <<UNIT
[Unit]
Description=mitmdump on 127.0.0.1:8899 that captures Slack tokens and messages

[Service]
Type=simple
WorkingDirectory=$SLACK_INT
ExecStart=$SLACK_INT/.venv/bin/mitmdump --listen-host 127.0.0.1 -p 8899 -s slack_capture.py
Restart=always
RestartSec=5

[Install]
WantedBy=default.target
UNIT

cat > "$UNITS/slack-desktop.service" <<UNIT
[Unit]
Description=Slack desktop app on Xvfb :$DISPLAY_NUM through the capture proxy
Requires=slack-xvfb.service slack-mitm.service
After=slack-xvfb.service slack-mitm.service

[Service]
Type=simple
Environment=DISPLAY=:$DISPLAY_NUM
Environment=XAUTHORITY=$XDIR/xauth
ExecStart=/usr/bin/slack --proxy-server=http://127.0.0.1:8899 --password-store=basic --disable-gpu
Restart=always
RestartSec=10

[Install]
WantedBy=default.target
UNIT

systemctl --user daemon-reload
systemctl --user enable slack-xvfb.service slack-mitm.service slack-desktop.service
systemctl --user restart slack-xvfb.service slack-mitm.service slack-desktop.service
sleep 5
systemctl --user --no-pager --lines=0 status slack-xvfb.service slack-mitm.service slack-desktop.service
pgrep -a -x slack | head -1
