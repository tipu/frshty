#!/usr/bin/env bash
set -euo pipefail

SLACK_VERSION="${SLACK_VERSION:-4.49.89}"
PUBKEY="${PUBKEY:?PUBKEY must hold the ssh public key of the user tipu}"

export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y --no-install-recommends \
  ca-certificates curl git gh rsync sudo tmux ufw openssh-server \
  python3 python3-venv python3-pip \
  docker.io docker-buildx docker-compose-v2 \
  xvfb x11vnc xauth dbus-user-session libnss3-tools

if ! id tipu >/dev/null 2>&1; then
  other="$(getent passwd 1000 | cut -d: -f1)"
  if [ -n "$other" ]; then
    usermod --login tipu --home /home/tipu --move-home --shell /bin/bash "$other"
    if getent group "$other" >/dev/null; then
      groupmod --new-name tipu "$other"
    fi
  else
    useradd --create-home --uid 1000 --shell /bin/bash tipu
  fi
fi
usermod -aG docker,sudo tipu
echo 'tipu ALL=(ALL) NOPASSWD:ALL' > /etc/sudoers.d/90-tipu
chmod 440 /etc/sudoers.d/90-tipu

install -d -m 700 -o tipu -g tipu /home/tipu/.ssh
touch /home/tipu/.ssh/authorized_keys
grep -qxF "$PUBKEY" /home/tipu/.ssh/authorized_keys || echo "$PUBKEY" >> /home/tipu/.ssh/authorized_keys
chown tipu:tipu /home/tipu/.ssh/authorized_keys
chmod 600 /home/tipu/.ssh/authorized_keys

deb="/root/slack-desktop-${SLACK_VERSION}-amd64.deb"
if ! dpkg -s slack-desktop >/dev/null 2>&1; then
  curl -fsSL -o "$deb" "https://downloads.slack-edge.com/desktop-releases/linux/x64/${SLACK_VERSION}/slack-desktop-${SLACK_VERSION}-amd64.deb"
  apt-get install -y "$deb"
fi

cat > /etc/ssh/sshd_config.d/10-frshty.conf <<'CONF'
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitRootLogin prohibit-password
CONF

ufw default deny incoming
ufw default allow outgoing
ufw allow OpenSSH
ufw --force enable

systemctl enable --now docker
systemctl reload ssh || systemctl reload sshd
loginctl enable-linger tipu
timedatectl set-timezone America/Los_Angeles

echo "bootstrap: done on $(hostname)"
