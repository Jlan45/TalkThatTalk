#!/usr/bin/env bash
set -euo pipefail

fail() { printf '%s\n' "$*" >&2; exit 1; }

if [[ ${1:-} == --help || ${1:-} == -h ]]; then
    printf 'Usage: bash uninstall.sh [--purge]\nUse --purge to also delete the configuration and persisted data.\n'
    exit 0
fi
[[ $# -eq 0 || ( $# -eq 1 && $1 == --purge ) ]] || fail 'Usage: bash uninstall.sh [--purge]'
[[ $EUID -eq 0 ]] || fail 'Run the uninstaller with sudo or as root.'
[[ $(uname -s) == Linux && -d /run/systemd/system ]] || fail 'A Linux host running systemd is required.'

binary=/usr/local/bin/talkthattalk
unit=/etc/systemd/system/talkthattalk.service
socket=/etc/systemd/system/talkthattalk-upgrade.socket
worker=/etc/systemd/system/talkthattalk-upgrade@.service
helper=/usr/local/libexec/talkthattalk/upgrade
marker='# Managed by the TalkThatTalk installer.'
exec 9>/run/talkthattalk-upgrade.lock
flock -n 9 || fail 'Another TalkThatTalk install or upgrade is already running.'
if [[ -e $unit || -L $unit ]]; then
    grep -Fxq "$marker" "$unit" || fail "The service at $unit is unmanaged."
    if grep -Fxq "$marker" "$socket" 2>/dev/null; then
        systemctl disable --now talkthattalk-upgrade.socket
    fi
    for file in "$socket" "$worker" "$helper"; do
        if grep -Fxq "$marker" "$file" 2>/dev/null; then rm -f -- "$file"; fi
    done
    systemctl disable --now talkthattalk.service
    rm -f -- "$binary" "$unit"
    systemctl daemon-reload
elif [[ -e $binary || -L $binary ]]; then
    fail "The executable at $binary is unmanaged."
fi

if [[ ${1:-} == --purge ]]; then
    rm -rf -- /etc/talkthattalk /var/lib/talkthattalk /var/lib/talkthattalk-upgrade
    printf 'TalkThatTalk and its configuration and data were removed.\n'
else
    printf 'TalkThatTalk was removed. Configuration and data are retained under /etc/talkthattalk and /var/lib/talkthattalk.\n'
fi
