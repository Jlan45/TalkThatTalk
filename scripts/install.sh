#!/usr/bin/env bash
set -euo pipefail

fail() { printf '%s\n' "$*" >&2; exit 1; }

if [[ ${1:-} == --help || ${1:-} == -h ]]; then
    printf 'Usage: bash install.sh [vX.Y.Z]\nInstalls the latest release when no version is supplied.\n'
    exit 0
fi
[[ $# -le 1 ]] || fail 'Usage: bash install.sh [vX.Y.Z]'
[[ $EUID -eq 0 ]] || fail 'Run the installer with sudo or as root.'
[[ $(uname -s) == Linux && -d /run/systemd/system ]] || fail 'A Linux host running systemd is required.'

host_arch() {
    case "$(uname -m)" in
        x86_64|amd64) printf 'x86_64\n' ;;
        aarch64|arm64) printf 'aarch64\n' ;;
        *) fail "Unsupported architecture: $(uname -m)" ;;
    esac
}

valid_version() {
    [[ $1 =~ ^v(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})$ ]]
}

release_curl() {
    curl --fail --silent --show-error --location --retry 2 --retry-max-time 90 \
        --connect-timeout 10 --max-time 120 --proto '=https' --proto-redir '=https' "$@"
}

latest_release() {
    local url tag
    url=$(release_curl --output /dev/null --write-out '%{url_effective}' "$releases/latest")
    tag=${url#"$releases/tag/"}
    valid_version "$tag" || fail 'Could not resolve the latest TalkThatTalk release.'
    printf '%s\n' "$tag"
}

download_binary() {
    local tag=$1 dest=$2 asset="talkthattalk-linux-$arch.tar.gz"
    if [[ -n ${GH_TOKEN:-} ]]; then
        command -v gh >/dev/null || fail 'GitHub CLI is required when GH_TOKEN is set.'
        local tags=()
        if [[ -n $tag ]]; then tags=("$tag"); fi
        gh release download "${tags[@]}" --repo "$repository" --dir "$dest" \
            --pattern "$asset" --pattern SHA256SUMS
    else
        if [[ -z $tag ]]; then tag=$(latest_release); fi
        local release="$releases/download/$tag"
        release_curl "$release/$asset" --output "$dest/$asset"
        release_curl "$release/SHA256SUMS" --output "$dest/SHA256SUMS"
    fi
    awk -v name="$asset" '$2 == name { print; found = 1 } END { exit !found }' \
        "$dest/SHA256SUMS" > "$dest/asset.sha256"
    (cd "$dest" && sha256sum --check asset.sha256)
    tar -xOzf "$dest/$asset" talkthattalk > "$dest/talkthattalk"
    chmod 0755 "$dest/talkthattalk"
    installed_version=$("$dest/talkthattalk" --version)
    if [[ -n $tag && $installed_version != "talkthattalk ${tag#v}" ]]; then
        fail "The downloaded binary reports an unexpected version: $installed_version"
    fi
}

arch=$(host_arch)
for dependency in curl tar sha256sum systemctl getent useradd groupadd flock sort; do
    command -v "$dependency" >/dev/null || fail "Required command not found: $dependency"
done

repository=Jlan45/TalkThatTalk
releases="https://github.com/$repository/releases"
binary=/usr/local/bin/talkthattalk
unit=/etc/systemd/system/talkthattalk.service
config_dir=/etc/talkthattalk
upgrade_dir=/var/lib/talkthattalk-upgrade
helper=/usr/local/libexec/talkthattalk/upgrade
socket_unit=/etc/systemd/system/talkthattalk-upgrade.socket
worker_unit=/etc/systemd/system/talkthattalk-upgrade@.service
marker='# Managed by the TalkThatTalk installer.'
version=${1:-}
if [[ -n $version ]] && ! valid_version "$version"; then
    fail 'Use a release tag such as v0.0.1.'
fi
exec 9>/run/talkthattalk-upgrade.lock
flock -n 9 || fail 'Another TalkThatTalk install or upgrade is already running.'
for managed_file in "$helper" "$socket_unit" "$worker_unit"; do
    if [[ -e $managed_file || -L $managed_file ]]; then
        grep -Fxq "$marker" "$managed_file" || fail "An unmanaged file already exists at $managed_file."
    fi
done
if [[ -e $unit || -L $unit ]]; then
    grep -Fxq "$marker" "$unit" || fail "An unmanaged service already exists at $unit."
elif [[ -e $binary || -L $binary ]]; then
    fail "An unmanaged executable already exists at $binary."
fi

work_dir=$(mktemp -d)
staged_binary=
staged_unit=
cleanup() {
    rm -rf -- "$work_dir"
    if [[ -n $staged_binary ]]; then rm -f -- "$staged_binary"; fi
    if [[ -n $staged_unit ]]; then rm -f -- "$staged_unit"; fi
}
trap cleanup EXIT

download_binary "$version" "$work_dir"
service_type=exec
if "$work_dir/talkthattalk" auth supports-web-upgrade </dev/null >/dev/null 2>&1; then
    service_type=notify
fi

getent group talkthattalk >/dev/null || groupadd --system talkthattalk
if ! getent passwd talkthattalk >/dev/null; then
    useradd --system --gid talkthattalk --home-dir /var/lib/talkthattalk \
        --no-create-home --shell /usr/sbin/nologin talkthattalk
fi
install -d -m 0755 /usr/local/bin
install -d -m 0750 -o root -g talkthattalk "$config_dir"
if [[ ! -e $config_dir/config.toml ]]; then
    cat > "$work_dir/config.toml" <<'CONFIG'
[server]
listen_addr = "127.0.0.1:18080"

[storage]
db_path = "/var/lib/talkthattalk/talkthattalk.db"
store_path = "/var/lib/talkthattalk/oauth-tokens.enc"
CONFIG
    install -m 0640 -o root -g talkthattalk "$work_dir/config.toml" "$config_dir/config.toml"
fi

cat > "$work_dir/talkthattalk.service" <<UNIT
# Managed by the TalkThatTalk installer.
[Unit]
Description=TalkThatTalk AI Gateway
After=network-online.target
Wants=network-online.target

[Service]
Type=$service_type
User=talkthattalk
Group=talkthattalk
StateDirectory=talkthattalk
StateDirectoryMode=0700
WorkingDirectory=/var/lib/talkthattalk
EnvironmentFile=-/etc/talkthattalk/environment
ExecStart=/usr/local/bin/talkthattalk serve --config /etc/talkthattalk/config.toml
Restart=on-failure
RestartSec=3
UMask=0077
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true

[Install]
WantedBy=multi-user.target
UNIT

cat > "$work_dir/talkthattalk-upgrade.socket" <<'UNIT'
# Managed by the TalkThatTalk installer.
[Unit]
Description=TalkThatTalk release upgrade socket

[Socket]
ListenStream=/run/talkthattalk-upgrade.sock
SocketUser=talkthattalk
SocketMode=0600
Accept=yes
RemoveOnStop=yes

[Install]
WantedBy=sockets.target
UNIT

cat > "$work_dir/talkthattalk-upgrade@.service" <<'UNIT'
# Managed by the TalkThatTalk installer.
[Unit]
Description=TalkThatTalk release upgrade worker

[Service]
Type=exec
ExecStart=/usr/local/libexec/talkthattalk/upgrade
StandardInput=socket
StandardOutput=socket
StandardError=journal
RuntimeMaxSec=12min
TimeoutStopSec=200s
UMask=0077
PrivateTmp=true
ProtectHome=true
UNIT

{
    printf '%s\n' '#!/bin/bash' "$marker" 'set -euo pipefail'
    declare -f fail host_arch valid_version release_curl latest_release download_binary
    cat <<'UPGRADER'
PATH=/usr/sbin:/usr/bin:/sbin:/bin
unset GH_TOKEN
repository=Jlan45/TalkThatTalk
releases="https://github.com/$repository/releases"
binary=/usr/local/bin/talkthattalk
upgrade_dir=/var/lib/talkthattalk-upgrade

if ! IFS= read -r -t 4 -n 32 version || ! valid_version "$version"; then
    printf 'rejected\n'
    exit 0
fi
exec 9>/run/talkthattalk-upgrade.lock
if ! flock -n 9; then
    printf 'busy\n'
    exit 0
fi
current=$("$binary" --version)
current="v${current#talkthattalk }"
if ! valid_version "$current" || [[ $version == "$current" ]] ||
    [[ $(printf '%s\n' "$current" "$version" | LC_ALL=C sort -V | tail -n 1) != "$version" ]]; then
    printf 'rejected\n'
    exit 0
fi

# Keep the reply separate from logs and release the connection before the restart.
exec 3>&1 1>&2 </dev/null
work_dir=$(mktemp -d)
staged_binary=
backup_binary=
replaced=0
failure=download

write_status() {
    local stage=$1 error=${2:-} status_file
    status_file=$(mktemp "$upgrade_dir/.status.XXXXXX")
    printf '{"version":"%s","stage":"%s","updated_at":%s,"error":"%s"}\n' \
        "$version" "$stage" "$(date +%s)" "$error" > "$status_file"
    chgrp talkthattalk "$status_file"
    chmod 0640 "$status_file"
    mv -f -- "$status_file" "$upgrade_dir/status.json"
}

finish() {
    local result=$?
    trap - EXIT
    if (( result != 0 )); then
        if (( replaced )); then
            if ! mv -f -- "$backup_binary" "$binary"; then
                printf 'Could not restore the previous binary from %s\n' "$backup_binary" >&2
                backup_binary=
                failure=rollback
            elif ! systemctl restart talkthattalk.service; then
                failure=rollback
            fi
        fi
        write_status failed "$failure" || true
    fi
    rm -rf -- "$work_dir"
    if [[ -n $staged_binary ]]; then rm -f -- "$staged_binary"; fi
    if [[ -n $backup_binary ]]; then rm -f -- "$backup_binary"; fi
    exit "$result"
}
trap finish EXIT
trap 'exit 1' TERM INT

write_status downloading
printf 'accepted\n' >&3 || true
exec 3>&-

latest=$(latest_release)
if [[ $latest != "$version" ]]; then
    failure=release_changed
    fail 'The latest release has changed.'
fi
arch=$(host_arch)
download_binary "$version" "$work_dir"
"$work_dir/talkthattalk" auth supports-web-upgrade || fail 'The release does not support managed upgrades.'

backup_binary=$(mktemp /usr/local/bin/.talkthattalk.previous.XXXXXX)
staged_binary=$(mktemp /usr/local/bin/.talkthattalk.next.XXXXXX)
install -m 0755 "$binary" "$backup_binary"
install -m 0755 "$work_dir/talkthattalk" "$staged_binary"
write_status restarting
failure=restart
replaced=1
mv -f -- "$staged_binary" "$binary"
systemctl restart talkthattalk.service
write_status succeeded
replaced=0
UPGRADER
} > "$work_dir/upgrade"

staged_binary=$(mktemp /usr/local/bin/.talkthattalk.XXXXXX)
staged_unit=$(mktemp /etc/systemd/system/.talkthattalk.XXXXXX)
install -m 0755 "$work_dir/talkthattalk" "$staged_binary"
install -m 0644 "$work_dir/talkthattalk.service" "$staged_unit"
mv -f -- "$staged_unit" "$unit"
staged_unit=
mv -f -- "$staged_binary" "$binary"
staged_binary=
install -d -m 0755 /usr/local/libexec/talkthattalk
install -d -m 0750 -o root -g talkthattalk "$upgrade_dir"
install -m 0700 "$work_dir/upgrade" "$helper"
install -m 0644 "$work_dir/talkthattalk-upgrade.socket" "$socket_unit"
install -m 0644 "$work_dir/talkthattalk-upgrade@.service" "$worker_unit"
rm -f -- "$upgrade_dir/status.json"
systemctl daemon-reload
systemctl enable talkthattalk.service
if [[ $service_type == notify ]]; then
    systemctl enable --now talkthattalk-upgrade.socket
else
    systemctl disable --now talkthattalk-upgrade.socket
fi
systemctl restart talkthattalk.service
printf 'Installed %s. Configuration: %s/config.toml\n' "$installed_version" "$config_dir"
