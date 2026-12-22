#!/usr/bin/env bash

set -euo pipefail
umask 077

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
compose_version=${COMPOSE_VERSION-5.6.1}
buildx_version=${BUILDX_VERSION-0.38.1}
# One deadline per plugin, covering all wget attempts and the waits between them.
# A download that ignores TERM at the deadline is killed download_kill_after later.
download_deadline=120
download_kill_after=10
plugin_files=(docker-compose docker-buildx)

if [[ "$(uname -s)" != Linux ]]; then
    printf 'Unsupported operating system: %s\n' "$(uname -s)" >&2
    exit 1
fi
case "$(uname -m)" in
    x86_64)
        arch=amd64
        compose_asset=docker-compose-linux-x86_64
        ;;
    aarch64)
        arch=arm64
        compose_asset=docker-compose-linux-aarch64
        ;;
    *)
        printf 'Unsupported Linux architecture: %s\n' "$(uname -m)" >&2
        exit 1
        ;;
esac

checksum_for() {
    local plugin version pin_arch digest extra checksum=
    # At an unterminated last row read fails but still fills the fields.
    while read -r plugin version pin_arch digest extra || [[ -n "$plugin" ]]; do
        if [[ "$plugin" == "$1" && "$version" == "$2" && "$pin_arch" == "$3" ]]; then
            if [[ -n "$checksum" || -n "$extra" || ! "$digest" =~ ^[0-9a-f]{64}$ ]]; then
                printf 'Invalid checksum pin: %s %s %s\n' "$1" "$2" "$3" >&2
                return 1
            fi
            checksum=$digest
        fi
    done < "$script_dir/docker-plugin-checksums.txt"
    if [[ -z "$checksum" ]]; then
        printf 'No checksum pin for Linux %s: %s %s\n' "$3" "$1" "$2" >&2
        return 1
    fi
    printf '%s' "$checksum"
}

download() {
    local plugin=$1 url=$2 target=$3 status=0 started=$SECONDS
    # A background job, so that INT and TERM traps run while it is still downloading.
    timeout --foreground --kill-after="$download_kill_after" "$download_deadline" \
        wget -q --connect-timeout=10 --read-timeout=30 --tries=3 --waitretry=5 "$url" -O "$target" &
    wait "$!" || status=$?
    # GNU timeout exits 137 after its hard kill, but so does an outside SIGKILL.
    if ((status == 124 || (status == 137 && SECONDS - started >= download_deadline))); then
        printf 'Timed out downloading %s after %s seconds\n' "$plugin" "$download_deadline" >&2
        return 124
    fi
    return "$status"
}

reject_directory_targets() {
    local name
    for name in "${plugin_files[@]}"; do
        # mv would move a file into a directory, or a link to one, and report success.
        if [[ -d "$plugin_dir/$name" ]]; then
            printf 'Plugin target is a directory: %s\n' "$plugin_dir/$name" >&2
            return 1
        fi
    done
}

cleanup() {
    local pid name restored=1
    trap '' INT TERM
    # A download is still running only after a signal. Stop it before removing its target.
    for pid in $(jobs -p); do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    # Activation did not finish, so every previous plugin has a copy in backup_dir.
    if [[ -n "$activating" ]]; then
        for name in "${plugin_files[@]}"; do
            if [[ -e "$backup_dir/$name" || -L "$backup_dir/$name" ]]; then
                mv -f -- "$backup_dir/$name" "$plugin_dir/$name" || restored=
            else
                rm -f -- "$plugin_dir/$name" || restored=
            fi
        done
        if [[ -z "$restored" ]]; then
            printf 'Rollback failed. Restore the previous plugins from %s\n' "$backup_dir" >&2
            backup_dir=
        fi
    fi
    rm -rf -- "$staging_dir" "$backup_dir"
}

compose_checksum=$(checksum_for compose "$compose_version" "$arch")
buildx_checksum=$(checksum_for buildx "$buildx_version" "$arch")
buildx_asset="buildx-v${buildx_version}.linux-${arch}"
plugin_dir=${DOCKER_CONFIG:-"$HOME/.docker"}/cli-plugins
reject_directory_targets
mkdir -p -- "$plugin_dir"
staging_dir=
backup_dir=
activating=
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
staging_dir=$(mktemp -d "$plugin_dir/.download.XXXXXX")

download compose "https://github.com/docker/compose/releases/download/v${compose_version}/${compose_asset}" "$staging_dir/docker-compose"
download buildx "https://github.com/docker/buildx/releases/download/v${buildx_version}/${buildx_asset}" "$staging_dir/docker-buildx"
printf '%s  %s\n' "$compose_checksum" "$staging_dir/docker-compose" "$buildx_checksum" "$staging_dir/docker-buildx" | sha256sum -c -
chmod 755 "$staging_dir/docker-compose" "$staging_dir/docker-buildx"
reject_directory_targets
backup_dir=$(mktemp -d "$plugin_dir/.backup.XXXXXX")
for name in "${plugin_files[@]}"; do
    if [[ -e "$plugin_dir/$name" || -L "$plugin_dir/$name" ]]; then
        cp -pP -- "$plugin_dir/$name" "$backup_dir/$name"
    fi
done
activating=1
for name in "${plugin_files[@]}"; do
    mv -f -- "$staging_dir/$name" "$plugin_dir/$name"
done
activating=
