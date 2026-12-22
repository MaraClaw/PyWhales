#!/usr/bin/env bash

set -ex

info_seconds=30
kill_after_seconds=5

THIS_DIR=$(dirname "${BASH_SOURCE[0]}")

"$THIS_DIR"/add-local-docker-registry.sh
"$THIS_DIR"/download-docker-plugins.sh

if ! timeout --kill-after="$kill_after_seconds" "$info_seconds" docker info; then
    echo "error: docker info failed or exceeded ${info_seconds}s after plugin installation" >&2
    exit 1
fi
