#!/usr/bin/env bash

set -ex

daemon_wait_seconds=60
probe_seconds=10
kill_after_seconds=5
retry_pause_seconds=1

cat /etc/docker/daemon.json || true
echo '{"insecure-registries" : [ "localhost:5000" ]}' | sudo tee /etc/docker/daemon.json
if ! sudo service docker restart; then
    echo 'error: Docker daemon restart failed' >&2
    exit 1
fi

# `docker version` fails while only the client answers. `timeout 0` means no
# limit, so the time left is computed once and checked before each probe.
deadline=$((SECONDS + daemon_wait_seconds))
while limit=$((deadline - SECONDS)) && ((limit > 0)); do
    ((limit < probe_seconds)) || limit=$probe_seconds
    if timeout --kill-after="$kill_after_seconds" "$limit" \
        docker version --format '{{.Server.Version}}'; then
        exit 0
    fi
    ((deadline - SECONDS > retry_pause_seconds)) || break
    sleep "$retry_pause_seconds"
done
echo "error: Docker daemon did not answer within ${daemon_wait_seconds}s of its restart" >&2
exit 1
