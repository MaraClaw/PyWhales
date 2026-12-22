#!/bin/sh
set -eux

installer=
trap 'rm -f -- "$installer"' EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# Nothing downloaded runs until curl has reported the whole response.
installer=$(mktemp "${TMPDIR:-/tmp}/uv-install.XXXXXX")
curl --fail --location --silent --show-error --connect-timeout 10 --max-time 60 \
    --output "$installer" https://astral.sh/uv/install.sh
if [ ! -s "$installer" ]; then
    echo 'The downloaded uv installer is empty' >&2
    exit 1
fi
sh "$installer"
