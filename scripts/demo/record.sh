#!/usr/bin/env bash
# Re-records docs/demo.gif: starts a cluster and headless Chrome, runs the
# scripted failover in record.mjs, and encodes the frames with ffmpeg.
#
# Needs: go, node 22+, ffmpeg, and Chrome (set CHROME if it is not in the
# default macOS location).
set -euo pipefail

cd "$(dirname "$0")/../.."
CHROME="${CHROME:-/Applications/Google Chrome.app/Contents/MacOS/Google Chrome}"
UI_PORT=18000 NODE_PORT=18001 CDP_PORT=19333
work="$(mktemp -d)"
pids=()
cleanup() { kill "${pids[@]}" 2>/dev/null || true; rm -rf "$work"; }
trap cleanup EXIT

# A leftover cluster on our port would silently be recorded instead of ours.
if curl -s -o /dev/null "http://127.0.0.1:$UI_PORT/"; then
  echo "port $UI_PORT is already in use; stop whatever is running there" >&2
  exit 1
fi

go build -o "$work/raftkv" ./cmd/raftkv
"$work/raftkv" -ui "$UI_PORT" -port "$NODE_PORT" >"$work/cluster.log" 2>&1 &
pids+=($!)
"$CHROME" --headless=new --remote-debugging-port="$CDP_PORT" --user-data-dir="$work/chrome" \
  --no-first-run --hide-scrollbars about:blank >/dev/null 2>&1 &
pids+=($!)

# Wait for both to come up.
for _ in $(seq 50); do
  curl -sf "http://127.0.0.1:$UI_PORT/admin/cluster" >/dev/null &&
    curl -sf "http://127.0.0.1:$CDP_PORT/json/version" >/dev/null && break
  sleep 0.1
done

# A couple of committed entries so the logs are not empty in the first frame.
sleep 1
curl -sfL -X PUT --data-raw blue "http://127.0.0.1:$UI_PORT/n/0/keys/color" >/dev/null
curl -sfL -X PUT --data-raw 3 "http://127.0.0.1:$UI_PORT/n/0/keys/replicas" >/dev/null

node scripts/demo/record.mjs "$CDP_PORT" "http://127.0.0.1:$UI_PORT/" "$work/frames"

# Two-pass GIF: build one palette from all frames, then dither with it.
# Scaling to 960px wide keeps the file small enough for a README.
mkdir -p docs
filters="scale=960:-1:flags=lanczos"
ffmpeg -loglevel error -y -f concat -i "$work/frames/frames.txt" \
  -vf "$filters,palettegen=stats_mode=diff" "$work/palette.png"
ffmpeg -loglevel error -y -f concat -i "$work/frames/frames.txt" -i "$work/palette.png" \
  -lavfi "$filters,fps=12 [x]; [x][1:v] paletteuse=dither=bayer:bayer_scale=4:diff_mode=rectangle" \
  docs/demo.gif
echo "wrote docs/demo.gif ($(du -h docs/demo.gif | cut -f1))"
