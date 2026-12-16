#!/usr/bin/env bash
# Render the Registry mockups to ../images with Chromium in a Debian container.
# AIRFLOW_REGISTRY points at an Airflow checkout's registry/ directory, for its CSS, fonts and logo.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(dirname "$here")"
registry="${AIRFLOW_REGISTRY:?set AIRFLOW_REGISTRY to <airflow checkout>/registry}"
build="$here/.build"
pages=(providers-list provider-amazon provider-ts-playwright)

rm -rf "$build" && mkdir -p "$build"
cp -r "$registry/src/css" "$build/css"
cp -r "$registry/public/fonts" "$build/fonts"
cp "$registry/public/airflow_logo_light.svg" "$build/"

for page in "${pages[@]}"; do
  python3 - "$here/_shared.html" "$here/$page.html" "$build/$page.html" <<'PY'
import re, sys
shared, body_path, dest = sys.argv[1:]
body = open(body_path).read()
meta = re.match(r"<!-- title: (.*?) \| main: (.*?) -->\n", body)
html = open(shared).read()
html = html.replace("{{TITLE}}", meta[1]).replace("{{MAIN_CLASS}}", meta[2]).replace("{{BODY}}", body[meta.end():])
open(dest, "w").write(html)
PY
done

docker run --rm -v "$root:/work" -w /work debian:bookworm-slim bash -c "
  apt-get update -qq >/dev/null && apt-get install -y -qq chromium >/dev/null 2>&1
  for page in ${pages[*]}; do
    chromium --headless --no-sandbox --disable-gpu --hide-scrollbars --force-device-scale-factor=2 \
      --window-size=1280,1000 --screenshot=images/registry-\$page.png file:///work/mockups/.build/\$page.html 2>/dev/null
  done"
echo "rendered into $root/images"
