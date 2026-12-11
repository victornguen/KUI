#!/usr/bin/env bash
# Copies docs/wiki/*.md to the GitHub wiki. GitHub creates the wiki repository
# only when its first page is saved in the browser: open
# https://github.com/victornguen/KUI/wiki, click "Create the first page", save,
# then run this script. Images stay in docs/images of the main repository.
set -euo pipefail
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
git clone --quiet git@github.com:victornguen/KUI.wiki.git "$work"
cp wiki/*.md "$work"/
cd "$work"
git add -A
git commit --quiet -m "Documentation from docs/wiki" || { echo "wiki is up to date"; exit 0; }
git push --quiet
echo "published: https://github.com/victornguen/KUI/wiki"
