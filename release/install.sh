#!/bin/sh
# Installs one tagged acporter release for the current user.
# Verify this script before running it:
#   gh release verify TAG --repo victorzhuk/acporter
#   gh release verify-asset TAG ./install.sh --repo victorzhuk/acporter
# The script also requires the public release object to report
# immutable=true before it downloads any asset.
# usage: install.sh TAG
set -eu
[ "$#" -eq 1 ] || { echo "usage: install.sh <tag>" >&2; exit 2; }
tag=$1
repo=victorzhuk/acporter
work=$(mktemp -d "${TMPDIR:-/tmp}/acporter-install-XXXXXX")
trap 'rm -rf "$work"' EXIT
release_json=$(curl -fsSL "https://api.github.com/repos/$repo/releases/tags/$tag") || {
  echo "install.sh: cannot fetch release $tag from the public API" >&2
  exit 1
}
[ "$(printf '%s\n' "$release_json" | jq -r '.immutable // false')" = true ] || {
  echo "install.sh: release $tag is not immutable; refusing to install" >&2
  exit 1
}
gh release verify "$tag" --repo "$repo" >/dev/null
for asset in acporter acporter.service; do
  curl -fsSLo "$work/$asset" "https://github.com/$repo/releases/download/$tag/$asset"
  gh release verify-asset "$tag" "$work/$asset" --repo "$repo" >/dev/null
done
chmod 0755 "$work/acporter"
"$work/acporter" install "$tag" --unit "$work/acporter.service"
