#!/bin/sh
# Publishes the tagged build as an immutable release, then exercises
# verification against it. A re-run after a published release only repeats
# the verification: it never uploads, edits, or republishes.
# usage: publish.sh DIST
# env: GH_TOKEN, GH_REPO (owner/name); the tag comes from GH_REF_NAME when
# passed explicitly, otherwise from GITHUB_REF_NAME, which Actions sets.
# ACPORTER_IMMUTABILITY_TOKEN reads the immutable-releases setting; Actions
# must provide it, elsewhere it is optional.
set -eu
dist=${1:?usage: publish.sh DIST}
tag=${GH_REF_NAME:-${GITHUB_REF_NAME:-}}
repo=${GH_REPO:-}
[ -n "$tag" ] && [ -n "$repo" ] || { echo "GH_REPO and GH_REF_NAME or GITHUB_REF_NAME are required" >&2; exit 2; }
valid_tag() {
  case $1 in
    v*) version=${1#v} ;;
    *) return 1 ;;
  esac
  case $version in
    *.*.*) ;;
    *) return 1 ;;
  esac
  case $version in
    *.*.*.*) return 1 ;;
  esac
  major=${version%%.*}
  rest=${version#*.}
  minor=${rest%%.*}
  patch=${rest#*.}
  for part in "$major" "$minor" "$patch"; do
    [ -n "$part" ] && [ "${#part}" -le 9 ] || return 1
    case $part in
      *[!0123456789]*) return 1 ;;
    esac
  done
  return 0
}
valid_tag "$tag" || {
  echo "publish.sh: invalid tag; expected vMAJOR.MINOR.PATCH" >&2
  exit 2
}
# The immutable-releases GET is a repository-administration read that the
# workflow token cannot answer. Actions must supply the administration
# token; elsewhere the ambient gh credentials of an administrator answer.
if [ "${GITHUB_ACTIONS:-}" = true ] && [ -z "${ACPORTER_IMMUTABILITY_TOKEN:-}" ]; then
  echo "ACPORTER_IMMUTABILITY_TOKEN is not set; the workflow cannot read the immutable-releases setting" >&2
  exit 1
fi
setting_get() {
  if [ -n "${ACPORTER_IMMUTABILITY_TOKEN:-}" ]; then
    GH_TOKEN=$ACPORTER_IMMUTABILITY_TOKEN gh api "repos/$repo/immutable-releases" --jq .enabled
  else
    gh api "repos/$repo/immutable-releases" --jq .enabled
  fi
}
setting=$(setting_get) || {
  echo "cannot read the immutable-releases setting for $repo" >&2
  exit 1
}
[ "$setting" = true ] || {
  echo "release immutability is off for $repo" >&2
  exit 1
}
draft=$(gh release view "$tag" --repo "$repo" --json isDraft --jq .isDraft 2>/dev/null || echo true)
if [ "$draft" = true ]; then
  gh release view "$tag" --repo "$repo" >/dev/null 2>&1 ||
    gh release create "$tag" --repo "$repo" --draft --verify-tag \
      --title "acporter $tag" --notes-file "$dist/release-notes.md"
  gh release upload "$tag" --repo "$repo" --clobber \
    "$dist/acporter" "$dist/acporter.service" "$dist/install.sh"
  # Publishing belongs to the draft transition only. A published release is
  # immutable and is never edited again, not even its latest flag.
  gh release edit "$tag" --repo "$repo" --draft=false --latest
fi
i=0
until gh release verify "$tag" --repo "$repo" >/dev/null 2>&1; do
  i=$((i + 1))
  [ "$i" -lt 13 ] || { gh release verify "$tag" --repo "$repo"; exit 1; }
  sleep 5
done
# The published release object must carry the immutable flag before the run
# reports success. This release read stays with GH_TOKEN.
immutable=$(gh api "repos/$repo/releases/tags/$tag" --jq .immutable) || {
  echo "cannot read the published release object for $tag in $repo" >&2
  exit 1
}
[ "$immutable" = true ] || {
  echo "gh: release $tag in $repo reports immutable=$immutable" >&2
  exit 1
}
echo "RELEASE_RECORD | verify | release=$tag repo=$repo | immutable-release=verified"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
gh release download "$tag" --repo "$repo" --dir "$work"
for asset in acporter acporter.service install.sh; do
  gh release verify-asset "$tag" "$work/$asset" --repo "$repo" >/dev/null
  cmp "$work/$asset" "$dist/$asset"
done
echo "RELEASE_RECORD | verify | assets=acporter,acporter.service,install.sh | correct-release=accepted"
# Every negative check follows the same verification against the real
# release, so its failure isolates the one changed attribute. gh answers
# "release not found" for a missing tag and a missing repository alike, so
# the exit status, not the message text, is the observed signal.
reject() {
  label=$1
  shift
  if "$@" >/dev/null 2>&1; then echo "RELEASE_RECORD | verify | $label=accepted" >&2; exit 1; fi
  echo "RELEASE_RECORD | verify | $label=rejected"
}
reject wrong-tag gh release verify-asset "${tag}-absent" "$work/acporter" --repo "$repo"
reject wrong-repository gh release verify-asset "$tag" "$work/acporter" --repo example/not-acporter
cp "$work/acporter" "$work/acporter.pristine"
orig=$(dd if="$work/acporter" bs=1 skip=64 count=1 status=none | od -An -tu1 | tr -d '[:space:]')
[ -n "$orig" ] || { echo "cannot read byte 64 of $work/acporter" >&2; exit 1; }
printf '%b' "\\0$(printf '%03o' $(( (orig + 1) % 256 )))" | dd of="$work/acporter" bs=1 seek=64 count=1 conv=notrunc status=none
if cmp -s "$work/acporter" "$work/acporter.pristine"; then
  echo "RELEASE_RECORD | verify | damaged-asset=unchanged" >&2
  exit 1
fi
reject damaged-asset gh release verify-asset "$tag" "$work/acporter" --repo "$repo"
