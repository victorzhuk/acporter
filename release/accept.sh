#!/bin/sh
# Release acceptance on the support host: verifies the published release,
# measures the release candidate, runs the acceptance scenarios with a
# bounded time and one worker, and writes the release report.
# usage: release/accept.sh TAG   (run on master at or after the tagged commit)
set -eu
[ "$#" -eq 1 ] || {
  echo "usage: release/accept.sh TAG" >&2
  exit 2
}
tag=$1
newline='
'
case $tag in
  *"$newline"*)
    echo "release/accept.sh: invalid tag; expected vMAJOR.MINOR.PATCH" >&2
    exit 2
    ;;
esac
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
  echo "release/accept.sh: invalid tag; expected vMAJOR.MINOR.PATCH" >&2
  exit 2
}
repo=victorzhuk/acporter
root=$(git rev-parse --show-toplevel)
cd "$root"
[ -z "$(git status --porcelain)" ] || {
  echo "release/accept.sh: the working tree is not clean" >&2
  exit 1
}
git merge-base --is-ancestor "$tag" HEAD || {
  echo "release/accept.sh: $tag is not an ancestor of HEAD; update master first" >&2
  exit 1
}
git check-ignore -q "$root/scratchpad/release-$tag" || {
  echo "release/accept.sh: scratchpad/ is not ignored by git; refusing to write release evidence" >&2
  exit 1
}
out="$root/scratchpad/release-$tag"
umask 077
mkdir -p "$out"
# The verification reads the release attestation, which the attestation API
# gates behind attestations: read for fine-grained tokens. Before the first
# publication the repository has no attestation to list, so the permission
# can only be proven by the verification itself; a failure names the causes.
gh release verify "$tag" --repo "$repo" || {
  if gh api "repos/$repo/releases/tags/$tag" --jq .immutable >/dev/null 2>&1; then
    echo "release/accept.sh: $tag exists in $repo but gh release verify failed; the token needs attestations: read, or the release is not the attested immutable one" >&2
  else
    echo "release/accept.sh: gh has no release $tag for $repo" >&2
  fi
  exit 1
}
[ "$(gh api "repos/$repo/releases/tags/$tag" --jq .immutable)" = true ] || {
  echo "release/accept.sh: $tag in $repo does not report immutable=true" >&2
  exit 1
}
stage=$(mktemp -d "$out/stage-XXXXXX")
cleanup() {
  rm -rf "$stage"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
gh release download "$tag" --repo "$repo" --dir "$stage" --clobber \
  --pattern acporter --pattern acporter.service --pattern install.sh
for asset in acporter acporter.service install.sh; do
  gh release verify-asset "$tag" "$stage/$asset" --repo "$repo" >/dev/null
done
for asset in acporter.service install.sh; do
  cmp "release/$asset" "$stage/$asset" || {
    echo "release/accept.sh: release/$asset differs from the $tag asset; check out a commit whose release/$asset matches $tag" >&2
    exit 1
  }
done
chmod 0755 "$stage/acporter"
[ "$("$stage/acporter" --version)" = "acporter ${tag#v}" ] || {
  echo "release/accept.sh: $tag candidate reports an unexpected --version" >&2
  exit 1
}
LC_ALL=C release/inspect-elf.sh "$stage/acporter" > "$stage/elf.txt" || {
  echo "release/accept.sh: release/inspect-elf.sh failed for the $tag candidate" >&2
  exit 1
}
grep '^RELEASE_RECORD | elf |' "$stage/elf.txt" > "$stage/elf.records" || {
  echo "release/accept.sh: release/inspect-elf.sh printed no ELF record for the $tag candidate" >&2
  exit 1
}
mv -f "$stage/acporter" "$out/acporter"
mv -f "$stage/acporter.service" "$out/acporter.service"
mv -f "$stage/install.sh" "$out/install.sh"
mv -f "$stage/elf.records" "$out/elf.records"
digest=$(sha256sum "$out/acporter")
digest=${digest%% *}
: > "$out/scenarios"
run_scenario() {
  name=$1
  shift
  if "$@" >"$out/$name.log" 2>&1; then
    echo "$name pass" >> "$out/scenarios"
  else
    echo "$name fail" >> "$out/scenarios"
  fi
}
scenario() {
  name=$1
  shift
  echo "$name candidate_sha256=$digest" >> "$out/scenarios"
  run_scenario "$name" crates/acporter/tests/support/manager.sh env "ACP_RELEASE_EXE=$out/acporter" "CARGO_TARGET_DIR=$CARGO_TARGET_DIR" "$@"
}
release_tag="ACP_RELEASE_TAG=$tag"
# The wrapper replaces HOME with a disposable one, so the toolchain state is
# carried by absolute path: the caller's values when set, otherwise the
# canonical locations under the original HOME.
cargo_home=${CARGO_HOME:-"$HOME/.cargo"}
rustup_home=${RUSTUP_HOME:-"$HOME/.rustup"}
# Fixture binaries live with the acceptance harness, including when its
# commit is newer than the verified release.
export CARGO_TARGET_DIR="$root/target"
timeout 300 cargo build --locked -j 2 -p session --bin acp_peer
scenario release env "$release_tag" "CARGO_HOME=$cargo_home" "RUSTUP_HOME=$rustup_home" timeout 900 cargo test --locked -j 2 -p acporter --test release -- --ignored --test-threads=1 --nocapture
scenario install env "$release_tag" "CARGO_HOME=$cargo_home" "RUSTUP_HOME=$rustup_home" timeout 900 cargo test --locked -j 2 -p acporter --test install -- --ignored --test-threads=1 --nocapture
scenario hosts env "CARGO_HOME=$cargo_home" "RUSTUP_HOME=$rustup_home" timeout 900 cargo test --locked -j 2 -p acporter --test setup host_acceptance_matrix -- --exact --ignored --test-threads=1 --nocapture
# live_sources reads the host's provider credentials, so it runs outside the
# disposable manager with the inherited environment.
run_scenario sources timeout 900 cargo test --locked -j 2 -p session --test live_sources -- --ignored --test-threads=1 --nocapture
scenario isolation env "CARGO_HOME=$cargo_home" "RUSTUP_HOME=$rustup_home" timeout 900 cargo test --locked -j 2 -p acporter --test daemon -- two_turns_reach_one_worker_and_wrong_workspace_fails unavailable_isolation_fails_spawn_before_the_source_runs memory_exhaustion_fails_one_session_only --exact --ignored --test-threads=1 --nocapture
scenario nested env "CARGO_HOME=$cargo_home" "RUSTUP_HOME=$rustup_home" timeout 900 cargo test --locked -j 2 -p acporter --test nested -- --ignored --test-threads=1 --nocapture
# libtest with --nocapture prints the first output line of every test after
# the "test <name> ... " progress marker on the same line, so records are
# extracted by content wherever they sit on a line, one record per output
# line. Only the extracted records are reused and published; the raw logs
# stay in the scratchpad.
for log in release install hosts sources isolation; do
  grep -hEo '((RELEASE|INSTALL|SETUP|LIVE)_RECORD \| |ISOLATION_RECORD ).*' "$out/$log.log" > "$out/$log.records" || :
done
require_record() {
  grep -qF "$2" "$1" || echo "$2 missing" >> "$out/scenarios"
}
require_record "$out/elf.records" 'RELEASE_RECORD | elf |'
require_record "$out/release.records" 'RELEASE_RECORD | release |'
require_record "$out/release.records" 'RELEASE_RECORD | host |'
require_record "$out/release.records" 'RELEASE_RECORD | cold-spawn |'
require_record "$out/release.records" 'RELEASE_RECORD | daemon-timing |'
require_record "$out/release.records" 'RELEASE_RECORD | warm-status-p95 |'
require_record "$out/release.records" 'RELEASE_RECORD | provider-time |'
require_record "$out/release.records" 'RELEASE_RECORD | turn-telemetry |'
require_record "$out/release.records" 'RELEASE_RECORD | catalog |'
require_record "$out/release.log" "test release_report ..."
require_record "$out/install.records" 'INSTALL_RECORD | healthy |'
for state in enabled/active enabled/inactive disabled/inactive; do
  require_record "$out/install.records" "INSTALL_RECORD | rollback | prior=$state |"
done
for record in foreign-build first-install concurrent-edit failed-prior garbled-reports failed-stop incomplete-recovery; do
  require_record "$out/install.records" "INSTALL_RECORD | $record |"
done
for host in pi codex omp dsh agy droid; do
  require_record "$out/hosts.records" "SETUP_RECORD | $host |"
  require_record "$out/hosts.records" "SETUP_RECORD | $host fleet review |"
done
for source in agy omp dsh droid; do
  require_record "$out/sources.records" "LIVE_RECORD | $source |"
done
require_record "$out/sources.log" "test live_agy_model_config ..."
# Exact filters that match no test still exit 0, so each start marker
# proves the named test ran while the scenario exit status above gates its
# outcome. The memory test prints its ISOLATION_RECORD before libtest
# prints ok, so that record is required on its own.
for name in two_turns_reach_one_worker_and_wrong_workspace_fails unavailable_isolation_fails_spawn_before_the_source_runs memory_exhaustion_fails_one_session_only; do
  require_record "$out/isolation.log" "test $name ..."
done
for name in \
  nested_worker_cannot_spawn_while_the_parent_can \
  droid_shaped_child_cannot_spawn_or_control_while_the_parent_can \
  agy_shaped_child_cannot_spawn_while_the_parent_can \
  dsh_shaped_child_cannot_spawn_while_the_parent_can \
  droid_shaped_fleet_child_keeps_its_nested_denial \
  host_setup_keeps_source_launch_settings \
  a_nested_worker_may_list_the_catalog \
  a_nested_worker_keeps_its_denial_for_fleet_spawns; do
  require_record "$out/nested.log" "test $name ..."
done
require_record "$out/isolation.records" 'ISOLATION_RECORD hog='
size=$(sed -n 's/^RELEASE_RECORD | release |.*sizeTarget=\([a-z]*\).*/\1/p' "$out/release.records" | head -n 1)
latency=$(sed -n 's/^RELEASE_RECORD | warm-status-p95 |.*latencyTarget=\([a-z]*\).*/\1/p' "$out/release.records" | head -n 1)
# met and missed are valid measurements; anything else is recorded as a
# named missing in scenarios so the run still writes its rejection report.
case "$size" in
  met|missed) ;;
  *) echo "sizeTarget missing:${size:-nothing}" >> "$out/scenarios"; size=missing ;;
esac
case "$latency" in
  met|missed) ;;
  *) echo "latencyTarget missing:${latency:-nothing}" >> "$out/scenarios"; latency=missing ;;
esac
mkdir -p docs/releases
report="docs/releases/$tag.md"
{
  echo "# acporter $tag release report"
  echo
  echo "Tag commit \`$(git rev-parse "$tag^{commit}")\`, acceptance harness at \`$(git rev-parse HEAD)\`. Acceptance run $(date -u +%Y-%m-%dT%H:%M:%SZ) on the support host with a 900 s deadline and one test worker. The disposable user manager wrapper isolates every scenario except sources, which runs with the inherited environment."
  echo
  echo "## Assets"
  echo
  echo '```text'
  (cd "$out" && sha256sum acporter acporter.service install.sh)
  echo '```'
  echo
  echo "## Targets"
  echo
  echo "- Stripped size below 3,500,000 bytes: $size"
  echo "- Warm IPC p95 below 1,000 microseconds: $latency"
  echo
  echo "## Build and performance evidence"
  echo
  echo '```text'
  cat "$out/elf.records"
  cat "$out/release.records"
  echo '```'
  echo
  echo "Worker startup, local message handling, and provider time are reported separately. Provider time is not measured in this run. No performance benefit over a headless ACP client is claimed, because this run did not compare against one."
  echo
  echo "## Installer recovery"
  echo
  echo '```text'
  cat "$out/install.records"
  echo '```'
  echo
  echo "## Hosts, sources and isolation"
  echo
  echo '```text'
  cat "$out/hosts.records"
  cat "$out/sources.records"
  cat "$out/isolation.records"
  cat "$out/scenarios"
  echo '```'
  echo
  if grep -qE ' (fail|missing)' "$out/scenarios"; then
    echo "Release $tag is NOT accepted. Failed or missing scenarios above must be resolved before any host or source is advertised as supported."
  else
    echo "Release $tag is accepted. Hosts and sources are supported only as recorded above."
  fi
} > "$report"
if grep -qE ' (fail|missing)' "$out/scenarios"; then
  echo "release/accept.sh: failed or missing scenarios; see $report" >&2
  exit 1
fi
echo "release/accept.sh: report written to $report"
