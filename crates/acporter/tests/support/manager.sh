#!/bin/sh
# Runs a command inside a disposable user manager that owns a delegated cgroup.
# usage: manager.sh COMMAND [ARG...]
set -eu
[ "$#" -ge 1 ] || { echo "usage: manager.sh COMMAND [ARG...]" >&2; exit 2; }
: "${DBUS_SESSION_BUS_ADDRESS:=unix:path=${XDG_RUNTIME_DIR:?XDG_RUNTIME_DIR is not set}/bus}"
export DBUS_SESSION_BUS_ADDRESS
systemd=/usr/lib/systemd/systemd
[ -x "$systemd" ] || systemd=/lib/systemd/systemd
# Short name: the runtime's varlink socket path must stay under 108 bytes.
work=$(mktemp -d "${TMPDIR:-/tmp}/acp-m-XXXXXX")
# The nested manager creates `runtime/systemd/inaccessible` with mode 0555
# holding a 000 directory, a 000 regular file, a fifo, a socket and a device
# node, and recreates them while it lives. Cleanup waits for the manager to
# exit before removing, restores owner access over the tree before every
# removal attempt, treats chmod failure as nonfatal, and reports a work
# directory it could not remove without changing the command's exit status.
cleanup() {
  status=$?
  pid=$(cat "$work/manager.pid" 2>/dev/null || :)
  case "$pid" in
    ''|*[!0-9]*) ;;
    *)
      i=0
      while kill -0 "$pid" 2>/dev/null && [ "$i" -lt 100 ]; do
        sleep 0.1
        i=$((i + 1))
      done
      ;;
  esac
  i=0
  while [ -e "$work" ] && [ "$i" -lt 20 ]; do
    chmod -R u+rwX "$work" 2>/dev/null || :
    rm -rf "$work" 2>/dev/null || :
    [ -e "$work" ] || break
    i=$((i + 1))
    sleep 0.1
  done
  if [ -e "$work" ]; then
    echo "acporter: cleanup failed: $work remains after removal" >&2
  fi
  exit "$status"
}
trap cleanup EXIT
mkdir -p -m 700 "$work/runtime" "$work/config/systemd/user" "$work/home"
# dbus.socket and dbus.service give the manager the session bus it registers
# org.freedesktop.systemd1 on; without them a transient start is impossible.
printf '%s\n' \
  '[Unit]' \
  'Description=acporter test target' \
  'DefaultDependencies=no' \
  'Requires=dbus.socket' \
  'Wants=dbus.service' \
  'After=dbus.socket dbus.service' \
  > "$work/config/systemd/user/acporter-test.target"
status=0
systemd-run --user --quiet --scope --unit="acporter-test-$$" -p Delegate=1 \
  env -i HOME="$work/home" PATH="$PATH" TMPDIR="${TMPDIR:-/tmp}" SYSTEMD="$systemd" \
  WORK="$work" ACP_TEST_REAL_HOME="$HOME" \
  XDG_RUNTIME_DIR="$work/runtime" XDG_CONFIG_HOME="$work/config" \
  sh -c '
    export DBUS_SESSION_BUS_ADDRESS="unix:path=$XDG_RUNTIME_DIR/bus"
    "$SYSTEMD" --user --unit=acporter-test.target &
    manager=$!
    printf "%s\n" "$manager" > "$WORK/manager.pid"
    i=0
    while ! systemctl --user show -p Version --value >/dev/null 2>&1; do
      i=$((i + 1))
      if [ "$i" -ge 100 ]; then echo "acporter: the test user manager did not start" >&2; exit 1; fi
      sleep 0.1
    done
    i=0
    while ! busctl --user status org.freedesktop.systemd1 >/dev/null 2>&1; do
      i=$((i + 1))
      if [ "$i" -ge 100 ]; then echo "acporter: the test manager bus name did not appear" >&2; exit 1; fi
      sleep 0.1
    done
    ACP_TEST_MANAGER=1
    export ACP_TEST_MANAGER
    "$@"
    status=$?
    systemctl --user exit >/dev/null 2>&1
    i=0
    while kill -0 "$manager" 2>/dev/null && [ "$i" -lt 50 ]; do sleep 0.1; i=$((i + 1)); done
    kill "$manager" 2>/dev/null
    # Wait for the manager to die before the work directory is removed: a
    # live manager recreates `runtime/systemd/inaccessible` while the
    # cleanup runs.
    i=0
    while kill -0 "$manager" 2>/dev/null && [ "$i" -lt 100 ]; do sleep 0.1; i=$((i + 1)); done
    exit "$status"
  ' sh "$@" || status=$?
exit "$status"
