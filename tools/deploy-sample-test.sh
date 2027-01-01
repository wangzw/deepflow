#!/usr/bin/env bash
# Checks deploy/deepflow.service: the keys that carry the deployment requirements of
# design-host are present, and systemd-analyze accepts the file when it is available.
# The sample was not started under a real systemd by this test or by the unit that added it.
set -uo pipefail

script_dir=$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P) || exit 1
root=$(dirname -- "$script_dir")
unit=$root/deploy/deepflow.service
tmp_base=$root/.workflow/tmp

work=""
cleanup() {
  local status=$?
  trap '' INT TERM HUP
  [ -n "$work" ] || exit "$status"
  if [[ $work != "$tmp_base"/?* || $work == */../* ]]; then
    echo "Not removing the temporary directory '$work': it is not under $tmp_base/" >&2
    [ "$status" -ne 0 ] || status=1
  elif ! rm -rf -- "$work" 2>/dev/null && ! { chmod -R u+rwX -- "$work" && rm -rf -- "$work"; }; then
    echo "Cannot remove the temporary directory '$work'" >&2
    [ "$status" -ne 0 ] || status=1
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 1' INT TERM HUP

failures=0
fail() {
  printf '%s\n' "$*" >&2
  failures=$((failures + 1))
}

require() {
  local description=$1 pattern=$2
  grep -Eq -- "$pattern" "$unit" || fail "deploy/deepflow.service: missing $description"
}

if [ ! -f "$unit" ]; then
  echo "Missing $unit" >&2
  exit 1
fi

for section in Unit Service Install; do
  require "section [$section]" "^\\[$section\\]\$"
done
require "a PATH that names a directory for gh and the system directories" '^Environment=PATH=[^ ]*(\.local/bin|/usr/local/bin)[^ ]*:/usr/bin'
require "StandardError=append:" '^StandardError=append:[^ ]+'
require "Restart=on-failure" '^Restart=on-failure$'
require "RestartSec=" '^RestartSec=[0-9]+'
require "a start rate limit that never gives up" '^StartLimitIntervalSec=0$'
require "an ExecStartPre that waits for docker" '^ExecStartPre=.*docker'
require "an ExecStart that runs deepflow serve with --config" '^ExecStart=[^ ]*/deepflow serve --config [^ ]+'
require "WantedBy=default.target" '^WantedBy=default\.target$'
if grep -Eq '^(User|Group)=' "$unit"; then
  fail "deploy/deepflow.service: a user unit must not set User= or Group="
fi
if grep -Eq '^WantedBy=multi-user' "$unit"; then
  fail "deploy/deepflow.service: a user unit cannot be wanted by multi-user.target"
fi

if command -v systemd-analyze >/dev/null 2>&1; then
  mkdir -p -- "$tmp_base" || exit 1
  work=$(mktemp -d "$tmp_base/deepflow-deploy-sample-test.XXXXXX") || exit 1
  sed -e 's|^ExecStart=[^ ]*|ExecStart=/bin/true|' -e 's|^ExecStartPre=.*|ExecStartPre=/bin/true|' \
    "$unit" >"$work/deepflow.service"
  if ! out=$(systemd-analyze --user verify "$work/deepflow.service" 2>&1); then
    fail "systemd-analyze --user verify failed: $out"
  fi
else
  echo "Skipped systemd-analyze verify: systemd-analyze is not installed"
fi

if [ "$failures" -ne 0 ]; then
  echo "$failures check(s) failed" >&2
  exit 1
fi
echo "deploy sample checks passed"
