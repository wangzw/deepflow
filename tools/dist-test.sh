#!/usr/bin/env bash
# Tests for make dist and make dist-check in a throwaway checkout: copies of the Makefile,
# tools/with-tmpdir.sh, tools/dist-verify.sh and deploy/, and a Go module without
# dependencies whose programs and stand-ins for the supervisor and the credential helper are
# one-line programs. Only the host architecture is built.
# The temporary directory of the test is created under .workflow/tmp/ of the checkout that
# contains this script, ignoring TMPDIR, and removed on every exit.
set -uo pipefail

script_dir=$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P) || exit 1
root=$(dirname -- "$script_dir")
tmp_base=$root/.workflow/tmp

mkdir -p -- "$tmp_base" || exit 1
work=$(mktemp -d "$tmp_base/deepflow-dist-test.XXXXXX") || exit 1
echo "Temporary directory: $work"
start=$SECONDS

failures=0
fail() {
  printf '%s\n' "$*" >&2
  failures=$((failures + 1))
}

cleanup() {
  local status=$?
  trap '' INT TERM HUP
  if [ -z "$work" ] || [[ $work != "$tmp_base"/?* || $work == */../* ]]; then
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

real_go=$(command -v go) || {
  echo "go is not on PATH" >&2
  exit 1
}
host_arch=$(go env GOARCH) || exit 1
other_arch=amd64
[ "$host_arch" = amd64 ] && other_arch=arm64

co=$work/checkout
co_tmp=$co/.workflow/tmp
outside=$work/outside
moved=$work/moved
mkdir -p -- "$co/tools" "$outside" "$moved" "$work/bin"
cp -- "$root/Makefile" "$co/Makefile" || fail "Makefile is missing"
cp -- "$script_dir/with-tmpdir.sh" "$script_dir/dist-verify.sh" "$co/tools/" ||
  fail "tools/with-tmpdir.sh or tools/dist-verify.sh is missing"
cp -R -- "$root/deploy" "$co/deploy" || fail "deploy/ is missing"
cat >"$co/go.mod" <<'EOF'
module example.test/dist

go 1.24
EOF
for pkg in cmd/deepflow cmd/deepflow-step cmd/deepflow-check-result standin/supervisor standin/helper; do
  mkdir -p -- "$co/$pkg"
  printf 'package main\n\nfunc main() {}\n' >"$co/$pkg/main.go"
done

# A go on PATH that records TMPDIR, GOTMPDIR and its subcommand, then runs the real go.
log=$work/go.log
: >"$log"
cat >"$work/bin/go" <<'EOF'
#!/usr/bin/env bash
printf '%s|%s|%s\n' "${TMPDIR-}" "${GOTMPDIR-}" "${1-}" >>"$DIST_TEST_LOG"
exec "$DIST_TEST_GO" "$@"
EOF
chmod +x -- "$work/bin/go"

# mk <name> <make argument>... runs make in the throwaway checkout with an unrelated TMPDIR
# and the stand-in supervisor and helper, leaving the exit status in $status and the output
# in $work/<name>.out.
mk() {
  local name=$1
  shift
  PATH="$work/bin:$PATH" DIST_TEST_LOG=$log DIST_TEST_GO=$real_go TMPDIR=$outside \
    make -C "$co" SUPERVISOR_PKG=example.test/dist/standin/supervisor \
    HELPER_PKG=example.test/dist/standin/helper "$@" >"$work/$name.out" 2>&1 </dev/null
  status=$?
}

summary() { tail -n 5 "$work/$1.out" | tr '\n' ' '; }

# expect_ok <name> <make argument>... requires exit 0.
expect_ok() {
  local name=$1
  shift
  mk "$name" "$@"
  [ "$status" -eq 0 ] || fail "$name: make $* failed with $status: $(summary "$name")"
}

# expect_fail <name> <fixed string> <make argument>... requires a non-zero exit and the
# string in the output.
expect_fail() {
  local name=$1 text=$2
  shift 2
  mk "$name" "$@"
  if [ "$status" -eq 0 ]; then
    fail "$name: make $* succeeded, expected a failure"
  elif ! grep -qF -- "$text" "$work/$name.out"; then
    fail "$name: the output lacks '$text': $(summary "$name")"
  fi
}

programs='deepflow deepflow-step deepflow-check-result supervisor credential-helper'
host_dir=$co/dist/$host_arch

# 1. make help lists both targets.
expect_ok help help
for target in dist dist-check; do
  grep -qE "^  $target " "$work/help.out" || fail "help: $target is not listed: $(summary help)"
done

# 2. The full layout for the host architecture, and nothing for the other one.
expect_ok full dist "DIST_ARCHS=$host_arch"
for name in $programs; do
  if [ ! -f "$host_dir/$name" ] || [ ! -x "$host_dir/$name" ]; then
    fail "full: $host_dir/$name was not built"
  fi
done
[ ! -e "$co/dist/$other_arch" ] || fail "full: $co/dist/$other_arch was created although DIST_ARCHS=$host_arch"
for sample in "$root"/deploy/*; do
  cmp -s -- "$sample" "$co/dist/deploy/${sample##*/}" ||
    fail "full: dist/deploy/${sample##*/} is not a copy of deploy/${sample##*/}"
done
expect_ok full-check dist-check "DIST_ARCHS=$host_arch"

# 3. dist-check covers both architectures by default.
expect_fail default-archs "dist/$other_arch: program directory is missing" dist-check

# 4. DIST_BUNDLED reaches the verifier.
printf 'planted\n' >"$host_dir/planted"
expect_fail bundled "dist/$host_arch/planted: not executable" dist-check "DIST_ARCHS=$host_arch" DIST_BUNDLED=planted

# 5. A second dist succeeds and leaves a file it did not build in place.
expect_ok again dist "DIST_ARCHS=$host_arch"
[ "$(cat -- "$host_dir/planted" 2>/dev/null)" = planted ] || fail "again: $host_dir/planted did not survive a second dist"

# 6. dist-check fails when a program is gone.
mv -- "$host_dir/supervisor" "$moved/supervisor"
expect_fail tampered "dist/$host_arch/supervisor: missing" dist-check "DIST_ARCHS=$host_arch"

# 7. Without cmd/deepflow-check-result, dist skips it and dist-check does not require it; with
# the directory back, dist-check requires it.
mv -- "$co/cmd/deepflow-check-result" "$moved/deepflow-check-result"
expect_ok no-check-result dist DIST_DIR=out-ncr "DIST_ARCHS=$host_arch"
[ ! -e "$co/out-ncr/$host_arch/deepflow-check-result" ] ||
  fail "no-check-result: deepflow-check-result was built without cmd/deepflow-check-result"
expect_ok no-check-result-check dist-check DIST_DIR=out-ncr "DIST_ARCHS=$host_arch"
mv -- "$moved/deepflow-check-result" "$co/cmd/deepflow-check-result"
expect_fail check-result-back "out-ncr/$host_arch/deepflow-check-result: missing" \
  dist-check DIST_DIR=out-ncr "DIST_ARCHS=$host_arch"

# 8. Without cmd/deepflow, dist fails and says so.
mv -- "$co/cmd/deepflow" "$moved/deepflow"
expect_fail no-deepflow "dist: cannot build deepflow for $host_arch from ./cmd/deepflow" \
  dist DIST_DIR=out-nodf "DIST_ARCHS=$host_arch"
mv -- "$moved/deepflow" "$co/cmd/deepflow"

# 9. Every go command of both targets ran with TMPDIR and GOTMPDIR set to one directory directly
# under .workflow/tmp/ of the checkout, removed afterwards, and nothing went to the outer TMPDIR.
for sub in build version; do
  cut -d '|' -f 3 "$log" | grep -qx "$sub" || fail "wrapper: no 'go $sub' was recorded"
done
while IFS='|' read -r seen_tmp seen_gotmp _; do
  if [ "$seen_tmp" != "$seen_gotmp" ] || [ "$(dirname -- "$seen_tmp")" != "$co_tmp" ]; then
    fail "wrapper: a go command saw TMPDIR '$seen_tmp' and GOTMPDIR '$seen_gotmp', not the same directory directly under $co_tmp"
  elif [ -e "$seen_tmp" ]; then
    fail "wrapper: $seen_tmp was not removed"
  fi
done <"$log"
written=$(find "$outside" -mindepth 1 -maxdepth 1 | tr '\n' ' ')
[ -z "$written" ] || fail "wrapper: files were written to the outer TMPDIR: $written"

echo "dist-test.sh: $((SECONDS - start)) s"
if [ "$failures" -ne 0 ]; then
  echo "dist-test: $failures check(s) failed" >&2
  exit 1
fi
echo "dist-test: all checks passed"
