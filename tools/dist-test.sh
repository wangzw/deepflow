#!/usr/bin/env bash
# Tests for make dist and make dist-check in a throwaway checkout: copies of the Makefile,
# tools/with-tmpdir.sh, tools/dist-verify.sh and deploy/, and a Go module without
# dependencies whose programs and stand-ins for the supervisor and the credential helper are
# one-line programs. The entries that tools/bundle.sh build writes are planted as stand-ins,
# taken from the Makefile's DIST_BUNDLED and DIST_FILES. Only the host architecture is built.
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
for pkg in cmd/deepflow cmd/deepflow-step cmd/deepflow-check-result cmd/deepflow-otel-headers \
  standin/supervisor standin/helper; do
  mkdir -p -- "$co/$pkg"
  printf 'package main\n\nfunc main() {}\n' >"$co/$pkg/main.go"
done

# The default lists of the entries tools/bundle.sh build writes, as the Makefile assigns them.
bundled=$(sed -n 's/^DIST_BUNDLED := //p' "$co/Makefile")
data_files=$(sed -n 's/^DIST_FILES := //p' "$co/Makefile")
if [ -z "$bundled" ] || [ -z "$data_files" ]; then
  echo "The Makefile lacks a one-line 'DIST_BUNDLED := ...' or 'DIST_FILES := ...'" >&2
  exit 1
fi
printf '#!/bin/sh\nexit 0\n' >"$work/standin-exec"
chmod +x -- "$work/standin-exec"
printf 'stand-in\n' >"$work/standin-file"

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

top_programs='deepflow supervisor credential-helper'
bin_programs='deepflow-step deepflow-check-result deepflow-otel-headers'
host_dir=$co/dist/$host_arch

# 1. make help lists both targets.
expect_ok help help
for target in dist dist-check; do
  grep -qE "^  $target " "$work/help.out" || fail "help: $target is not listed: $(summary help)"
done

# 2. The full layout for the host architecture, and nothing for the other one. With stand-ins
# for the entries of DIST_BUNDLED and DIST_FILES, dist-check passes.
expect_ok full dist "DIST_ARCHS=$host_arch"
for name in $top_programs; do
  if [ ! -f "$host_dir/$name" ] || [ ! -x "$host_dir/$name" ]; then
    fail "full: $host_dir/$name was not built"
  fi
done
for name in $bin_programs; do
  if [ ! -f "$host_dir/bin/$name" ] || [ ! -x "$host_dir/bin/$name" ]; then
    fail "full: $host_dir/bin/$name was not built"
  fi
  [ ! -e "$host_dir/$name" ] || fail "full: $name was written to the top of $host_dir"
done
[ ! -e "$co/dist/$other_arch" ] || fail "full: $co/dist/$other_arch was created although DIST_ARCHS=$host_arch"
for sample in "$root"/deploy/*; do
  cmp -s -- "$sample" "$co/dist/deploy/${sample##*/}" ||
    fail "full: dist/deploy/${sample##*/} is not a copy of deploy/${sample##*/}"
done
for name in $bundled; do
  mkdir -p -- "$(dirname -- "$host_dir/$name")" && cp -- "$work/standin-exec" "$host_dir/$name"
done
for name in $data_files; do
  mkdir -p -- "$(dirname -- "$host_dir/$name")" && cp -- "$work/standin-file" "$host_dir/$name"
done
expect_ok full-check dist-check "DIST_ARCHS=$host_arch"

# 3. dist-check covers both architectures by default.
expect_fail default-archs "dist/$other_arch: program directory is missing" dist-check

# 4. DIST_BUNDLED and DIST_FILES reach the verifier: a missing bundled entry and an empty data
# file each fail.
first_bundled=${bundled%% *}
mv -- "$host_dir/$first_bundled" "$moved/bundled"
expect_fail no-bundled "dist/$host_arch/$first_bundled: missing" dist-check "DIST_ARCHS=$host_arch"
mv -- "$moved/bundled" "$host_dir/$first_bundled"
first_file=${data_files%% *}
: >"$host_dir/$first_file"
expect_fail empty-file "dist/$host_arch/$first_file: empty" dist-check "DIST_ARCHS=$host_arch"
cp -- "$work/standin-file" "$host_dir/$first_file"

# 5. A second dist succeeds and leaves the entries it did not build in place.
expect_ok again dist "DIST_ARCHS=$host_arch"
for name in $bundled; do
  cmp -s -- "$work/standin-exec" "$host_dir/$name" || fail "again: $host_dir/$name did not survive a second dist"
done
for name in $data_files; do
  cmp -s -- "$work/standin-file" "$host_dir/$name" || fail "again: $host_dir/$name did not survive a second dist"
done

# 6. dist-check fails when a program is gone.
mv -- "$host_dir/supervisor" "$moved/supervisor"
expect_fail tampered "dist/$host_arch/supervisor: missing" dist-check "DIST_ARCHS=$host_arch"

# 7. Without cmd/deepflow, dist fails and says so.
mv -- "$co/cmd/deepflow" "$moved/deepflow"
expect_fail no-deepflow "dist: cannot build deepflow for $host_arch from ./cmd/deepflow" \
  dist DIST_DIR=out-nodf "DIST_ARCHS=$host_arch"
mv -- "$moved/deepflow" "$co/cmd/deepflow"

# 8. Every go command of both targets ran with TMPDIR and GOTMPDIR set to one directory directly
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
