#!/usr/bin/env bash
# Tests for tools/bundle.sh that need neither Docker nor the network: usage errors, and the
# layout check (check --layout-only) on stand-in trees.
# The trees are created under .workflow/tmp/ of the checkout that contains this script,
# ignoring TMPDIR, and removed on every exit.
set -uo pipefail

script_dir=$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P) || exit 1
root=$(dirname -- "$script_dir")
tmp_base=$root/.workflow/tmp
bundle=$script_dir/bundle.sh

mkdir -p -- "$tmp_base" || exit 1
work=$(mktemp -d "$tmp_base/deepflow-bundle-test.XXXXXX") || exit 1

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
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

# run_bundle runs the script, leaving its exit status in $status and its output in $output.
run_bundle() {
  output=$("$bundle" "$@" 2>&1)
  status=$?
}

expect_status() {
  local name=$1 want=$2
  shift 2
  run_bundle "$@"
  if [ "$status" -ne "$want" ]; then
    fail "$name: exit status $status, want $want; output: $output"
  fi
}

expect_output() {
  local name=$1 text=$2
  case $output in
  *"$text"*) ;;
  *) fail "$name: output does not contain '$text': $output" ;;
  esac
}

# make_tree creates a stand-in tree with every entry of the layout.
make_tree() {
  local dir=$1 f
  mkdir -p "$dir/bin" "$dir/libexec/git-core" "$dir/share/git-core/templates" "$dir/etc"
  for f in bin/git bin/ssh bin/gh libexec/sh libexec/gh libexec/git-core/git-remote-https; do
    printf '#!/bin/sh\n' >"$dir/$f"
    chmod 755 "$dir/$f"
  done
  echo certificates >"$dir/etc/ca-certificates.crt"
}

# Step 1: usage errors exit 2.
expect_status "no arguments" 2
expect_status "unknown command" 2 frobnicate
expect_status "build without arguments" 2 build
expect_status "build without architecture" 2 build "$work/out"
expect_status "build with unknown architecture" 2 build "$work/out" riscv64
expect_status "build with extra argument" 2 build "$work/out" arm64 extra
expect_status "check without arguments" 2 check
expect_status "check without architecture" 2 check --layout-only "$work"
expect_status "check with unknown architecture" 2 check --layout-only "$work" riscv64
expect_status "check with unknown option" 2 check --frobnicate "$work" arm64
expect_status "check with extra argument" 2 check --layout-only "$work" arm64 extra
expect_status "inside without the build container" 2 --inside arm64
if [ -e "$work/out" ]; then
  fail "a usage error created the output directory"
fi

# Step 2: a complete tree passes, whichever architecture is named.
make_tree "$work/good"
expect_status "complete tree, arm64" 0 check --layout-only "$work/good" arm64
expect_status "complete tree, amd64, option last" 0 check "$work/good" amd64 --layout-only

# Step 3: a missing directory fails.
expect_status "missing directory" 1 check --layout-only "$work/absent" arm64

# Step 4: each kind of problem alone is reported.
make_tree "$work/missing"
rm "$work/missing/libexec/sh"
expect_status "missing entry" 1 check --layout-only "$work/missing" arm64
expect_output "missing entry" "missing: libexec/sh"

make_tree "$work/noexec"
chmod 644 "$work/noexec/bin/ssh"
expect_status "non-executable program" 1 check --layout-only "$work/noexec" arm64
expect_output "non-executable program" "not an executable file: bin/ssh"

make_tree "$work/emptyca"
: >"$work/emptyca/etc/ca-certificates.crt"
expect_status "empty CA file" 1 check --layout-only "$work/emptyca" arm64
expect_output "empty CA file" "empty file: etc/ca-certificates.crt"

make_tree "$work/symlink"
ln -s git "$work/symlink/bin/git-link"
expect_status "symbolic link" 1 check --layout-only "$work/symlink" arm64
expect_output "symbolic link" "symbolic link: bin/git-link"

# Step 5: all problems of one tree are listed in one run.
make_tree "$work/all"
rm "$work/all/libexec/gh"
chmod 644 "$work/all/bin/ssh"
: >"$work/all/etc/ca-certificates.crt"
ln -s git "$work/all/bin/git-link"
expect_status "every problem" 1 check --layout-only "$work/all" arm64
expect_output "every problem" "missing: libexec/gh"
expect_output "every problem" "not an executable file: bin/ssh"
expect_output "every problem" "empty file: etc/ca-certificates.crt"
expect_output "every problem" "symbolic link: bin/git-link"

# Step 6: a build for an architecture the host cannot run is refused before Docker is used.
case $(uname -m) in
x86_64) foreign=arm64 binfmt=/proc/sys/fs/binfmt_misc/qemu-aarch64 ;;
*) foreign=amd64 binfmt=/proc/sys/fs/binfmt_misc/qemu-x86_64 ;;
esac
if [ ! -e "$binfmt" ]; then
  expect_status "foreign architecture" 1 build "$work/foreign" "$foreign"
  expect_output "foreign architecture" "cannot run linux/$foreign"
  if [ -e "$work/foreign" ]; then
    fail "a refused build created the output directory"
  fi
fi

if [ "$failures" -ne 0 ]; then
  echo "bundle-test: $failures failure(s)" >&2
  exit 1
fi
echo "bundle-test: all cases passed"
