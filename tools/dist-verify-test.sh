#!/usr/bin/env bash
# Tests for tools/dist-verify.sh on release trees built from one-line Go programs.
# The temporary directory of the test is created under .workflow/tmp/ of the checkout that
# contains this script, ignoring TMPDIR, and removed on every exit.
set -uo pipefail

script_dir=$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P) || exit 1
root=$(dirname -- "$script_dir")
verify=$script_dir/dist-verify.sh
tmp_base=$root/.workflow/tmp

mkdir -p -- "$tmp_base" || exit 1
work=$(mktemp -d "$tmp_base/deepflow-dist-verify-test.XXXXXX") || exit 1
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

export TMPDIR=$work GOTMPDIR=$work
host_arch=$(go env GOARCH) || exit 1

programs='deepflow bin/deepflow-step bin/deepflow-check-result bin/deepflow-otel-headers supervisor credential-helper'
bundled='bin/git bin/ssh libexec/git-core/git-remote-https'
files='etc/ca-certificates.crt'
samples='deepflow.service config.example.yaml'

# Sources: one program that exits 0 and one that exits 1.
src=$work/src
mkdir -p -- "$src/ok" "$src/bad" "$work/bin"
cat >"$src/go.mod" <<'EOF'
module example.test/dv

go 1.24
EOF
printf 'package main\n\nfunc main() {}\n' >"$src/ok/main.go"
printf 'package main\n\nimport "os"\n\nfunc main() { os.Exit(1) }\n' >"$src/bad/main.go"

# build <out> <pkg> <arch> [<CGO_ENABLED>] [<extra go build flag>]
build() {
  env -C "$src" CGO_ENABLED="${4:-0}" GOOS=linux GOARCH="$3" go build "${5:--trimpath}" -o "$1" "./$2" ||
    { fail "cannot build $2 for $3"; return 1; }
}
for a in amd64 arm64; do
  build "$work/bin/ok-$a" ok "$a"
done
build "$work/bin/bad-$host_arch" bad "$host_arch"
build "$work/bin/notrim-$host_arch" ok "$host_arch" 0 -buildvcs=false
printf '#!/bin/sh\nexit 0\n' >"$work/bin/script"
printf 'not an ELF file\n' >"$work/bin/text"

# place <source> <file>: copies an executable to <file>, creating its directory.
place() {
  mkdir -p -- "$(dirname -- "$2")" && cp -- "$1" "$2" && chmod +x -- "$2"
}

# tree <dir>: a complete release directory.
tree() {
  local d=$1 a n
  for a in amd64 arm64; do
    mkdir -p -- "$d/$a"
    for n in $programs; do
      place "$work/bin/ok-$a" "$d/$a/$n"
    done
    for n in $bundled; do
      place "$work/bin/script" "$d/$a/$n"
    done
    for n in $files; do
      mkdir -p -- "$(dirname -- "$d/$a/$n")"
      printf 'stand-in\n' >"$d/$a/$n"
    done
  done
  mkdir -p -- "$d/deploy"
  for n in $samples; do
    : >"$d/deploy/$n"
  done
}

# verify <dir> [<arch>...]: runs the script; sets status, out and err.
verify() {
  local d=$1
  shift
  [ "$#" -gt 0 ] || set -- amd64 arm64
  out=$("$verify" --programs "$programs" --bundled "$bundled" --files "$files" --samples "$samples" \
    "$d" "$@" 2>"$work/err")
  status=$?
  err=$(cat "$work/err")
}

expect() { # expect <case> <status> [<pattern that must appear in the output>...]
  local name=$1 want=$2 p
  shift 2
  if [ "$status" -ne "$want" ]; then
    fail "$name: exit status $status, want $want; output: $out $err"
    return
  fi
  for p in "$@"; do
    printf '%s\n' "$out" | grep -qF -- "$p" || fail "$name: output lacks '$p': $out"
  done
}

new() { # new <name>: a fresh complete tree
  t=$work/$1
  tree "$t"
}

new complete
verify "$t"
expect "complete tree" 0
if [ -n "$out" ] || [ -n "$err" ]; then
  fail "complete tree: output '$out' '$err', want none"
fi

new missing
rm -- "$t/amd64/deepflow"
verify "$t"
expect "missing file" 1 "$t/amd64/deepflow: missing"

new empty
: >"$t/amd64/supervisor"
verify "$t"
expect "empty file" 1 "$t/amd64/supervisor: empty"

new noexec
chmod -x "$t/arm64/credential-helper"
verify "$t"
expect "non-executable file" 1 "$t/arm64/credential-helper: not executable"

new notelf
cp -- "$work/bin/text" "$t/amd64/deepflow"
verify "$t"
expect "non-ELF file" 1 "$t/amd64/deepflow: not a Go program"

new wrongarch
cp -- "$work/bin/ok-arm64" "$t/amd64/bin/deepflow-check-result"
verify "$t"
expect "program of the other architecture" 1 "$t/amd64/bin/deepflow-check-result: build setting GOARCH=amd64 not found"

new notrim
if [ "$host_arch" = amd64 ] || [ "$host_arch" = arm64 ]; then
  cp -- "$work/bin/notrim-$host_arch" "$t/$host_arch/supervisor"
  verify "$t"
  expect "program built without -trimpath" 1 "$t/$host_arch/supervisor: build setting -trimpath=true not found"
else
  echo "Skipped the -trimpath case: host architecture $host_arch"
fi

new cgo
if command -v gcc >/dev/null 2>&1 && { [ "$host_arch" = amd64 ] || [ "$host_arch" = arm64 ]; }; then
  mkdir -p -- "$src/cgo"
  printf 'package main\n\nimport "C"\n\nfunc main() {}\n' >"$src/cgo/main.go"
  if build "$work/bin/cgo-$host_arch" cgo "$host_arch" 1; then
    cp -- "$work/bin/cgo-$host_arch" "$t/$host_arch/deepflow"
    verify "$t"
    expect "program built with CGO_ENABLED=1" 1 "$t/$host_arch/deepflow: build setting CGO_ENABLED=0 not found"
  fi
else
  echo "Skipped the CGO_ENABLED=1 case: gcc is not installed or the host architecture is $host_arch"
fi

new nobinprogram
rm -- "$t/arm64/bin/deepflow-otel-headers"
verify "$t"
expect "missing program under bin/" 1 "$t/arm64/bin/deepflow-otel-headers: missing"

new nobundled
rm -- "$t/arm64/bin/ssh"
verify "$t"
expect "missing bundled entry" 1 "$t/arm64/bin/ssh: missing"

new noexecbundled
chmod -x -- "$t/amd64/libexec/git-core/git-remote-https"
verify "$t"
expect "non-executable bundled entry" 1 "$t/amd64/libexec/git-core/git-remote-https: not executable"

new nofile
rm -- "$t/amd64/etc/ca-certificates.crt"
verify "$t"
expect "missing data file" 1 "$t/amd64/etc/ca-certificates.crt: missing"

new emptyfile
: >"$t/arm64/etc/ca-certificates.crt"
verify "$t"
expect "empty data file" 1 "$t/arm64/etc/ca-certificates.crt: empty"

new dirfile
rm -- "$t/amd64/etc/ca-certificates.crt"
mkdir -- "$t/amd64/etc/ca-certificates.crt"
verify "$t"
expect "data file that is a directory" 1 "$t/amd64/etc/ca-certificates.crt: not a regular file"

if [ "$(id -u)" -eq 0 ]; then
  echo "Skipped the unreadable data file case: running as root, which reads every file"
else
  new unreadable
  chmod a-r -- "$t/arm64/etc/ca-certificates.crt"
  verify "$t"
  expect "unreadable data file" 1 "$t/arm64/etc/ca-certificates.crt: not readable"
fi

new nosample
rm -- "$t/deploy/deepflow.service"
verify "$t"
expect "missing sample" 1 "$t/deploy/deepflow.service: sample is missing"

new noarchdir
mv -- "$t/arm64" "$work/moved-arm64"
verify "$t"
expect "missing program directory" 1 "$t/arm64: program directory is missing"

if [ "$host_arch" = amd64 ] || [ "$host_arch" = arm64 ]; then
  other=amd64
  [ "$host_arch" = amd64 ] && other=arm64
  new stepfails
  cp -- "$work/bin/bad-$host_arch" "$t/$host_arch/bin/deepflow-step"
  verify "$t"
  expect "deepflow-step that exits 1" 1 "$t/$host_arch/bin/deepflow-step: 'list' did not exit 0"
  if [ "$(printf '%s\n' "$out" | wc -l)" -ne 1 ]; then
    fail "deepflow-step that exits 1: more than one problem: $out"
  fi
  verify "$t" "$other"
  expect "deepflow-step of the other architecture is not run" 0
else
  echo "Skipped the deepflow-step run cases: host architecture $host_arch"
fi

new several
rm -- "$t/amd64/deepflow" "$t/arm64/bin/git" "$t/deploy/config.example.yaml"
: >"$t/arm64/supervisor"
verify "$t"
expect "several problems" 1 "$t/amd64/deepflow: missing" "$t/arm64/bin/git: missing" \
  "$t/deploy/config.example.yaml: sample is missing" "$t/arm64/supervisor: empty"

verify "$work/absent"
expect "missing release directory" 1 "does not exist"

"$verify" >/dev/null 2>&1
[ "$?" -eq 2 ] || fail "no arguments: want exit status 2"
"$verify" "$work/complete" >/dev/null 2>&1
[ "$?" -eq 2 ] || fail "no architecture: want exit status 2"
"$verify" --bogus "$work/complete" amd64 >/dev/null 2>&1
[ "$?" -eq 2 ] || fail "unknown option: want exit status 2"
"$verify" --programs >/dev/null 2>&1
[ "$?" -eq 2 ] || fail "option without value: want exit status 2"
"$verify" --files >/dev/null 2>&1
[ "$?" -eq 2 ] || fail "--files without value: want exit status 2"

echo "dist-verify-test.sh: $((SECONDS - start)) s"
if [ "$failures" -ne 0 ]; then
  echo "$failures failure(s)" >&2
  exit 1
fi
echo "dist-verify-test.sh: ok"
