#!/usr/bin/env bash
# Checks a release directory: one program directory <dir>/<arch>/ per architecture and the
# samples under <dir>/deploy/. Every problem is printed on its own line to standard output.
# Exit status: 0 nothing found, 1 at least one problem, 2 usage error.
#
# Usage: tools/dist-verify.sh [--programs '<name>...'] [--bundled '<name>...']
#                             [--samples '<name>...'] <dir> <arch>...
#   --programs  Go programs that must be static builds (pure Go, trimpath) of <arch>
#   --bundled   entries that must exist and be executable (their static check is not done here)
#   --samples   files that must exist under <dir>/deploy/
# When <arch> is the architecture of the host, <dir>/<arch>/deepflow-step list must exit 0.
# The go command is taken from $GO (default go).
set -uo pipefail

usage() {
  echo "Usage: dist-verify.sh [--programs '<name>...'] [--bundled '<name>...'] [--samples '<name>...'] <dir> <arch>..." >&2
  exit 2
}

programs=""
bundled=""
samples=""
while [ "$#" -gt 0 ]; do
  case $1 in
    --programs | --bundled | --samples)
      [ "$#" -ge 2 ] || usage
      case $1 in
        --programs) programs=$2 ;;
        --bundled) bundled=$2 ;;
        --samples) samples=$2 ;;
      esac
      shift 2
      ;;
    --)
      shift
      break
      ;;
    -*) usage ;;
    *) break ;;
  esac
done
[ "$#" -ge 2 ] || usage

dir=$1
shift
archs=("$@")
[ -d "$dir" ] || {
  echo "release directory $dir does not exist"
  exit 1
}

go_cmd=${GO:-go}
problems=0
problem() {
  printf '%s\n' "$*"
  problems=$((problems + 1))
}

host_arch=$("$go_cmd" env GOARCH 2>/dev/null) || {
  echo "cannot run '$go_cmd env GOARCH'" >&2
  exit 2
}

# check_go_program verifies one program file; it returns 1 when the file is unusable.
check_go_program() {
  local file=$1 arch=$2 info setting
  if [ ! -e "$file" ]; then
    problem "$file: missing"
    return 1
  fi
  if [ ! -f "$file" ]; then
    problem "$file: not a regular file"
    return 1
  fi
  if [ ! -s "$file" ]; then
    problem "$file: empty"
    return 1
  fi
  if [ ! -x "$file" ]; then
    problem "$file: not executable"
    return 1
  fi
  if ! info=$("$go_cmd" version -m "$file" 2>&1); then
    problem "$file: not a Go program ($(printf '%s' "$info" | head -n 1))"
    return 1
  fi
  for setting in GOOS=linux "GOARCH=$arch" CGO_ENABLED=0 -trimpath=true; do
    if ! printf '%s\n' "$info" | grep -qE "^[[:space:]]+build[[:space:]]+$setting\$"; then
      problem "$file: build setting $setting not found"
    fi
  done
  return 0
}

for arch in "${archs[@]}"; do
  arch_dir=$dir/$arch
  if [ ! -d "$arch_dir" ]; then
    problem "$arch_dir: program directory is missing"
    continue
  fi
  for name in $programs; do
    check_go_program "$arch_dir/$name" "$arch" || continue
  done
  for name in $bundled; do
    if [ ! -e "$arch_dir/$name" ]; then
      problem "$arch_dir/$name: missing"
    elif [ ! -x "$arch_dir/$name" ]; then
      problem "$arch_dir/$name: not executable"
    fi
  done
  if [ "$arch" = "$host_arch" ] && [ -f "$arch_dir/deepflow-step" ] && [ -x "$arch_dir/deepflow-step" ]; then
    if ! "$arch_dir/deepflow-step" list >/dev/null 2>&1; then
      problem "$arch_dir/deepflow-step: 'list' did not exit 0"
    fi
  fi
done

for name in $samples; do
  [ -e "$dir/deploy/$name" ] || problem "$dir/deploy/$name: sample is missing"
done

[ "$problems" -eq 0 ] || exit 1
