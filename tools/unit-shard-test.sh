#!/usr/bin/env bash
# Tests for tools/unit-shard.sh on the packages of this module and on lists derived from them.
set -uo pipefail

script_dir=$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P) || exit 1
root=$(dirname -- "$script_dir")
shard_sh=$script_dir/unit-shard.sh
module=github.com/wangzw/deepflow

failures=0
fail() {
  printf '%s\n' "$*" >&2
  failures=$((failures + 1))
}

packages=$(env -C "$root" "$script_dir/with-tmpdir.sh" go list ./...) || exit 1

# shard_of <package> <shards> <list> prints the shards whose listing of <list> holds <package>.
shard_of() {
  local s
  for ((s = 1; s <= $2; s++)); do
    printf '%s\n' "$3" | "$shard_sh" list "$s" "$2" | grep -xF -- "$1" >/dev/null && printf '%s ' "$s"
  done
}

# 1. On the module's packages every shard count passes check, and the listings of the shards
# hold every package exactly once.
for shards in 1 2 3 4; do
  printf '%s\n' "$packages" | "$shard_sh" check "$shards" || fail "check failed for $shards shards"
  union=$(for ((s = 1; s <= shards; s++)); do printf '%s\n' "$packages" | "$shard_sh" list "$s" "$shards"; done | sort)
  [ "$union" = "$(printf '%s\n' "$packages" | sort)" ] || fail "the $shards listings are not the packages, each once"
done

# 2. The three slowest packages of the table land on three different shards.
seen=""
for p in internal/archtest internal/host internal/intake; do
  seen+=$(shard_of "$module/$p" 3 "$packages")
done
[ "$(tr ' ' '\n' <<<"$seen" | sort -u | grep -c .)" -eq 3 ] || fail "archtest, host and intake share a shard: $seen"

# 3. A package outside the table keeps its shard whatever the other packages are.
for p in "$module/internal/zz/one" "$module/cmd/zz-two"; do
  alone=$(shard_of "$p" 3 "$p")
  among=$(shard_of "$p" 3 "$packages"$'\n'"$module/internal/zz/one"$'\n'"$module/cmd/zz-two")
  if [ -z "$alone" ] || [ "$alone" != "$among" ]; then
    fail "$p is on shard '$alone' alone and on '$among' among the packages"
  fi
done

# expect <status> <pattern> <input> <argument>... requires the exit status and the pattern on
# standard error.
expect() {
  local want=$1 pattern=$2 input=$3 err status
  shift 3
  err=$(printf '%s' "$input" | "$shard_sh" "$@" 2>&1 >/dev/null)
  status=$?
  [ "$status" -eq "$want" ] || fail "unit-shard.sh $*: exit $status, want $want"
  grep -Eq -- "$pattern" <<<"$err" || fail "unit-shard.sh $*: '$err' does not match '$pattern'"
}

# 4. check names a table entry that is not a package, and an empty shard.
expect 1 'the slow table names internal/intake, which is not a package' "$(grep -vx "$module/internal/intake" <<<"$packages")" check 3
expect 1 'shard 3 of 3 has no package' "$(head -n 2 <<<"$packages")" check 3

# 5. Usage errors and empty input.
expect 2 '^Usage' "$packages" list 0 3
expect 2 '^Usage' "$packages" list 4 3
expect 2 '^Usage' "$packages" list x 3
expect 2 '^Usage' "$packages" check
expect 2 '^Usage' "$packages" split 3
expect 1 'no package on standard input' '' list 1 3

if [ "$failures" -ne 0 ]; then
  echo "unit-shard-test: $failures check(s) failed" >&2
  exit 1
fi
echo "unit-shard-test: all checks passed"
