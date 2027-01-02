#!/usr/bin/env bash
# Assigns the packages of the module to the shards of the unit tests in
# .github/workflows/ci.yml. Standard input holds the packages, one import path per line, as
# go list ./... prints them. Messages go to standard error.
# Exit status: 0 success, 1 check failed, 2 usage error.
#
# Usage: tools/unit-shard.sh list <shard> <shards>
#        tools/unit-shard.sh check <shards>
#   list   prints the packages of shard <shard> (1 to <shards>), sorted
#   check  fails unless the lists of the <shards> shards hold every package exactly once, no
#          shard is empty and every entry of the slow table below names a package
#
# Every package outside the slow table goes to the shard given by a hash of its import path,
# so it stays on that shard when other packages come and go, and counts default_weight
# seconds there. The slow table then places its packages in the order written, slowest
# first, each on the shard with the fewest seconds so far (the lowest shard on a tie).
set -uo pipefail

module=github.com/wangzw/deepflow
default_weight=3
# <seconds> <package under the module>: the longest time go test -race took for the package
# in the unit-tests job, slowest first.
slow_table='248 internal/archtest
131 internal/host
75 internal/intake
60 internal/flow/internal/store
56 internal/train/core
48 internal/flow/internal/line
42 internal/ledger/internal/store
41 internal/agent/internal/store
38 cmd/deepflow-step
38 cmd/deepflow-check-result
37 internal/train/internal/executor
37 internal/train/steps
34 internal/train/internal/store
34 internal/exec/internal/store
34 internal/agent/results
33 internal/flow/internal/executor
32 internal/exec/credentialuses
29 internal/train/internal/line
28 internal/train/assembly
24 internal/flow/internal/records
21 internal/ledger/internal/pipeline
6 internal/flow/core/modelcheck'

usage() {
  echo "Usage: unit-shard.sh list <shard> <shards> | unit-shard.sh check <shards>" >&2
  exit 2
}

# assign <shards> prints "<shard> <package>" for every package of $packages.
assign() {
  printf '%s\n' "$packages" | awk -v shards="$1" -v module="$module" -v dflt="$default_weight" -v table="$slow_table" '
  BEGIN {
    for (i = 32; i < 127; i++) ord[sprintf("%c", i)] = i
    rows = split(table, row, "\n")
    for (i = 1; i <= rows; i++) {
      split(row[i], field, " ")
      slow[i] = module "/" field[2]
      weight[slow[i]] = field[1]
    }
  }
  $0 in weight { present[$0] = 1; next }
  {
    h = 0
    for (i = 1; i <= length($0); i++) h = (h * 31 + ord[substr($0, i, 1)]) % 1000003
    shard = h % shards + 1
    load[shard] += dflt
    print shard, $0
  }
  END {
    for (i = 1; i <= rows; i++) {
      if (!(slow[i] in present)) continue
      best = 1
      for (shard = 2; shard <= shards; shard++) if (load[shard] < load[best]) best = shard
      load[best] += weight[slow[i]]
      print best, slow[i]
    }
  }'
}

# list <shard> <shards> prints the packages of one shard.
list() {
  assign "$2" | awk -v shard="$1" '$1 == shard { print $2 }' | sort
}

count='^[1-9][0-9]*$'
case ${1-} in
  list) if ! { [ "$#" -eq 3 ] && [[ $2 =~ $count && $3 =~ $count ]] && [ "$2" -le "$3" ]; }; then usage; fi ;;
  check) if ! { [ "$#" -eq 2 ] && [[ $2 =~ $count ]]; }; then usage; fi ;;
  *) usage ;;
esac

packages=$(awk 'NF > 0 { print $1 }')
if [ -z "$packages" ]; then
  echo "unit-shard: no package on standard input" >&2
  exit 1
fi

if [ "$1" = list ]; then
  list "$2" "$3"
  exit 0
fi

failed=0
parts=""
for ((shard = 1; shard <= $2; shard++)); do
  part=$(list "$shard" "$2")
  if [ -z "$part" ]; then
    echo "unit-shard: shard $shard of $2 has no package" >&2
    failed=1
  fi
  parts+="$part"$'\n'
done
problems=$(awk -v module="$module" -v table="$slow_table" '
  FNR == NR { if (NF > 0) want[$0] = 1; next }
  NF > 0 { got[$0]++ }
  END {
    for (p in want) if (!(p in got)) print "unit-shard: " p " is in no shard"
    for (p in got) {
      if (!(p in want)) print "unit-shard: " p " is in a shard but is not a package"
      else if (got[p] > 1) print "unit-shard: " p " is in " got[p] " shards"
    }
    rows = split(table, row, "\n")
    for (i = 1; i <= rows; i++) {
      split(row[i], field, " ")
      if (!((module "/" field[2]) in want)) print "unit-shard: the slow table names " field[2] ", which is not a package"
    }
  }' <(printf '%s\n' "$packages") <(printf '%s' "$parts") | sort)
if [ -n "$problems" ]; then
  printf '%s\n' "$problems" >&2
  failed=1
fi
exit "$failed"
