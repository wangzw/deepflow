#!/usr/bin/env bash
# Tests for the Makefile: the argument checks and behaviour of the test and ci-scheduled
# targets in a throwaway checkout, and that every rule of the real Makefile that runs go or
# golangci-lint runs through tools/with-tmpdir.sh.
# The temporary directory of the test is created under .workflow/tmp/ of the checkout that
# contains this script, ignoring TMPDIR, and removed on every exit.
set -uo pipefail

script_dir=$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P) || exit 1
root=$(dirname -- "$script_dir")
tmp_base=$root/.workflow/tmp

mkdir -p -- "$tmp_base" || exit 1
work=$(mktemp -d "$tmp_base/deepflow-makefile-test.XXXXXX") || exit 1
echo "Temporary directory: $work"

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

# A throwaway checkout: copies of the Makefile and the wrapper, and a Go module without
# dependencies holding one package with untagged tests, one of them with subtests, and one
# with an integration test.
co=$work/checkout
co_tmp=$co/.workflow/tmp
outside=$work/outside
mkdir -p -- "$co/tools" "$co/plain" "$co/tagged" "$outside" "$work/bin"
cp -- "$root/Makefile" "$co/Makefile" 2>/dev/null || fail "Makefile is missing"
cp -- "$script_dir/with-tmpdir.sh" "$co/tools/with-tmpdir.sh" 2>/dev/null || fail "tools/with-tmpdir.sh is missing"
cat >"$co/go.mod" <<'EOF'
module example.test/mk

go 1.24
EOF
cat >"$co/plain/plain.go" <<'EOF'
package plain
EOF
cat >"$co/plain/plain_test.go" <<'EOF'
package plain

import "testing"

func TestPlain(t *testing.T) {}

func TestX(t *testing.T) {
	t.Run("sub", func(t *testing.T) {})
	t.Run("other", func(t *testing.T) {})
}
EOF
cat >"$co/tagged/tagged.go" <<'EOF'
package tagged
EOF
cat >"$co/tagged/tagged_test.go" <<'EOF'
//go:build integration

package tagged

import "testing"

func TestTagged(t *testing.T) {}
EOF

# mk <name> <make argument>... runs make in the throwaway checkout with an unrelated TMPDIR,
# leaving the exit status in $status and the output in $work/<name>.out.
mk() {
  local name=$1
  shift
  TMPDIR=$outside make -C "$co" "$@" >"$work/$name.out" 2>&1 </dev/null
  status=$?
}

# expect_fail <name> <pattern> <make argument>... requires a non-zero exit and the pattern
# in the output.
expect_fail() {
  local name=$1 pattern=$2
  shift 2
  mk "$name" "$@"
  if [ "$status" -eq 0 ]; then
    fail "$name: make $* succeeded, expected a failure"
  elif ! grep -Eq -- "$pattern" "$work/$name.out"; then
    fail "$name: the output does not match '$pattern': $(tail -n 5 "$work/$name.out" | tr '\n' ' ')"
  fi
}

# expect_ok <name> <pattern> <make argument>... requires exit 0 and the pattern in the output.
expect_ok() {
  local name=$1 pattern=$2
  shift 2
  mk "$name" "$@"
  if [ "$status" -ne 0 ]; then
    fail "$name: make $* failed with $status: $(tail -n 5 "$work/$name.out" | tr '\n' ' ')"
  elif ! grep -Eq -- "$pattern" "$work/$name.out"; then
    fail "$name: the output does not match '$pattern': $(tail -n 5 "$work/$name.out" | tr '\n' ' ')"
  fi
}

# 1. test refuses a missing or bad variable before running anything.
expect_fail test-empty-run 'test: RUN is required' test PKG=./plain RUN=
expect_fail test-no-run 'test: RUN is required' test PKG=./plain
expect_fail test-empty-pkg 'test: PKG is required' test PKG= 'RUN=^TestPlain$'
expect_fail test-dots 'test: PKG must name packages without \.\.\.' test 'PKG=./...' 'RUN=^TestPlain$'
expect_fail test-dots-among 'test: PKG must name packages without \.\.\.' test 'PKG=./plain ./tagged/...' 'RUN=^TestPlain$'
for name in test-empty-run test-no-run test-empty-pkg test-dots test-dots-among; do
  if grep -Eq '=== RUN|--- PASS|^ok ' "$work/$name.out"; then
    fail "$name: a test ran although the variables were refused"
  fi
done

# 2. A RUN that matches no test fails, with the output shown.
expect_fail test-no-match 'no tests to run' test PKG=./plain 'RUN=^TestNothing$'

# 3. A matching RUN passes and the test appears in the output.
expect_ok test-match '--- PASS: TestPlain' test PKG=./plain 'RUN=^TestPlain$'

# A subtest pattern reaches go test as written: make does not expand the $ before the slash.
expect_ok test-subtest '--- PASS: TestX/sub' test PKG=./plain 'RUN=^TestX$/^sub$'
if grep -q 'TestX/other' "$work/test-subtest.out"; then
  fail "test-subtest: a subtest outside the pattern ran"
fi

# 4. TAGS adds the tagged tests.
expect_fail test-tag-off 'no tests to run|no test files|build constraints' test PKG=./tagged 'RUN=^TestTagged$'
expect_ok test-tag-on '--- PASS: TestTagged' test PKG=./tagged 'RUN=^TestTagged$' TAGS=integration
expect_fail test-tag-one-empty 'no tests to run' test 'PKG=./plain ./tagged' 'RUN=^TestPlain$' TAGS=integration
expect_ok test-two-packages '--- PASS: TestTagged' test 'PKG=./plain ./tagged' 'RUN=^(TestPlain|TestTagged)$' TAGS=integration

# 5. ci-scheduled refuses an unknown or missing tag, and several tags.
expect_fail scheduled-unknown 'ci-scheduled: TAG must be one of' ci-scheduled TAG=nightly
expect_fail scheduled-missing 'ci-scheduled: TAG must be one of' ci-scheduled
expect_fail scheduled-several 'ci-scheduled: TAG must be one of' ci-scheduled 'TAG=integration browser'
expect_fail scheduled-pattern 'ci-scheduled: TAG must be one of' ci-scheduled 'TAG=%'

# 6. With no package under the tag it prints a notice and succeeds; with one it runs it.
expect_ok scheduled-none 'no package has tests under the tag browser' ci-scheduled TAG=browser
expect_ok scheduled-run '^ok[[:space:]]+example.test/mk/tagged' ci-scheduled TAG=integration
if grep -q 'example.test/mk/plain' "$work/scheduled-run.out"; then
  fail "scheduled-run: a package without tests under the tag ran"
fi

# 6b. TAG=browser has two parts: real runs the tests named TestBrowserReal... of
# ./internal/dashboard, views the browser tests of every other package.
mkdir -p -- "$co/internal/dashboard" "$co/viewpkg"
cat >"$co/internal/dashboard/dashboard.go" <<'EOF'
package dashboard
EOF
cat >"$co/internal/dashboard/dashboard_test.go" <<'EOF'
//go:build browser

package dashboard

import "testing"

func TestBrowserRealA(t *testing.T) {}

func TestBrowserOther(t *testing.T) {}
EOF
cat >"$co/viewpkg/viewpkg.go" <<'EOF'
package viewpkg
EOF
cat >"$co/viewpkg/viewpkg_test.go" <<'EOF'
//go:build browser

package viewpkg

import "testing"

func TestBrowserViews(t *testing.T) {}
EOF
expect_ok scheduled-real '--- PASS: TestBrowserRealA' ci-scheduled TAG=browser PART=real GO_TEST_FLAGS=-v
for name in TestBrowserOther TestBrowserViews; do
  if grep -q -- "$name" "$work/scheduled-real.out"; then
    fail "scheduled-real: $name ran"
  fi
done
expect_ok scheduled-views '--- PASS: TestBrowserViews' ci-scheduled TAG=browser PART=views GO_TEST_FLAGS=-v
for name in TestBrowserRealA TestBrowserOther example.test/mk/internal/dashboard; do
  if grep -q -- "$name" "$work/scheduled-views.out"; then
    fail "scheduled-views: $name ran"
  fi
done
expect_ok scheduled-browser-whole '--- PASS: TestBrowserOther' ci-scheduled TAG=browser GO_TEST_FLAGS=-v
expect_fail scheduled-views-tag 'ci-scheduled: PART views needs TAG=browser' ci-scheduled TAG=integration PART=views
expect_fail scheduled-real-tag 'ci-scheduled: PART real needs TAG=browser' ci-scheduled TAG=deepcheck PART=real
for part in train1 train2 rest; do
  expect_fail "scheduled-browser-$part" "ci-scheduled: PART $part is not for TAG=browser" ci-scheduled TAG=browser PART=$part
done
expect_fail scheduled-part-unknown 'ci-scheduled: PART must be train1, train2, rest, views or real' ci-scheduled TAG=browser PART=all

# 7. Every Go target runs its commands with TMPDIR and GOTMPDIR set to a directory under
# .workflow/tmp/ of the checkout, whatever TMPDIR is outside; the directories are gone after
# the target. The Go tools are stand-ins that record what they see.
for tool in go golangci-lint; do
  cat >"$work/bin/$tool" <<'FAKE'
#!/usr/bin/env bash
printf '%s\t%s\n' "$TMPDIR" "${GOTMPDIR-}" >>"$FAKE_LOG"
FAKE
  chmod +x -- "$work/bin/$tool"
done

# scan_makefile <makefile> prints the targets with a recipe that runs go or golangci-lint.
# It reads the command name written in the recipe, after the @, - and + prefixes, and in a
# recipe after a ; on the rule line; lines continued with a backslash are joined, comments,
# blank lines and conditional directives between a rule and its recipe are skipped, and
# grouped (&:) and dot targets and a space before the colon are accepted. It does not see a
# command given through a variable or another program ($(GO) test, a script, $(MAKE) in
# another makefile), with a quoted or backslashed name, in a define or $(eval ...), in a
# rule whose target is a variable, after a changed .RECIPEPREFIX, or in an included
# makefile; nor a rule line indented with spaces, a target name with characters outside
# [A-Za-z0-9_.%/-], a tab-led comment line ending in a backslash (make passes it and the
# next line to the shell together, so the next line runs), or a line ending in an even
# number of backslashes (not a continuation, but joined here).
scan_makefile() {
  awk '
  function runs_go(s) {
    return s ~ /(^|[[:space:];&|(`])(go|golangci-lint)[[:space:]]/
  }
  function recipe_runs_go(s,   bare) {
    bare = s
    sub(/^[[:space:]@+-]+/, "", bare)
    return runs_go(s) || runs_go(bare)
  }
  {
    line = $0
    while (line ~ /\\$/ && (getline next_line) > 0) line = line " " next_line
  }
  line ~ /^[[:blank:]]*#/ || line ~ /^[[:space:]]*$/ { next }
  line ~ /^ *(ifeq|ifneq|ifdef|ifndef|else|endif)([[:blank:]]|$)/ { next }
  line ~ /^[A-Za-z0-9_.%\/-][A-Za-z0-9_.%\/-]*([[:blank:]]+[A-Za-z0-9_.%\/-]+)*[[:blank:]]*&?:([^=]|$)/ {
    colon = index(line, ":")
    head = substr(line, 1, colon - 1)
    rest = substr(line, colon + 1)
    gsub(/&/, "", head)
    count = split(head, names, " ")
    for (i = 1; i <= count; i++) current[i] = names[i]
    current_count = count
    semicolon = index(rest, ";")
    if (semicolon > 0 && recipe_runs_go(substr(rest, semicolon + 1)))
      for (i = 1; i <= current_count; i++) print current[i]
    next
  }
  line ~ /^\t/ {
    if (recipe_runs_go(line)) for (i = 1; i <= current_count; i++) print current[i]
    next
  }
  { current_count = 0 }
' "$1" | sort -u
}

go_rules=()
while IFS= read -r target; do
  go_rules+=("$target")
done < <(scan_makefile "$root/Makefile")
if [ "${#go_rules[@]}" -eq 0 ]; then
  fail "makefile: no rule of the Makefile runs go or golangci-lint"
fi

# Arguments a target needs before it reaches its Go command.
target_args() {
  case $1 in
    test) printf '%s\n' 'PKG=./plain' 'RUN=^TestPlain$' ;;
    ci-scheduled) printf '%s\n' 'TAG=integration' ;;
  esac
}

for target in "${go_rules[@]}"; do
  log=$work/wiring-$target.log
  : >"$log"
  args=()
  while IFS= read -r arg; do
    args+=("$arg")
  done < <(target_args "$target")
  PATH="$work/bin:$PATH" FAKE_LOG=$log TMPDIR=$outside \
    make -C "$co" "$target" "${args[@]}" >"$work/wiring-$target.out" 2>&1 </dev/null
  if [ ! -s "$log" ]; then
    fail "makefile: $target: no stand-in tool ran: $(tail -n 3 "$work/wiring-$target.out" | tr '\n' ' ')"
    continue
  fi
  while IFS=$'\t' read -r seen_tmp seen_gotmp; do
    if [ "$seen_tmp" != "$seen_gotmp" ] || [ "$(dirname -- "$seen_tmp")" != "$co_tmp" ]; then
      fail "makefile: $target: a command saw TMPDIR '$seen_tmp' and GOTMPDIR '$seen_gotmp', not the same directory directly under $co_tmp"
    elif [ -e "$seen_tmp" ]; then
      fail "makefile: $target: $seen_tmp was not removed"
    fi
  done <"$log"
done

# 8. The scan itself: what it finds on a sample makefile.
cat >"$work/sample.mk" <<'SAMPLE'
sample-at:
	@go vet ./...
sample-dash:
	-golangci-lint run
sample-plus:
	+golangci-lint run
sample-prereq: a \
  b
	go vet ./...
sample-recipe:
	@echo hi \
  && go vet ./...
sample-comment:
# note

	go vet ./...
sample-indented:
  # note
	go vet ./...
sample-cond:
ifeq ($(X),1)
	go vet ./...
endif
sample-space : a
	go vet ./...
sample-ga sample-gb &: a
	go vet ./...
sample-semi: ; @go vet ./...
.build/sample:
	go build ./...
sample-make:
	$(MAKE) build -j4
sample-echo:
	echo foo-go bar
sample-var:
	$(GO) vet ./...
SAMPLE
want_sample="sample-at sample-comment sample-cond sample-dash sample-ga sample-gb sample-indented sample-plus sample-prereq sample-recipe sample-semi sample-space .build/sample"
got_sample=$(scan_makefile "$work/sample.mk" | tr '\n' ' ')
missing_sample=""
extra_sample=""
for target in $want_sample; do
  case " $got_sample" in *" $target "*) ;; *) missing_sample+="$target " ;; esac
done
for target in $got_sample; do
  case " $want_sample " in *" $target "*) ;; *) extra_sample+="$target " ;; esac
done
if [ -n "$missing_sample" ] || [ -n "$extra_sample" ]; then
  fail "makefile scan: on the sample makefile it missed: ${missing_sample% }; it also found: ${extra_sample% }"
fi

if [ "$failures" -ne 0 ]; then
  echo "makefile-test: $failures check(s) failed" >&2
  exit 1
fi
echo "makefile-test: all checks passed"
