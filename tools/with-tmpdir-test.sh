#!/usr/bin/env bash
# Tests for tools/with-tmpdir.sh: the temporary directory it creates for a command, its
# removal on every exit, the signals it forwards, and that it works in a checkout whose path
# contains a space.
# The temporary directory of the test is created under .workflow/tmp/ of the checkout that
# contains this script, ignoring TMPDIR, and removed on every exit.
set -uo pipefail

script_dir=$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P) || exit 1
root=$(dirname -- "$script_dir")
tmp_base=$root/.workflow/tmp

mkdir -p -- "$tmp_base" || exit 1
work=$(mktemp -d "$tmp_base/deepflow-with-tmpdir-test.XXXXXX") || exit 1
echo "Temporary directory: $work"

failures=0
fail() {
  printf '%s\n' "$*" >&2
  failures=$((failures + 1))
}

# The wrapper started by step 6 while it runs, and the process groups started by the test
# that must not outlive it.
wrapper_pid=""
live_groups=""

cleanup() {
  local status=$? group
  trap '' INT TERM HUP
  stop_wrapper
  for group in $live_groups; do
    kill -KILL -- "-$group" 2>/dev/null
  done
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

# A small checkout holding a copy of the script, so that its temporary directories are
# under $co_tmp and not in the real .workflow/tmp/.
co=$work/checkout
co_tmp=$co/.workflow/tmp
wrapper=$co/tools/with-tmpdir.sh
outside=$work/outside
mkdir -p -- "$co/tools" "$outside" "$work/bin"
cp -- "$script_dir/with-tmpdir.sh" "$wrapper" 2>/dev/null || fail "tools/with-tmpdir.sh is missing"

# run <name> <command>... runs the wrapper with the remaining arguments and an unrelated
# TMPDIR, leaving the exit status in $status and the output in $work/<name>.{out,err}.
run() {
  local name=$1
  shift
  status=0
  TMPDIR=$outside "$wrapper" "$@" >"$work/$name.out" 2>"$work/$name.err" </dev/null || status=$?
}

# entries <dir> prints the names in the directory, each followed by a space.
entries() {
  local entry out=""
  shopt -s nullglob dotglob
  for entry in "$1"/*; do
    out+="${entry##*/} "
  done
  shopt -u nullglob dotglob
  printf '%s' "$out"
}

# remaining lists what is left in $co_tmp.
remaining() {
  entries "$co_tmp"
}

# alive <pid> succeeds while the process exists and is not a zombie.
alive() {
  local state
  state=$(ps -o stat= -p "$1" 2>/dev/null) || return 1
  [ -n "$state" ] && [[ $state != Z* ]]
}

# wait_for <seconds> <command>... succeeds as soon as the command does, and fails when it
# has not within the time.
wait_for() {
  local i limit=$(($1 * 20))
  shift
  for ((i = 0; i < limit; i++)); do
    "$@" && return 0
    sleep 0.05
  done
  return 1
}

# exited <pid> succeeds when the process is gone.
exited() {
  ! alive "$1"
}

# nonempty <file>... succeeds when every file has content.
nonempty() {
  local file
  for file in "$@"; do
    [ -s "$file" ] || return 1
  done
}

# stop_wrapper ends the running wrapper and the command's process group. Find the wrapper's
# children before killing it: once it is killed they are no longer its children.
stop_wrapper() {
  local child group
  [ -n "$wrapper_pid" ] || return 0
  kill -TERM "$wrapper_pid" 2>/dev/null
  if ! wait_for 15 exited "$wrapper_pid"; then
    for child in $(pgrep -P "$wrapper_pid" 2>/dev/null); do
      kill -KILL -- "-$child" 2>/dev/null
    done
    for group in $live_groups "$wrapper_pid"; do
      kill -KILL -- "-$group" 2>/dev/null
    done
  fi
  wait "$wrapper_pid" 2>/dev/null
  wrapper_pid=""
}

# 1. Direct use: TMPDIR and GOTMPDIR are the same new directory directly under .workflow/tmp/.
cat >"$work/bin/print-dirs" <<'STANDIN'
#!/bin/sh
printf '%s\n%s\n' "$TMPDIR" "$GOTMPDIR"
STANDIN
chmod +x -- "$work/bin/print-dirs"
run direct "$work/bin/print-dirs"
{ read -r seen_tmp; read -r seen_gotmp; } <"$work/direct.out"
if [ -z "${seen_tmp:-}" ] || [ "${seen_tmp:-}" != "${seen_gotmp:-}" ]; then
  fail "direct: TMPDIR '${seen_tmp:-}' and GOTMPDIR '${seen_gotmp:-}' are not the same directory"
fi
if [ "$(dirname -- "${seen_tmp:-/}")" != "$co_tmp" ]; then
  fail "direct: the command saw TMPDIR '${seen_tmp:-}', not a directory directly under $co_tmp"
fi

# 2. A command that succeeds: exit status 0, directory removed.
run ok true
if [ "$status" -ne 0 ] || [ -n "$(remaining)" ]; then
  fail "success: exit status $status, left in .workflow/tmp: $(remaining)"
fi

# 3. A command that fails: its exit status, directory removed.
run failing sh -c 'exit 7'
if [ "$status" -ne 7 ] || [ -n "$(remaining)" ]; then
  fail "failure: exit status $status (want 7), left in .workflow/tmp: $(remaining)"
fi

# 4. Files, subdirectories and directories without write permission left behind.
cat >"$work/bin/leave-files" <<'STANDIN'
#!/bin/sh
mkdir -p "$TMPDIR/a/b" "$TMPDIR/ro/sub" "$TMPDIR/ro/sub2"
: >"$TMPDIR/a/b/f"
: >"$TMPDIR/ro/sub/f"
chmod 555 "$TMPDIR/ro/sub"
chmod 000 "$TMPDIR/ro/sub2"
chmod 555 "$TMPDIR/ro"
STANDIN
chmod +x -- "$work/bin/leave-files"
run leftovers "$work/bin/leave-files"
if [ "$status" -ne 0 ] || [ -n "$(remaining)" ]; then
  fail "leftovers: exit status $status, left in .workflow/tmp: $(remaining)"
fi

# 5. A process the command leaves running is ended when the command ends normally.
cat >"$work/bin/leave-process" <<'STANDIN'
#!/bin/sh
sleep 600 &
echo "$!" >"$PIDS"
STANDIN
chmod +x -- "$work/bin/leave-process"
status=0
PIDS=$work/left.pid TMPDIR=$outside "$wrapper" "$work/bin/leave-process" \
  >"$work/left.out" 2>"$work/left.err" </dev/null || status=$?
if nonempty "$work/left.pid"; then
  read -r left_pid <"$work/left.pid"
  if alive "$left_pid"; then
    fail "left process: still running after the command ended normally"
    kill -KILL "$left_pid" 2>/dev/null
  fi
else
  fail "left process: the command did not start a process"
fi
if [ "$status" -ne 0 ] || [ -n "$(remaining)" ]; then
  fail "left process: exit status $status, left in .workflow/tmp: $(remaining)"
fi

# 6. A signal sent to the wrapper reaches the command and its descendants as that same
# signal; the command and its descendants end, the directory is removed and the exit status
# is not zero. QUIT is forwarded and the run goes on until the following TERM.
cat >"$work/bin/spawn-and-wait" <<'STANDIN'
#!/usr/bin/env bash
trap : QUIT
(
  sleeper=""
  for sig in INT HUP TERM; do
    trap 'echo '"$sig"' >>"$REC"; kill "$sleeper"; exit 0' "$sig"
  done
  trap 'echo QUIT >>"$REC"' QUIT
  sleep 600 &
  sleeper=$!
  echo "$BASHPID $sleeper" >"$DESC"
  while kill -0 "$sleeper" 2>/dev/null; do wait "$sleeper"; done
) &
descendant=$!
echo "$$" >"$CMD"
while kill -0 "$descendant" 2>/dev/null; do wait "$descendant"; done
STANDIN
chmod +x -- "$work/bin/spawn-and-wait"
for sig in TERM INT HUP QUIT; do
  rm -f -- "$work/rec" "$work/cmd.pid" "$work/desc.pid"
  set -m
  TMPDIR=$outside REC="$work/rec" CMD="$work/cmd.pid" DESC="$work/desc.pid" \
    "$wrapper" "$work/bin/spawn-and-wait" >"$work/$sig.out" 2>"$work/$sig.err" </dev/null &
  wrapper_pid=$!
  set +m
  live_groups=$wrapper_pid
  started=0
  if wait_for 10 nonempty "$work/cmd.pid"; then
    read -r command_pid <"$work/cmd.pid"
    live_groups="$wrapper_pid $command_pid"
    wait_for 5 nonempty "$work/desc.pid" && started=1
  fi
  if [ "$started" -eq 0 ]; then
    fail "$sig: the command did not start"
    stop_wrapper
    live_groups=""
    break
  fi
  read -r descendant_pid sleeper_pid <"$work/desc.pid"
  expected=$sig
  if [ "$sig" = QUIT ]; then
    kill -QUIT "$wrapper_pid"
    wait_for 5 nonempty "$work/rec"
    if ! alive "$wrapper_pid" || [ -z "$(remaining)" ]; then
      fail "QUIT: the wrapper ended or removed its directory"
    fi
    expected="QUIT TERM"
    kill -TERM "$wrapper_pid"
  else
    kill -"$sig" "$wrapper_pid"
  fi
  timed_out=0
  if ! wait_for 15 exited "$wrapper_pid"; then
    fail "$sig: the wrapper did not exit within 15 seconds"
    kill -KILL -- "-$wrapper_pid" "-$command_pid" 2>/dev/null
    timed_out=1
  fi
  status=0
  wait "$wrapper_pid" || status=$?
  wrapper_pid=""
  if [ "$status" -eq 0 ]; then
    fail "$sig: the exit status is 0"
  fi
  received=$(tr '\n' ' ' 2>/dev/null <"$work/rec")
  if [ "${received% }" != "$expected" ]; then
    fail "$sig: the descendant received '${received% }', not '$expected'"
  fi
  for pid in "$command_pid" "$descendant_pid" "$sleeper_pid"; do
    if alive "$pid"; then
      fail "$sig: process $pid is still running"
      kill -KILL "$pid" 2>/dev/null
    fi
  done
  if [ -n "$(remaining)" ]; then
    fail "$sig: left in .workflow/tmp: $(remaining)"
  fi
  live_groups=""
  [ "$timed_out" -eq 0 ] || break
done

# 7. Only the directory of the run itself is removed.
mkdir -p -- "$co_tmp/other-run"
: >"$co_tmp/other-run/file"
run others true
if [ ! -f "$co_tmp/other-run/file" ]; then
  fail "others: the directory of another run was removed"
fi
rm -rf -- "$co_tmp/other-run"

# 8. A directory outside .workflow/tmp/, or .workflow/tmp/ itself, is not removed.
cat >"$work/bin/mktemp" <<'FAKE'
#!/usr/bin/env bash
mkdir -p -- "$GUARD_TARGET"
printf '%s\n' "$GUARD_TARGET"
FAKE
chmod +x -- "$work/bin/mktemp"
for target in "$work/victim" "$co_tmp"; do
  mkdir -p -- "$target"
  : >"$target/sentinel"
  status=0
  PATH="$work/bin:$PATH" GUARD_TARGET=$target TMPDIR=$outside "$wrapper" true \
    >"$work/guard.out" 2>"$work/guard.err" </dev/null || status=$?
  if [ ! -e "$target/sentinel" ] || [ "$status" -eq 0 ] || ! grep -q 'Not removing' "$work/guard.err"; then
    fail "guard: for $target, sentinel kept: $([ -e "$target/sentinel" ] && echo yes || echo no), exit status $status, stderr: $(head -c 300 "$work/guard.err")"
  fi
  rm -f -- "$target/sentinel"
done

# 9. A directory that cannot be created: non-zero exit, a message, the command not run.
cat >"$work/bin/mktemp" <<'FAKE'
#!/usr/bin/env bash
echo "mktemp: stand-in failure" >&2
exit 1
FAKE
mark=$work/command-ran
cat >"$work/bin/mark" <<'STANDIN'
#!/bin/sh
: >"$MARK"
STANDIN
chmod +x -- "$work/bin/mark"
status=0
PATH="$work/bin:$PATH" MARK=$mark TMPDIR=$outside "$wrapper" mark \
  >"$work/nodir.out" 2>"$work/nodir.err" </dev/null || status=$?
if [ "$status" -eq 0 ] || [ -e "$mark" ] || ! grep -qi 'temporary directory' "$work/nodir.err"; then
  fail "nodir: exit status $status, command ran: $([ -e "$mark" ] && echo yes || echo no), stderr: $(head -c 300 "$work/nodir.err")"
fi
rm -f -- "$work/bin/mktemp"

# 10. The -c form runs like sh -c: compound command, pipeline, continued line, arguments.
shell_line=$(
  cat <<'LINE'
{ echo "$TMPDIR"; echo "$GOTMPDIR"; } | cat
echo "$0 $1" \
  && exit 5
LINE
)
run shellc -c "$shell_line" name arg
{ read -r c_tmp; read -r c_gotmp; read -r c_args; } <"$work/shellc.out"
if [ "$status" -ne 5 ] || [ "${c_args:-}" != "name arg" ] || [ -z "${c_tmp:-}" ] || [ "${c_tmp:-}" != "${c_gotmp:-}" ] ||
  [ "$(dirname -- "${c_tmp:-/}")" != "$co_tmp" ] || [ -n "$(remaining)" ]; then
  fail "-c: exit status $status (want 5), output: $(head -c 300 "$work/shellc.out"), left in .workflow/tmp: $(remaining)"
fi

# 11. A standard error whose reader is gone does not leave the directory behind.
real_mktemp=$(command -v mktemp)
cat >"$work/bin/mktemp" <<'FAKE'
#!/usr/bin/env bash
dir=$("$REAL_MKTEMP" "$@") || exit 1
sleep 0.3
printf '%s\n' "$dir"
FAKE
chmod +x -- "$work/bin/mktemp"
PATH="$work/bin:$PATH" REAL_MKTEMP=$real_mktemp TMPDIR=$outside "$wrapper" true 2>&1 >/dev/null </dev/null | true
if [ -n "$(remaining)" ]; then
  fail "closed pipe: left in .workflow/tmp: $(remaining)"
fi
rm -f -- "$work/bin/mktemp"

# 12. A checkout whose path contains a space.
spaced=$work/"path with space"
mkdir -p -- "$spaced/tools"
cp -- "$script_dir/with-tmpdir.sh" "$spaced/tools/with-tmpdir.sh" 2>/dev/null
status=0
TMPDIR=$outside "$spaced/tools/with-tmpdir.sh" "$work/bin/print-dirs" \
  >"$work/spaced.out" 2>"$work/spaced.err" </dev/null || status=$?
{ read -r spaced_tmp; read -r spaced_gotmp; } <"$work/spaced.out"
if [ "$status" -ne 0 ] || [ "$(dirname -- "${spaced_tmp:-/}")" != "$spaced/.workflow/tmp" ] ||
  [ "${spaced_tmp:-}" != "${spaced_gotmp:-}" ] || [ -n "$(entries "$spaced/.workflow/tmp")" ]; then
  fail "space: exit status $status, the command saw TMPDIR '${spaced_tmp:-}', not a directory under $spaced/.workflow/tmp, left: $(entries "$spaced/.workflow/tmp"): $(head -c 300 "$work/spaced.err")"
fi

if [ -n "$(entries "$outside")" ]; then
  fail "something was written to the outside TMPDIR: $(entries "$outside")"
fi

if [ "$failures" -ne 0 ]; then
  echo "$failures check(s) failed." >&2
  exit 1
fi
echo "All checks passed."
