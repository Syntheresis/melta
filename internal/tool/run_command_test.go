package tool

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/Syntheresis/melta/internal/cmdoutput"
	"github.com/Syntheresis/melta/internal/testassert"
)

// testCapture builds the caller-supplied capture over one spill directory.
func testCapture(spillDir string, maxBytes, maxLineChars int) *cmdoutput.Capture {
	return cmdoutput.NewCapture(cmdoutput.Options{Directory: spillDir, MaxBytes: maxBytes, MaxLineChars: maxLineChars})
}

// TestCommandResultTextRepairsInvalidUTF8 proves the result text is valid
// UTF-8 with each invalid byte replaced by one U+FFFD, as settlement repairs
// it.
func TestCommandResultTextRepairsInvalidUTF8(t *testing.T) {
	dir := t.TempDir()
	capture := testCapture(filepath.Join(dir, ".melta"), 0, 0)
	defer capture.Close()
	command, err := StartCommand(context.Background(), `head -c 16 /dev/zero | tr '\0' '\377'`, dir, os.Environ(), capture)
	testassert.NoError(t, err)
	text := command.Wait(context.Background(), 2).Text()
	testassert.Require(t, utf8.ValidString(text), "result text is not valid UTF-8")
	testassert.Require(t, text == strings.Repeat("\uFFFD", 16), "result text = %q, want one U+FFFD per invalid byte", text)
}

// TestWaitKillsTermIgnoringGroupAfterLeaderReaped proves the group gets
// SIGKILL even when the shell leader is reaped on SIGTERM before the grace
// ends: a TERM-ignoring member not holding the capture pipes must not survive
// the cancellation.
func TestWaitKillsTermIgnoringGroupAfterLeaderReaped(t *testing.T) {
	dir := t.TempDir()
	capture := testCapture(filepath.Join(dir, ".melta"), 0, 0)
	defer capture.Close()
	ready := filepath.Join(dir, "ready")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	command, err := StartCommand(ctx, fmt.Sprintf(`(exec sh -c 'trap "" TERM; echo $$ > "$1"; exec sleep 30' sh %s) >/dev/null 2>&1 & wait`, strconv.Quote(ready)), dir, os.Environ(), capture)
	testassert.NoError(t, err)
	deadline := time.Now().Add(5 * time.Second)
	var pid int
	for {
		data, err := os.ReadFile(ready)
		if err == nil {
			if parsed, parseErr := strconv.Atoi(strings.TrimSpace(string(data))); parseErr == nil && parsed > 0 {
				pid = parsed
				break
			}
		}
		testassert.Require(t, time.Now().Before(deadline), "the ready file never carried a PID")
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	result := command.Wait(ctx, 0)
	testassert.Require(t, result.Ending == Cancelled, "ending = %v, want Cancelled", result.Ending)

	deadline = time.Now().Add(5 * time.Second)
	for {
		state, gone, err := procMemberState(pid)
		testassert.Require(t, err == nil, "read /proc/%d/stat: %v", pid, err)
		if gone || state == 'Z' {
			break
		}
		testassert.Require(t, time.Now().Before(deadline), "member state = %c, want gone or Z", state)
		time.Sleep(10 * time.Millisecond)
	}
}

// procMemberState reads one process's /proc state; gone reports an absent
// stat file.
func procMemberState(pid int) (state byte, gone bool, err error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if errors.Is(err, os.ErrNotExist) {
		return 0, true, nil
	}
	if err != nil {
		return 0, false, err
	}
	close := strings.LastIndexByte(string(data), ')')
	if close < 0 {
		return 0, false, fmt.Errorf("malformed stat for pid %d", pid)
	}
	rest := strings.TrimSpace(string(data)[close+1:])
	if rest == "" {
		return 0, false, fmt.Errorf("malformed stat for pid %d", pid)
	}
	return rest[0], false, nil
}

// TestStartCommandTimeoutSendsTERMBeforeKILL pins the timeout termination
// order: SIGTERM reaches the process group first, so a TERM trap's output
// lands in the timed-out text.
func TestStartCommandTimeoutSendsTERMBeforeKILL(t *testing.T) {
	dir := t.TempDir()
	capture := testCapture(filepath.Join(dir, ".melta"), 0, 0)
	defer capture.Close()

	command, err := StartCommand(context.Background(), "trap 'echo got-term; exit 0' TERM; sleep 10", dir, os.Environ(), capture)
	testassert.NoError(t, err)
	result := command.Wait(context.Background(), 1)
	testassert.Require(t, result.Ending == TimedOut, "ending = %v, want TimedOut", result.Ending)
	testassert.Require(t, strings.HasPrefix(result.Text(), "The command timed out after 1 seconds, before it finished. Its output up to that point:\n") && strings.Contains(result.Text(), "got-term"), "result = %q, want the SIGTERM trap output in the timeout text", result.Text())
}

// TestStartCommandTermIgnoringTimeoutEscalatesToKill covers the TERM-ignoring
// command whose timeout ends it as TimedOut within the escalation bound.
func TestStartCommandTermIgnoringTimeoutEscalatesToKill(t *testing.T) {
	dir := t.TempDir()
	capture := testCapture(filepath.Join(dir, ".melta"), 0, 0)
	defer capture.Close()

	started := time.Now()
	command, err := StartCommand(context.Background(), "trap '' TERM; sleep 10", dir, os.Environ(), capture)
	testassert.NoError(t, err)
	result := command.Wait(context.Background(), 1)
	testassert.Require(t, result.Ending == TimedOut, "ending = %v, want TimedOut", result.Ending)
	testassert.Require(t, result.Text() == "The command timed out after 1 seconds, before it finished. It produced no output.", "result = %q, want the exact timeout text with no output", result.Text())
	testassert.Require(t, time.Since(started) <= 3*time.Second, "elapsed %s, want the timeout escalation to converge promptly", time.Since(started))
}

// TestStartCommandCancelledBeforeStartSpawnsNothing pins the pre-start
// cancellation: no spawn, and the cancelled text with no output.
func TestStartCommandCancelledBeforeStartSpawnsNothing(t *testing.T) {
	dir := t.TempDir()
	probe := filepath.Join(dir, "cancelled-launched")
	capture := testCapture(filepath.Join(dir, ".melta"), 0, 0)
	defer capture.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	command, err := StartCommand(ctx, "touch "+probe, dir, os.Environ(), capture)
	testassert.Require(t, err != nil && command == nil, "StartCommand = (%v, %v), want the context error without a command", command, err)
	{
		_, statErr := os.Stat(probe)
		testassert.Require(t, os.IsNotExist(statErr), "the command launched despite the cancelled context")
	}
	result := CancelledResult()
	testassert.Require(t, result.Ending == Cancelled && result.Text() == "The command was cancelled before it finished. It produced no output.", "CancelledResult = %+v, want the exact cancelled text", result)
}

// TestStartCommandFailureText pins the start-failure text: the error text with
// its trailing period replaced by the one wrapped period.
func TestStartCommandFailureText(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing")
	capture := testCapture(filepath.Join(dir, ".melta"), 0, 0)
	defer capture.Close()

	_, err := StartCommand(context.Background(), "touch probe", missing, os.Environ(), capture)
	testassert.Require(t, err != nil, "StartCommand in a missing directory succeeded")
	text := StartFailureText(err)
	testassert.Require(t, strings.HasPrefix(text, "The command could not be started: ") && strings.HasSuffix(text, ".") && !strings.HasSuffix(text, ".."), "StartFailureText = %q, want the start-failure text with one trailing period", text)
}

// TestStartCommandCancellationWhileRunningIsDeterministic cancels the parent
// while the command runs: the ending is cancellation, never the exit status
// the group then produced.
func TestStartCommandCancellationWhileRunningIsDeterministic(t *testing.T) {
	dir := t.TempDir()
	capture := testCapture(filepath.Join(dir, ".melta"), 0, 0)
	defer capture.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	command, err := StartCommand(ctx, "sleep 5", dir, os.Environ(), capture)
	testassert.NoError(t, err)
	cancel()
	result := command.Wait(ctx, 0)
	testassert.Require(t, result.Ending == Cancelled && result.Text() == "The command was cancelled before it finished. It produced no output.", "result = %+v, want the exact cancelled text", result)
}

// TestStartCommandCompletedBeatsLateEvents proves a command that already
// returned keeps its real result under a late cancellation.
func TestStartCommandCompletedBeatsLateEvents(t *testing.T) {
	dir := t.TempDir()
	capture := testCapture(filepath.Join(dir, ".melta"), 0, 0)
	defer capture.Close()

	command, err := StartCommand(context.Background(), "printf ok", dir, os.Environ(), capture)
	testassert.NoError(t, err)
	<-command.done
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	result := command.Wait(ctx, 1)
	testassert.Require(t, result.Ending == RanToEnd && result.Text() == "ok", "result = (%v, %q), want the already-finished real result", result.Ending, result.Text())
}

// TestStartCommandParentDeadlineIsCancellation pins that a parent-context
// deadline — as opposed to the run's own configured timeout — classifies as
// cancellation.
func TestStartCommandParentDeadlineIsCancellation(t *testing.T) {
	dir := t.TempDir()
	capture := testCapture(filepath.Join(dir, ".melta"), 0, 0)
	defer capture.Close()

	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(1*time.Second))
	defer cancel()
	command, err := StartCommand(ctx, "sleep 5", dir, os.Environ(), capture)
	testassert.NoError(t, err)
	result := command.Wait(ctx, 0)
	testassert.Require(t, result.Ending == Cancelled && result.Text() == "The command was cancelled before it finished. It produced no output.", "result = %+v, want the cancellation classification for a parent deadline", result)
}

// TestStartCommandExitTexts pins the completed text: empty for an exit 0 with
// no output, the exit-code line alone for a nonzero exit with no output, and
// the output plus the exit-code line otherwise.
func TestStartCommandExitTexts(t *testing.T) {
	dir := t.TempDir()
	run := func(t *testing.T, command string) CommandResult {
		t.Helper()
		capture := testCapture(filepath.Join(dir, ".melta"), 0, 0)
		defer capture.Close()
		started, err := StartCommand(context.Background(), command, dir, os.Environ(), capture)
		testassert.NoError(t, err)
		return started.Wait(context.Background(), 0)
	}
	{
		result := run(t, "true")
		testassert.Require(t, result.Ending == RanToEnd && result.Text() == "" && result.Err == nil, "result = %+v, want an empty completed text", result)
	}
	{
		result := run(t, "exit 3")
		testassert.Require(t, result.Ending == RanToEnd && result.Text() == "Exit code: 3" && result.Err == nil, "result = %+v, want the exit-code line alone", result)
	}
	{
		result := run(t, "printf fail && exit 7")
		testassert.Require(t, result.Ending == RanToEnd && result.Text() == "fail\nExit code: 7", "result = %+v, want the output and the exit-code line", result)
	}
	{
		result := run(t, "echo hello; exit 3")
		testassert.Require(t, result.Ending == RanToEnd && result.Text() == "hello\nExit code: 3", "result = %+v, want the existing newline before the exit-code line", result)
	}
}

// TestStartCommandKilledByOutsideSignal pins the leader's signal death as
// Killed with its signal name.
func TestStartCommandKilledByOutsideSignal(t *testing.T) {
	dir := t.TempDir()
	capture := testCapture(filepath.Join(dir, ".melta"), 0, 0)
	defer capture.Close()

	command, err := StartCommand(context.Background(), "exec sleep 30", dir, os.Environ(), capture)
	testassert.NoError(t, err)
	testassert.NoError(t, syscall.Kill(command.PID(), syscall.SIGKILL))
	result := command.Wait(context.Background(), 0)
	testassert.Require(t, result.Ending == Killed && result.Text() == "The command was killed by signal SIGKILL before it finished. It produced no output.", "result = %+v, want the killed text with SIGKILL", result)
}

// TestStartCommandNonZeroExitLargeOutputIsBounded pins the nonzero exit over
// large output: the captured body is bounded and the full output spills beside
// the given spill directory, with the spill marker in the result text.
func TestStartCommandNonZeroExitLargeOutputIsBounded(t *testing.T) {
	home := t.TempDir()
	capture := testCapture(filepath.Join(home, ".melta"), 12, 5)
	defer capture.Close()

	command, err := StartCommand(context.Background(), "printf 'abcdefg\\n1234567\\n' && exit 7", "", os.Environ(), capture)
	testassert.NoError(t, err)
	result := command.Wait(context.Background(), 2)
	testassert.Require(t, result.Ending == RanToEnd && result.Text() != "abcdefg\n1234567\n" && strings.HasSuffix(result.Text(), "Exit code: 7"), "result = %+v, want bounded output ending with the exit code", result)
	testassert.Require(t, strings.Contains(result.Text(), "Full output (16 bytes) saved to: "+home+"/.melta/cmd_output_"), "result = %q, want the spill marker", result.Text())
}

// TestStartCommandTimeoutLargeOutputIsBounded pins the timeout settlement over
// large output: the timeout text, the suffix, and the spill marker.
func TestStartCommandTimeoutLargeOutputIsBounded(t *testing.T) {
	home := t.TempDir()
	capture := testCapture(filepath.Join(home, ".melta"), 12, 5)
	defer capture.Close()

	command, err := StartCommand(context.Background(), "printf 'abcdefg\\n1234567\\n'; sleep 5", "", os.Environ(), capture)
	testassert.NoError(t, err)
	result := command.Wait(context.Background(), 1)
	testassert.Require(t, result.Ending == TimedOut && strings.HasPrefix(result.Text(), "The command timed out after 1 seconds, before it finished. Its output up to that point:\n") && result.Text() != "abcdefg\n1234567\n", "result = %+v, want the timeout text with bounded output", result)
	testassert.Require(t, strings.Contains(result.Text(), "Full output (16 bytes) saved to: "+home+"/.melta/cmd_output_"), "result = %q, want the spill marker", result.Text())
}

// TestStartCommandTimeoutKillsNearConfiguredDeadline pins that a configured
// timeout kills the run close to its deadline.
func TestStartCommandTimeoutKillsNearConfiguredDeadline(t *testing.T) {
	dir := t.TempDir()
	capture := testCapture(filepath.Join(dir, ".melta"), 0, 0)
	defer capture.Close()
	started := time.Now()

	command, err := StartCommand(context.Background(), "sleep 2", dir, os.Environ(), capture)
	testassert.NoError(t, err)
	result := command.Wait(context.Background(), 1)
	testassert.Require(t, result.Ending == TimedOut && strings.Contains(result.Text(), "timed out"), "result = %+v, want the timeout text", result)
	testassert.Require(t, time.Since(started) <= 1500*time.Millisecond, "timeout elapsed %s, want the command killed close to the configured deadline", time.Since(started))
}

// TestStartCommandCancellationOutput pins the cancellation text with buffered
// output.
func TestStartCommandCancellationOutput(t *testing.T) {
	home := t.TempDir()
	ready := home + "/ready"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	capture := testCapture(filepath.Join(home, ".melta"), 12, 5)
	defer capture.Close()
	command := "printf 'abcdefg\\n1234567\\n'; touch " + ready + "; sleep 5"
	started, err := StartCommand(ctx, command, "", os.Environ(), capture)
	testassert.NoError(t, err)
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	{
		_, err := os.Stat(ready)
		testassert.NoError(t, err)
	}
	cancel()
	result := started.Wait(ctx, 5)
	testassert.Require(t, result.Ending == Cancelled && strings.HasPrefix(result.Text(), "The command was cancelled before it finished. Its output up to that point:\n") && strings.Contains(result.Text(), "Full output (16 bytes) saved to: "+home+"/.melta/cmd_output_"), "result = %+v, want the cancellation text with bounded output and the spill marker", result)
	testassert.Require(t, result.Text() != "abcdefg\n1234567\n", "result = %q, want bounded output", result.Text())
}

// TestSignalName pins the named signal and the decimal fallback.
func TestSignalName(t *testing.T) {
	testassert.Equal(t, SignalName(syscall.SIGTERM), "SIGTERM")
	testassert.Equal(t, SignalName(syscall.Signal(999)), "999")
}

func TestRunCommandArgs(t *testing.T) {
	cases := []struct {
		raw        string
		timeout    int
		background bool
	}{
		{`{"command":"ls"}`, 120, false}, {`{"command":"ls","timeout":5}`, 5, false},
		{`{"command":"ls","timeout":0}`, 120, false}, {`{"command":"ls","timeout":-3}`, 120, false},
		{`{"command":"ls","timeout":1.0}`, 1, false}, {`{"command":"ls","timeout":9223372036}`, 9223372036, false},
		{`{"command":"ls","background":false}`, 120, false}, {`{"command":"ls","background":false,"timeout":5}`, 5, false},
		{`{"command":"ls","background":true}`, 0, true}, {`{"command":"ls","background":true,"timeout":0}`, 0, true},
		{`{"command":"ls","background":true,"timeout":-3}`, 0, true}, {`{"command":"ls","background":true,"timeout":5}`, 5, true},
		{`{"command":"ls","background":true,"timeout":7}`, 7, true},
	}
	decode := func(raw string) map[string]any {
		var args map[string]any
		d := json.NewDecoder(strings.NewReader(raw))
		d.UseNumber()
		testassert.NoError(t, d.Decode(&args))
		return args
	}
	for _, tc := range cases {
		command, timeout, background, err := RunCommandArgs(decode(tc.raw), 120)
		testassert.NoError(t, err)
		testassert.Require(t, command == "ls" && timeout == tc.timeout && background == tc.background, "%s: %q %d %t", tc.raw, command, timeout, background)
	}
	for _, raw := range []string{`{"command":""}`, `{"command":"ls","timeout":9223372036854775808}`, `{"command":"ls","timeout":9223372037}`} {
		_, _, _, err := RunCommandArgs(decode(raw), 120)
		testassert.Require(t, err != nil, "accepted %s", raw)
	}
}
