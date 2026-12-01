package jobs

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/Syntheresis/melta/internal/cmdoutput"
	"github.com/Syntheresis/melta/internal/testassert"
)

// unknownIDText is the retained unknown-ID error for one job identity.
func unknownIDText(id string) string {
	return fmt.Sprintf("process: no process with ID %q", id)
}

var jobIDShape = regexp.MustCompile(`^[0-9a-f]{8}$`)

// exitRecord is one job's callback: the sh leader's process ID and the
// command's terminal text.
type exitRecord struct {
	pid  int
	text string
}

// openJobs opens one real jobs service over a fresh data root and registers
// its Close — which joins the wait work — with the test.
func openJobs(t *testing.T) *Manager {
	t.Helper()
	manager := New()
	t.Cleanup(func() { _ = manager.Close() })
	return manager
}

// testCapture builds the caller's bounded capture over the session output
// directory.
func testCapture(dataDir, sessionID string, maxBytes int) *cmdoutput.Capture {
	return cmdoutput.NewCapture(cmdoutput.Options{
		Directory:    filepath.Join(dataDir, "code", sessionID, "output"),
		SpillPrefix:  "cmd_output_",
		MaxBytes:     maxBytes,
		MaxLineChars: 5000,
	})
}

// reserveStart reserves one identity and starts it, returning the job ID and
// the leader's PID.
func reserveStart(t *testing.T, j *Manager, req StartRequest) (string, int) {
	t.Helper()
	id, err := j.Reserve()
	testassert.NoError(t, err)
	req.JobID = id
	pid, err := j.Start(context.Background(), req)
	testassert.Require(t, err == nil, "Start(%q): %v", req.Command, err)
	testassert.Require(t, pid > 0, "Start(%q) pid = %d, want the leader's positive PID", req.Command, pid)
	return id, pid
}

// waitExit waits for one exit callback's result.
func waitExit(t *testing.T, ch <-chan exitRecord) exitRecord {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(15 * time.Second):
		t.Fatal("the exit callback did not run")
		return exitRecord{}
	}
}

// waitRemoved polls until the identified record leaves the map, which the
// wait goroutine does after the callback and cleanup.
func waitRemoved(t *testing.T, j *Manager, id string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		j.mu.Lock()
		_, ok := j.jobs[id]
		j.mu.Unlock()
		if !ok {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("record %q was not removed after the callback", id)
}

// recordPresent reports whether the map still carries one record.
func recordPresent(j *Manager, id string) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	_, ok := j.jobs[id]
	return ok
}

// TestManagerSatisfiesTheOwnerSeams proves the one construction supplies both
// consumers: the tools' jobs contract and the Harness job-stop seam.
func TestManagerSatisfiesTheOwnerSeams(t *testing.T) {
	var jobsValue any = New()
	_, isJobs := jobsValue.(Jobs)
	_, isStopper := jobsValue.(interface{ StopJob(string, string) })
	testassert.Require(t, isJobs && isStopper, "Manager implements Jobs=%v job stopper=%v, want both", isJobs, isStopper)
}

// TestStartAndStopTexts drives the capability against real short-lived
// processes: the start returns the leader's PID, a completed job delivers its
// text, a stopped job delivers the cancelled text, and a second Start over a
// live record fails the retained unknown-ID error without removing it.
func TestStartAndStopTexts(t *testing.T) {
	dataDir := t.TempDir()
	j := openJobs(t)
	const sid = "session-start-stop"

	exit := make(chan exitRecord, 1)
	shortID, shortPID := reserveStart(t, j, StartRequest{
		SessionID: sid, Command: "printf hello", Env: os.Environ(),
		Capture: testCapture(dataDir, sid, 15360),
		OnExit:  func(pid int, text string) { exit <- exitRecord{pid: pid, text: text} },
	})
	testassert.Require(t, jobIDShape.MatchString(shortID), "Reserve minted %q, want an 8-hex job ID", shortID)
	result := waitExit(t, exit)
	testassert.Require(t, result.pid == shortPID && result.text == "hello", "completed callback = %+v, want PID %d and the command text", result, shortPID)
	waitRemoved(t, j, shortID)

	// A second Start over a running record fails the retained unknown-ID
	// check and leaves the record in place.
	runningExit := make(chan exitRecord, 1)
	runningID, runningPID := reserveStart(t, j, StartRequest{
		SessionID: sid, Command: "sleep 30", Env: os.Environ(),
		Capture: testCapture(dataDir, sid, 15360),
		OnExit:  func(pid int, text string) { runningExit <- exitRecord{pid: pid, text: text} },
	})
	{
		_, err := j.Start(context.Background(), StartRequest{JobID: runningID, SessionID: sid, Command: "printf hijack", Env: os.Environ(), Capture: testCapture(dataDir, sid, 15360)})
		testassert.Require(t, err != nil && err.Error() == unknownIDText(runningID), "Start over a running record = %v, want %q", err, unknownIDText(runningID))
	}
	{
		ok := recordPresent(j, runningID)
		testassert.Require(t, ok, "the rejected Start removed the running record")
	}

	j.StopJob(sid, runningID)
	result = waitExit(t, runningExit)
	testassert.Require(t, result.pid == runningPID && result.text == "The command was cancelled before it finished. It produced no output.", "stopped callback = %+v, want PID %d and the cancelled text", result, runningPID)
	waitRemoved(t, j, runningID)
}

// TestStartRejectedAtSessionLimit proves the cap error text at the cap, that
// the failed Start consumes its reservation, that exited records leave the
// count, and that the limit is per session.
func TestStartRejectedAtSessionLimit(t *testing.T) {
	dataDir := t.TempDir()
	j := openJobs(t)
	cfg := []byte(`{"max_background_processes":1}`)
	const (
		first  = "session-limit-first"
		second = "session-limit-second"
	)
	firstExit := make(chan exitRecord, 1)
	firstID, _ := reserveStart(t, j, StartRequest{
		SessionID: first, Command: "sleep 30", Env: os.Environ(), Config: cfg,
		Capture: testCapture(dataDir, first, 15360),
		OnExit:  func(pid int, text string) { firstExit <- exitRecord{pid: pid, text: text} },
	})

	blockedCapture := testCapture(dataDir, first, 15360)
	blockedID, err := j.Reserve()
	testassert.NoError(t, err)
	_, err = j.Start(context.Background(), StartRequest{
		JobID: blockedID, SessionID: first, Command: "sleep 30", Env: os.Environ(), Config: cfg,
		Capture: blockedCapture,
	})
	blockedCapture.Close()
	wantErr := "process: background process limit reached (1/1). Kill existing processes or wait for them to exit"
	testassert.Require(t, err != nil && err.Error() == wantErr, "Start at the cap = %v, want %q", err, wantErr)
	// The limit failure consumed the reservation: the same identity fails the
	// retained unknown-ID error.
	_, err = j.Start(context.Background(), StartRequest{
		JobID: blockedID, SessionID: first, Command: "sleep 30", Env: os.Environ(), Config: cfg,
	})
	testassert.Require(t, err != nil && err.Error() == unknownIDText(blockedID), "Start after the consumed reservation = %v, want %q", err, unknownIDText(blockedID))

	// Another session is unaffected by the first session's cap.
	otherExit := make(chan exitRecord, 1)
	otherID, _ := reserveStart(t, j, StartRequest{
		SessionID: second, Command: "sleep 30", Env: os.Environ(), Config: cfg,
		Capture: testCapture(dataDir, second, 15360),
		OnExit:  func(pid int, text string) { otherExit <- exitRecord{pid: pid, text: text} },
	})

	// Once the first session's job exits it no longer counts against the cap.
	j.StopJob(first, firstID)
	waitExit(t, firstExit)
	retryExit := make(chan exitRecord, 1)
	retryID, _ := reserveStart(t, j, StartRequest{
		SessionID: first, Command: "sleep 30", Env: os.Environ(), Config: cfg,
		Capture: testCapture(dataDir, first, 15360),
		OnExit:  func(pid int, text string) { retryExit <- exitRecord{pid: pid, text: text} },
	})

	j.StopJob(first, retryID)
	j.StopJob(second, otherID)
	waitExit(t, retryExit)
	waitExit(t, otherExit)
	waitRemoved(t, j, retryID)
	waitRemoved(t, j, otherID)
}

// TestValidateSettingsRangesAndShapes covers the decoder contract directly:
// absent/blank/null/{} and null members decode on the defaults, unknown keys
// are ignored even with wrong types, every bound is exact, range failures name
// the jobs field and range, and malformed JSON, non-object input, and wrong
// consumed-field types wrap the retained invalid-settings text.
func TestValidateSettingsRangesAndShapes(t *testing.T) {
	validate := func(raw string) error {
		return ValidateSettings([]byte(raw))
	}
	for _, raw := range []string{
		"", " ", "{}", "null",
		`{"max_background_processes":null}`,
		`{"max_background_processes":10}`,
		// Exact lower and upper bounds.
		`{"max_background_processes":1}`, `{"max_background_processes":50}`,
		// Unknown keys are ignored regardless of type.
		`{"unknown_member":{"deep":[1,2]}}`,
		`{"unknown_member":"many","max_background_processes":5}`,
	} {
		{
			err := validate(raw)
			testassert.Check(t, err == nil, "ValidateSettings(%s) = %v, want accepted", raw, err)
		}
	}
	for _, row := range []struct{ raw, want string }{
		{`{"max_background_processes":0}`, "jobs: max_background_processes must be between 1 and 50"},
		{`{"max_background_processes":51}`, "jobs: max_background_processes must be between 1 and 50"},
	} {
		{
			err := validate(row.raw)
			testassert.Check(t, err != nil && err.Error() == row.want, "ValidateSettings(%s) = %v, want %q", row.raw, err, row.want)
		}
	}
	for _, raw := range []string{
		`{"max_background_processes":"many"}`,
		`{"max_background_processes":1.5}`,
		`{not json`,
		`[]`, `"jobs"`, `5`,
	} {
		err := validate(raw)
		testassert.Check(t, err != nil && strings.HasPrefix(err.Error(), "jobs: invalid settings: "), "ValidateSettings(%s) = %v, want the jobs: invalid settings wrap", raw, err)
	}
}

// TestStartInvalidConfigConsumesReservation proves Start applies req.Config
// per call: an invalid per-call section fails with the decoder's text and
// consumes the reservation, while the same identity then fails unknown-ID.
func TestStartInvalidConfigConsumesReservation(t *testing.T) {
	dataDir := t.TempDir()
	j := openJobs(t)
	for _, row := range []struct{ config, want string }{
		{`{"max_background_processes":0}`, "jobs: max_background_processes must be between 1 and 50"},
		{`{not json`, "jobs: invalid settings: "},
	} {
		id, err := j.Reserve()
		testassert.NoError(t, err)
		capture := testCapture(dataDir, "session-bad-config", 15360)
		_, err = j.Start(context.Background(), StartRequest{
			JobID: id, SessionID: "session-bad-config", Command: "printf x", Env: os.Environ(),
			Config: []byte(row.config), Capture: capture,
		})
		capture.Close()
		testassert.Require(t, err != nil && strings.HasPrefix(err.Error(), row.want), "Start with Config %s = %v, want prefix %q", row.config, err, row.want)
		_, err = j.Start(context.Background(), StartRequest{
			JobID: id, SessionID: "session-bad-config", Command: "printf x", Env: os.Environ(),
			Config: []byte(row.config),
		})
		testassert.Require(t, err != nil && err.Error() == unknownIDText(id), "Start after the consumed reservation = %v, want %q", err, unknownIDText(id))
	}
}

// TestReserveAbortThenStartFailsUnknownID proves the reservation rule: Abort
// removes a reservation idempotently, the pending Start then fails the
// retained unknown-ID error, and Abort over a running record is a no-op.
func TestReserveAbortThenStartFailsUnknownID(t *testing.T) {
	dataDir := t.TempDir()
	j := openJobs(t)
	const sid = "session-abort"
	id, err := j.Reserve()
	testassert.NoError(t, err)
	testassert.Require(t, jobIDShape.MatchString(id), "Reserve minted %q, want an 8-hex job ID", id)
	j.Abort(id)
	j.Abort(id)         // idempotent
	j.Abort("00000000") // absent stays a no-op
	_, err = j.Start(context.Background(), StartRequest{JobID: id, SessionID: sid, Command: "printf x", Env: os.Environ()})
	testassert.Require(t, err != nil && err.Error() == unknownIDText(id), "Start after Abort = %v, want %q", err, unknownIDText(id))

	// Abort over a running record resolves nothing: the job keeps running.
	exit := make(chan exitRecord, 1)
	runningID, _ := reserveStart(t, j, StartRequest{
		SessionID: sid, Command: "sleep 30", Env: os.Environ(),
		Capture: testCapture(dataDir, sid, 15360),
		OnExit:  func(pid int, text string) { exit <- exitRecord{pid: pid, text: text} },
	})
	j.Abort(runningID)
	{
		ok := recordPresent(j, runningID)
		testassert.Require(t, ok, "Abort over a running record removed it")
	}
	j.StopJob(sid, runningID)
	waitExit(t, exit)
	waitRemoved(t, j, runningID)
}

// TestStopJobAcrossStates covers the total StopJob: a reserved identity is
// removed so the later Start fails unknown-ID, a running job is cancelled to
// the cancelled text, and exited, absent, or foreign identities return without
// effect.
func TestStopJobAcrossStates(t *testing.T) {
	dataDir := t.TempDir()
	j := openJobs(t)
	const (
		sid     = "session-stop"
		foreign = "session-stop-foreign"
	)

	// Reserved: removed; the pending Start fails the same unknown-ID error.
	reservedID, err := j.Reserve()
	testassert.NoError(t, err)
	j.StopJob(sid, reservedID)
	{
		ok := recordPresent(j, reservedID)
		testassert.Require(t, !ok, "StopJob left the reservation in place")
	}
	_, err = j.Start(context.Background(), StartRequest{JobID: reservedID, SessionID: sid, Command: "printf x", Env: os.Environ()})
	testassert.Require(t, err != nil && err.Error() == unknownIDText(reservedID), "Start after StopJob removed the reservation = %v, want %q", err, unknownIDText(reservedID))

	// Running: cancels to the cancelled text.
	runningExit := make(chan exitRecord, 1)
	runningID, _ := reserveStart(t, j, StartRequest{
		SessionID: sid, Command: "sleep 30", Env: os.Environ(),
		Capture: testCapture(dataDir, sid, 15360),
		OnExit:  func(pid int, text string) { runningExit <- exitRecord{pid: pid, text: text} },
	})
	j.StopJob(sid, runningID)
	{
		got := waitExit(t, runningExit)
		testassert.Require(t, got.text == "The command was cancelled before it finished. It produced no output.", "StopJob exit text = %q, want the cancelled text", got.text)
	}
	waitRemoved(t, j, runningID)

	// Reaped: the record is already removed, so StopJob returns; the gated
	// callback's own completion is untouched.
	entered := make(chan struct{})
	release := make(chan struct{})
	exitedExit := make(chan exitRecord, 1)
	exitedID, _ := reserveStart(t, j, StartRequest{
		SessionID: sid, Command: "printf natural", Env: os.Environ(),
		Capture: testCapture(dataDir, sid, 15360),
		OnExit: func(pid int, text string) {
			close(entered)
			exitedExit <- exitRecord{pid: pid, text: text}
			<-release
		},
	})
	select {
	case <-entered:
	case <-time.After(15 * time.Second):
		t.Fatal("the gated exit callback did not run")
	}
	j.StopJob(sid, exitedID)
	close(release)
	{
		got := waitExit(t, exitedExit)
		testassert.Require(t, got.text == "natural", "StopJob over an exited record changed the text to %q, want natural", got.text)
	}
	waitRemoved(t, j, exitedID)

	// Absent: returns.
	j.StopJob(sid, "00000000")

	// Foreign: returns and leaves the running job alone.
	ownerExit := make(chan exitRecord, 1)
	ownerID, _ := reserveStart(t, j, StartRequest{
		SessionID: sid, Command: "sleep 30", Env: os.Environ(),
		Capture: testCapture(dataDir, sid, 15360),
		OnExit:  func(pid int, text string) { ownerExit <- exitRecord{pid: pid, text: text} },
	})
	j.StopJob(foreign, ownerID)
	{
		ok := recordPresent(j, ownerID)
		testassert.Require(t, ok, "a foreign StopJob removed the running record")
	}
	j.StopJob(sid, ownerID)
	waitExit(t, ownerExit)
	waitRemoved(t, j, ownerID)
}

// TestTimeoutEscalatesToKill proves the timeout's escalation: a job that
// ignores SIGTERM still ends at its timeout through the SIGKILL leg,
// delivering the timeout text well before the command's own lifetime.
func TestTimeoutEscalatesToKill(t *testing.T) {
	dataDir := t.TempDir()
	j := openJobs(t)
	const sid = "session-timeout"
	exit := make(chan exitRecord, 1)
	id, pid := reserveStart(t, j, StartRequest{
		SessionID: sid, Command: `trap '' TERM; while true; do sleep 0.05; done`,
		Env: os.Environ(), TimeoutSec: 1,
		Capture: testCapture(dataDir, sid, 15360),
		OnExit:  func(pid int, text string) { exit <- exitRecord{pid: pid, text: text} },
	})
	started := time.Now()
	result := waitExit(t, exit)
	testassert.Require(t, time.Since(started) <= 10*time.Second, "the timed job ended after %v, want the timeout escalation to converge promptly", time.Since(started))
	testassert.Require(t, result.pid == pid && result.text == "The command timed out after 1 seconds, before it finished. It produced no output.", "timeout callback = %+v, want PID %d and the timeout text", result, pid)
	waitRemoved(t, j, id)
}

// TestCaptureBoundsSpillUnderSessionOutputDir proves the job uses the caller's
// capture: output beyond its bound formats with the truncation marker under the
// session output directory, and the job closes the capture after its callback.
func TestCaptureBoundsSpillUnderSessionOutputDir(t *testing.T) {
	dataDir := t.TempDir()
	j := openJobs(t)
	const sid = "session-capture"
	entered := make(chan struct{})
	release := make(chan struct{})
	exit := make(chan exitRecord, 1)
	id, _ := reserveStart(t, j, StartRequest{
		SessionID: sid,
		Command:   `i=0; while [ "$i" -lt 400 ]; do printf 'XXXXXXXXXXXXXXXXXXXX'; i=$((i+1)); done`,
		Env:       os.Environ(),
		Capture:   testCapture(dataDir, sid, 1024),
		OnExit: func(pid int, text string) {
			close(entered)
			exit <- exitRecord{pid: pid, text: text}
			<-release
		},
	})
	select {
	case <-entered:
	case <-time.After(15 * time.Second):
		t.Fatal("the gated exit callback did not run")
	}
	wantDir := fmt.Sprintf("saved to: %s", filepath.Join(dataDir, "code", sid, "output"))
	outputDir := filepath.Join(dataDir, "code", sid, "output")
	close(release)
	result := waitExit(t, exit)
	testassert.Require(t, strings.Contains(result.text, "[Output truncated. Full output (") && strings.Contains(result.text, wantDir), "callback text = %q, want the truncation marker and a spill under %s", result.text, wantDir)
	waitRemoved(t, j, id)
	deadline := time.Now().Add(15 * time.Second)
	sawVisible := false
	for time.Now().Before(deadline) {
		entries, err := os.ReadDir(outputDir)
		if err == nil {
			private := false
			for _, e := range entries {
				if strings.HasSuffix(e.Name(), ".tmp") {
					private = true
				}
				if strings.HasPrefix(e.Name(), "cmd_output_") && strings.HasSuffix(e.Name(), ".txt") {
					sawVisible = true
				}
			}
			if !private && sawVisible {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	entries, _ := os.ReadDir(outputDir)
	t.Fatalf("capture files after the callback = %v, want the visible spill and no private spill", names(entries))
}

func names(entries []os.DirEntry) []string {
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

// TestCloseKillsStraysAndGatesCallbacks proves the scope Close contract: a
// callback admitted before Close blocks Close until released, a stray still
// running is cancelled and its not-yet-admitted callback is suppressed,
// capture and record cleanup completes before Close returns, and new
// reservations and starts fail the retained closed error.
func TestCloseKillsStraysAndGatesCallbacks(t *testing.T) {
	dataDir := t.TempDir()
	j := openJobs(t)
	const sid = "session-close"

	// Job A exits first so its callback is admitted before Close.
	aEntered := make(chan struct{})
	aRelease := make(chan struct{})
	aExit := make(chan exitRecord, 1)
	aID, aPID := reserveStart(t, j, StartRequest{
		SessionID: sid, Command: "printf a", Env: os.Environ(),
		Capture: testCapture(dataDir, sid, 15360),
		OnExit: func(pid int, text string) {
			close(aEntered)
			aExit <- exitRecord{pid: pid, text: text}
			<-aRelease
		},
	})
	select {
	case <-aEntered:
	case <-time.After(15 * time.Second):
		t.Fatal("the admitted exit callback did not run")
	}

	// Job B is the stray: it overflows a tight capture bound, creating a
	// private spill, and keeps running until Close cancels it.
	bExit := make(chan exitRecord, 1)
	bID, _ := reserveStart(t, j, StartRequest{
		SessionID: sid,
		Command:   `i=0; while [ "$i" -lt 200 ]; do printf 'XXXXXXXXXXXXXXXXXXXX'; i=$((i+1)); done; sleep 30`,
		Env:       os.Environ(),
		Capture:   testCapture(dataDir, sid, 1024),
		OnExit:    func(pid int, text string) { bExit <- exitRecord{pid: pid, text: text} },
	})
	outputDir := filepath.Join(dataDir, "code", sid, "output")
	deadline := time.Now().Add(15 * time.Second)
	sawSpill := false
	for time.Now().Before(deadline) {
		if entries, err := os.ReadDir(outputDir); err == nil {
			for _, e := range entries {
				if strings.HasSuffix(e.Name(), ".tmp") {
					sawSpill = true
				}
			}
		}
		if sawSpill {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	testassert.Require(t, sawSpill, "no private spill appeared under %s before Close", outputDir)

	closeDone := make(chan error, 1)
	go func() { closeDone <- j.Close() }()
	select {
	case err := <-closeDone:
		t.Fatalf("Close returned before the admitted callback was released: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	close(aRelease)
	aResult := waitExit(t, aExit)
	testassert.Require(t, aResult.pid == aPID && aResult.text == "a", "admitted callback = %+v, want PID %d and the command text", aResult, aPID)
	select {
	case err := <-closeDone:
		testassert.NoError(t, err)
	case <-time.After(15 * time.Second):
		t.Fatal("Close did not converge after the admitted callback was released")
	}

	// The stray's not-yet-admitted callback was suppressed.
	select {
	case r := <-bExit:
		t.Fatalf("the not-yet-admitted callback ran with %+v, want suppression", r)
	default:
	}
	// Capture and record cleanup completed before Close returned.
	j.mu.Lock()
	remaining := make([]string, 0, len(j.jobs))
	for id := range j.jobs {
		remaining = append(remaining, id)
	}
	j.mu.Unlock()
	testassert.Require(t, len(remaining) == 0, "records remaining after Close = %v, want none", remaining)
	// The private capture spill and the suppressed completion's nonexistent
	// visible spill are both gone before Close returned.
	if entries, err := os.ReadDir(outputDir); err != nil {
		t.Fatalf("ReadDir after Close: %v", err)
	} else if len(entries) != 0 {
		t.Fatalf("capture files remaining after Close = %v, want none", names(entries))
	}
	{
		ok := recordPresent(j, aID)
		testassert.Require(t, !ok, "record %q survived Close", aID)
	}
	{
		ok := recordPresent(j, bID)
		testassert.Require(t, !ok, "record %q survived Close", bID)
	}
	{
		_, err := j.Reserve()
		testassert.Require(t, err != nil && err.Error() == "process: manager is closed", "Reserve after Close = %v, want the retained closed error", err)
	}
	capture := testCapture(dataDir, sid, 15360)
	defer capture.Close()
	_, err := j.Start(context.Background(), StartRequest{JobID: "deadbeef", SessionID: sid, Command: "printf x", Env: os.Environ(), Capture: capture})
	testassert.Require(t, err != nil && err.Error() == "process: manager is closed", "Start after Close = %v, want the retained closed error", err)
}
