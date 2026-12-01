package jobs

import (
	"context"
	"errors"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Syntheresis/melta/harness"
	"github.com/Syntheresis/melta/internal/storage"
	"github.com/Syntheresis/melta/internal/testassert"
)

// TestStopJobReaperBarrierAndHarnessStopDelivery proves the ordered
// convergence between the capability, StopJob, the Harness stop, and the
// completion delivery, in one barrier-controlled flow:
//
//  1. StopJob cancels the running job and returns once it is reaped, while the
//     callback gate is still closed; no process of the group remains.
//  2. The admitted exit callback runs up to that gate.
//  3. Harness Stop — whose own StopJob sees the exited record — remains
//     blocked on the member's done channel until the gate releases and the
//     delivery finishes the member.
//  4. Releasing the callback lets the delivery finish the member and Harness
//     Stop converges.
//
// The harness context is canceled before the stops so the gated delivery is
// refused exactly as a message is, and nothing is recorded.
func TestStopJobReaperBarrierAndHarnessStopDelivery(t *testing.T) {
	dataDir := t.TempDir()
	j := openJobs(t)

	hctx, hcancel := context.WithCancel(context.Background())
	defer hcancel()
	h, err := harness.New(hctx, harness.Dependencies{
		Storage: storage.NewMemory(),
		Prepare: func(context.Context, harness.PreparationRequest) (harness.PreparedExecution, error) {
			return harness.PreparedExecution{}, errors.New("no preparation expected")
		},
		Jobs: j,
	})
	testassert.NoError(t, err)
	session, err := h.CreateSession(context.Background(), harness.CreateSessionRequest{
		Workspace: t.TempDir(),
	})
	testassert.NoError(t, err)
	sid := session.Identity.SessionID

	jobID, err := j.Reserve()
	testassert.NoError(t, err)
	callbackEntered := make(chan struct{})
	callbackGate := make(chan struct{})
	var gateOnce sync.Once
	releaseGate := func() { gateOnce.Do(func() { close(callbackGate) }) }
	t.Cleanup(releaseGate)
	deliveryErr := make(chan error, 1)
	var pid int
	testassert.NoError(t, h.StartJob(context.Background(), sid, jobID, func(_ context.Context, completionID string) error {
		var err error
		pid, err = j.Start(context.Background(), StartRequest{
			JobID: jobID, SessionID: sid, Workspace: t.TempDir(),
			Command: "exec sleep 30", Env: os.Environ(),
			Capture: testCapture(dataDir, sid, 15360),
			OnExit: func(pid int, _ string) {
				close(callbackEntered)
				<-callbackGate
				deliveryErr <- h.DeliverBackgroundCompletion(context.Background(), sid, completionID, harness.BackgroundCompletion{ID: "job", Label: "job", Content: "job completed"})
			},
		})
		if err == nil && pid <= 0 {
			return errors.New("job start returned no process ID")
		}
		return err
	}))

	// The parent stops being receivable: the gated delivery is refused.
	hcancel()

	// Phase 1: StopJob reaps the running job and returns while the callback
	// gate is still closed. No process of the group remains.
	j.StopJob(sid, jobID)
	groupGone := time.Now().Add(5 * time.Second)
	for {
		err := syscall.Kill(-pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			break
		}
		testassert.Require(t, err == nil, "group probe = %v, want ESRCH", err)
		testassert.Require(t, time.Now().Before(groupGone), "a process of the stopped group remains after StopJob")
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case <-callbackGate:
		t.Fatal("the callback gate was released before Harness Stop was observed blocked")
	default:
	}

	// Phase 2: the admitted callback runs up to that gate.
	select {
	case <-callbackEntered:
	case <-time.After(15 * time.Second):
		t.Fatal("the exit callback did not run after reaping completed")
	}

	// Phase 3: Harness Stop runs now; its own StopJob call finds no record and
	// returns, then Stop waits on the member's done channel, which the gated
	// delivery has not closed yet.
	stopDone := make(chan error, 1)
	go func() { stopDone <- h.Stop(context.Background(), sid) }()
	select {
	case err := <-stopDone:
		t.Fatalf("Stop returned before the delivery finished the member: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	// Phase 4: the delivery finishes the member and Stop converges.
	releaseGate()
	select {
	case err := <-stopDone:
		testassert.NoError(t, err)
	case <-time.After(15 * time.Second):
		t.Fatal("Stop did not converge after the delivery finished the member")
	}
	testassert.Require(t, (<-deliveryErr) != nil, "the closing Harness refused the completion")
}
