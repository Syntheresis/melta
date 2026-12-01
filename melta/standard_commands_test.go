package melta

import (
	"context"
	"errors"
	"testing"

	"github.com/Syntheresis/melta/harness"
	"github.com/Syntheresis/melta/internal/testassert"
	"github.com/Syntheresis/melta/model"
)

type cancelledBackground struct{}

func (cancelledBackground) StartJob(ctx context.Context, _ string, _ func(context.Context, func(harness.BackgroundCompletion) error) error) error {
	return ctx.Err()
}

func TestCancelledBackgroundStartAbortsReservation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	jobs := &fakeJobs{}
	output := newLiveToolOutput(newObservation())
	run := newStandardTools(t.TempDir(), jobs, output)["run_command"]
	tc := envCallContext(t, t.TempDir())
	tc.Background = cancelledBackground{}
	call := makeCall(t, "run_command", `{"command":"true","background":true}`)
	got := run(ctx, tc, call)
	testassert.Require(t, got.Result.Status == model.ResultInterrupted && got.Result.Content == "The command was cancelled before it finished. It produced no output.", "outcome = %+v", got)
	testassert.Require(t, len(jobs.aborted) == 1 && jobs.aborted[0] == "b0b0b0b0" && len(jobs.started) == 0, "jobs = %+v", jobs)
}

// TestStartClassificationUsesTheContextError pins the one start classification:
// a start error is a cancellation only when it is the context's own error, and
// any other failure stays a start failure even when the context is done.
func TestStartClassificationUsesTheContextError(t *testing.T) {
	t.Run("environment producer context error is cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		run := newStandardTools(t.TempDir(), &fakeJobs{}, newLiveToolOutput(newObservation()))["run_command"]
		tc := callToolContext(t.TempDir())
		tc.SubprocessEnv = func(context.Context) ([]string, error) { return nil, ctx.Err() }
		tc.Background = scriptBackground{}
		got := run(ctx, tc, makeCall(t, "run_command", `{"command":"true"}`))
		testassert.Require(t, got.Result.Status == model.ResultInterrupted && got.Result.Content == "The command was cancelled before it finished. It produced no output.", "outcome = %+v, want the cancelled outcome", got)
	})

	t.Run("unrelated spawn error with a done context is a start failure", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		run := newStandardTools(t.TempDir(), &fakeJobs{startErr: errors.New("spawn boom")}, newLiveToolOutput(newObservation()))["run_command"]
		tc := envCallContext(t, t.TempDir())
		tc.Background = scriptBackground{}
		got := run(ctx, tc, makeCall(t, "run_command", `{"command":"true","background":true}`))
		testassert.Require(t, got.Result.Status == model.ResultError && got.Result.Content == "The command could not be started: spawn boom.", "outcome = %+v, want the start-failure outcome", got)
	})
}

func TestRunCommandPreservesCommandText(t *testing.T) {
	const command = " \tprintf x; printf y"
	jobs := &fakeJobs{}
	run := newStandardTools(t.TempDir(), jobs, newLiveToolOutput(newObservation()))["run_command"]
	tc := envCallContext(t, t.TempDir())
	tc.Background = scriptBackground{}
	background := makeCall(t, "run_command", `{"command":" \tprintf x; printf y","background":true}`)
	testassert.Equal(t, run(context.Background(), tc, background).Result.Status, model.ResultSuccess)
	testassert.Require(t, len(jobs.started) == 1 && jobs.started[0].Command == command, "jobs = %+v", jobs)
}
