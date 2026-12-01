package melta

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Syntheresis/melta/harness"
	"github.com/Syntheresis/melta/internal/config"
	"github.com/Syntheresis/melta/internal/storage"
	"github.com/Syntheresis/melta/internal/testassert"
	"github.com/Syntheresis/melta/model"
)

// The real-jobs background-lifecycle rows: the jobs service and the
// run_command background start run against real background processes through
// the composed tools fixture — the directly constructed baseline tools over
// the real jobs service on one data root and a real Harness — with the
// per-Session job limit, the process ID text, and the per-Session stop scope
// proving no process-global stop.

// requestUserText returns the last user message's text of one model request.
func requestUserText(req model.Request) string {
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if req.Messages[i].Role != "user" {
			continue
		}
		var text strings.Builder
		for _, part := range req.Messages[i].Content {
			if part.Kind == model.PartText {
				text.WriteString(part.Text)
			}
		}
		return text.String()
	}
	return ""
}

// requestMessageRole returns the wire role of one model request's final
// message: a tool result ends the current operation's follow-up turn, while
// an earlier operation's tool results must not short-circuit a new one.
func requestMessageRole(req model.Request) model.Role {
	if len(req.Messages) == 0 {
		return ""
	}
	return req.Messages[len(req.Messages)-1].Role
}

// lifecycleFindCompletion returns one Session's first background completion
// entry whose text contains want, with its Operation ID and decoded value,
// failing when absent.
func lifecycleFindCompletion(t *testing.T, th *toolsHarness, sessionID, want string) (string, lifecycleCompletion) {
	t.Helper()
	entries, err := th.store.ReadEntries(context.Background(), sessionID, 0)
	testassert.NoError(t, err)
	for _, entry := range entries {
		if entry.Kind != harness.EntryBackgroundCompletion {
			continue
		}
		var wire struct {
			ID          string `json:"id"`
			Label       string `json:"label"`
			OperationID string `json:"operation_id"`
			Content     string `json:"content"`
		}
		testassert.NoError(t, json.Unmarshal(entry.Payload, &wire))
		if strings.Contains(wire.Content, want) {
			return wire.OperationID, lifecycleCompletion{id: wire.ID, label: wire.Label, content: wire.Content}
		}
	}
	t.Fatalf("no background completion containing %q on session %s", want, sessionID)
	return "", lifecycleCompletion{}
}

// TestBackgroundLifecycleJobsAcrossSessions proves the jobs rows against
// real processes: the run_command background start in two Sessions with the
// process ID text and the per-Session limit, stopping one idle Session with a
// running job delivers its cancelled completion and wakes the Session while
// the other Session's job survives, and the child's completion carries the
// live environment without the managed key.
func TestBackgroundLifecycleJobsAcrossSessions(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		testJobsAcrossSessions(t, storage.NewMemory())
	})
	t.Run("sqlite", func(t *testing.T) {
		testJobsAcrossSessions(t, nil)
	})
}

// testJobsAcrossSessions drives the real two-Session row against one store:
// the managed key is absent from the spawned job's environment and the
// external key is present.
func testJobsAcrossSessions(t *testing.T, store harness.Storage) {
	t.Setenv("MELTA_BG_EXTERNAL", "external-value")
	testassert.NoError(t, os.Unsetenv("MELTA_BG_MANAGED"))
	background := &harnessBackground{}
	// The managed key connects through a real manager AFTER the tools
	// plugin opened: the call-time subprocess-environment producer, not any
	// Open-captured copy, must scrub it from the spawned job.
	managed := config.NewManagedEnv(filepath.Join(t.TempDir(), ".env"))
	modelFn := func(_ context.Context, req model.Request, _ model.Extra) (model.Stream, error) {
		prompt := requestUserText(req)
		if requestMessageRole(req) == "tool" {
			return stopStream("done"), nil
		}
		switch prompt {
		case "start a":
			return toolCallStream("call-a-start", "run_command", `{"command":"sleep 30","background":true}`), nil
		case "limit a":
			return toolCallStream("call-a-limit", "run_command", `{"command":"true","background":true}`), nil
		case "start b":
			return toolCallStream("call-b-start", "run_command", `{"command":"printf 'b-out|%s|%s' \"$MELTA_BG_EXTERNAL\" \"$MELTA_BG_MANAGED\"; sleep 30","background":true}`), nil
		default:
			return stopStream("done"), nil
		}
	}
	invocation, err := ConfiguredInvocationForTest("", `{"max_background_processes":1}`, "", nil)
	testassert.NoError(t, err)
	th := newToolsHarnessWith(t, modelFn, toolsHarnessOpts{
		realJobs:      true,
		advertise:     []string{"run_command"},
		background:    background,
		invocation:    invocation,
		subprocessEnv: testSubprocessEnv(managed),
		store:         store,
	})
	// The connect happens after the plugin scope opened, before any command
	// starts.
	testassert.NoError(t, managed.TrySet("MELTA_BG_MANAGED", "managed-secret"))
	sessionA := th.createSession()
	sessionB := th.createSession()

	// Session A starts one real background process and is rejected at the
	// per-Session limit on the second start.
	th.submit(sessionA, "op-a1", "start a")
	{
		rec := th.awaitSettled(sessionA, "op-a1")
		testassert.Require(t, rec.State.Status == harness.OperationSuccess, "op-a1 settled %q: %+v", rec.State.Status, rec.State.Terminal)
	}
	resultsA := th.readToolResults(sessionA)
	immediate := resultsA["call-a-start"].Content
	pidA := assertBackgroundImmediate(t, immediate)
	th.submitAllowBuffered(sessionA, "op-a2", "limit a")
	th.awaitSettled(sessionA, "op-a2")
	resultsA = th.readToolResults(sessionA)
	wantLimit := "The command could not be started: process: background process limit reached (1/1). Kill existing processes or wait for them to exit."
	testassert.Equal(t, resultsA["call-a-limit"].Content, wantLimit)

	// Session B's own start succeeds: the limit is per-Session.
	th.submit(sessionB, "op-b1", "start b")
	th.awaitSettled(sessionB, "op-b1")
	resultsB := th.readToolResults(sessionB)
	immediateB := resultsB["call-b-start"].Content
	pidB := assertBackgroundImmediate(t, immediateB)
	testassert.Require(t, pidB != pidA, "B immediate result = %q names A's process ID", immediateB)

	// Stopping idle Session A delivers the cancelled completion with no output
	// and admits its Operation.
	testassert.NoError(t, th.h.Stop(context.Background(), sessionA))
	completionOp, completionA := lifecycleFindCompletion(t, th, sessionA, "The command was cancelled before it finished.")
	testassert.Require(t, completionA.content == "The command was cancelled before it finished. It produced no output.", "A completion = %+v, want the cancelled text with no output", completionA)
	testassert.Require(t, completionA.id == pidA && completionA.label == "sleep 30", "A completion = %+v, want the process ID %s and the command label", completionA, pidA)
	th.awaitSettled(sessionA, completionOp)

	// Ownership goes through the Session members: A's member is gone and B's
	// job member is still there.
	membersA, err := th.h.SessionMembers(context.Background(), sessionA)
	testassert.NoError(t, err)
	testassert.Require(t, len(membersA) == 0, "A members after its stop = %+v, want none", membersA)
	membersB, err := th.h.SessionMembers(context.Background(), sessionB)
	testassert.NoError(t, err)
	testassert.Require(t, len(membersB) == 1 && membersB[0].Kind == "job", "B members after A's stop = %+v, want its live job member", membersB)

	// Wait, bounded, for B's live preview to show its print before stopping it.
	previewDeadline := time.Now().Add(15 * time.Second)
	for {
		preview, _ := th.toolOutput.preview(sessionB, "", "call-b-start")
		if strings.Contains(preview, "b-out|external-value|") {
			break
		}
		testassert.Require(t, time.Now().Before(previewDeadline), "B's live preview never showed its print")
		time.Sleep(10 * time.Millisecond)
	}

	// Stopping B delivers the running child's completion: the output it
	// produced names the external environment value and never the managed key.
	testassert.NoError(t, th.h.Stop(context.Background(), sessionB))
	completionOp, completionB := lifecycleFindCompletion(t, th, sessionB, "b-out|external-value|")
	testassert.Require(t, strings.HasPrefix(completionB.content, "The command was cancelled before it finished. Its output up to that point:\n") && strings.Contains(completionB.content, "b-out|external-value|") && !strings.Contains(completionB.content, "managed-secret"), "B completion = %q, want the live output with the external key present and the managed key absent", completionB.content)
	testassert.Require(t, completionB.id == pidB, "B completion ID = %q, want the process ID %s", completionB.id, pidB)
	th.awaitSettled(sessionB, completionOp)
}
