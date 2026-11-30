package harness

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Syntheresis/melta/internal/testassert"
	"github.com/Syntheresis/melta/model"
)

// Delivery fixture identities: fixed durable session ids for the parent and
// child of the completion fixtures, one 8-hex job identity, and the child
// fixture's Operation identity.
const (
	completionParentID = "000000000000000000000000000000c2"
	completionChildID  = "000000000000000000000000000000c1"
	jobFixtureID       = "deadbeef"
	childFixtureOp     = "child-op"
)

// cachedCoordinator returns the registry coordinator of one Session. It takes
// no use: a fixture that inspects or mutates the coordinator's graph state
// takes its own explicit lease instead.
func cachedCoordinator(t *testing.T, h *Harness, sessionID string) *coordinator {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	c := h.sessions[sessionID]
	testassert.Require(t, c != nil, "no cached coordinator for session %q", sessionID)
	return c
}

// storedCompletions reads every background completion entry of one Session
// straight from durable storage, in committed order.
func storedCompletions(t *testing.T, store *graphStorage, sessionID string) []backgroundCompletionEntry {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()
	var out []backgroundCompletionEntry
	for _, env := range store.entries[sessionID] {
		if env.Kind != EntryBackgroundCompletion {
			continue
		}
		v, err := decodeBackgroundCompletionEntry(env)
		testassert.Require(t, err == nil, "decode background completion entry %s: %v", env.ID, err)
		out = append(out, v)
	}
	return out
}

// completionChildGraph builds one child Session fixture whose single
// Operation carries the given state: running, or terminal with the given
// status and detail. assistantText, when non-empty, commits one assistant
// entry with that text belonging to the Operation.
func completionChildGraph(parentID string, running bool, status OperationState, detail, assistantText string) *testGraph {
	session := validSessionRecord()
	session.Identity.SessionID = completionChildID
	session.Identity.OwnerSessionID = parentID
	if running {
		session.State.CurrentOperationID = childFixtureOp
	}
	op := validOperationRecord()
	op.Admission.SessionID = completionChildID
	op.Admission.OperationID = childFixtureOp
	op.Admission.AdmittedEntry = EntryRef{SessionID: completionChildID, EntryID: hexID(1)}
	input := validInputEntry(childFixtureOp)
	input.SessionID = completionChildID
	input.EntryID = hexID(1)
	entries := []testEntry{
		{env: Entry{SessionID: completionChildID, ID: hexID(1), OperationID: childFixtureOp, Kind: EntryInput, Sequence: 1, CommittedAt: testTime}, input: &input},
	}
	if assistantText != "" {
		assistant := validAssistantEntry(childFixtureOp)
		assistant.SessionID = completionChildID
		assistant.EntryID = hexID(2)
		assistant.RequestID = hexID(2)
		assistant.Content = []model.ContentPart{{Kind: model.PartText, Text: assistantText}}
		entries = append(entries, testEntry{env: Entry{SessionID: completionChildID, ID: hexID(2), OperationID: childFixtureOp, Kind: EntryAssistant, Sequence: 2, CommittedAt: testTime}, assistant: &assistant})
	}
	if !running {
		stamped := testTime
		op.State.Status = status
		op.State.SettledAt = &stamped
		op.State.Terminal = &OperationTerminal{SettlementEntry: EntryRef{SessionID: completionChildID, EntryID: hexID(3)}, Detail: detail}
		settlement := validSettlementEntry()
		settlement.SessionID = completionChildID
		settlement.EntryID = hexID(3)
		settlement.OperationID = childFixtureOp
		settlement.Status = status
		settlement.Detail = detail
		entries = append(entries, testEntry{env: Entry{SessionID: completionChildID, ID: hexID(3), OperationID: childFixtureOp, Kind: EntryOperationSettlement, Sequence: 3, CommittedAt: testTime}, settlement: &settlement})
	}
	return &testGraph{session: session, ops: []OperationRecord{op}, entries: entries}
}

// addRootSession inserts one extra root Session register into the store, so
// fixed-identity child fixtures gain a delivery target parent.
func addRootSession(t *testing.T, store *graphStorage, sessionID string) {
	t.Helper()
	rec := validSessionRecord()
	rec.Identity.SessionID = sessionID
	raw, err := encodeSessionRegister(rec)
	testassert.NoError(t, err)
	{
		err := store.Transact(context.Background(), func(tx Transaction) error {
			_, err := tx.InsertRegister(RegisterDraft{Key: RegisterKey{SessionID: sessionID, Kind: RegisterSession}, Payload: raw})
			return err
		})
		testassert.Require(t, err == nil, "insert session %q: %v", sessionID, err)
	}
}

// storedEntryCount reads one Session's durable entry count.
func storedEntryCount(store *graphStorage, sessionID string) int {
	store.mu.Lock()
	defer store.mu.Unlock()
	return len(store.entries[sessionID])
}

// storedOperationExists reports whether one Operation register is durable.
func storedOperationExists(store *graphStorage, sessionID, operationID string) bool {
	store.mu.Lock()
	defer store.mu.Unlock()
	for _, reg := range store.registers[sessionID] {
		if reg.Key.Kind == RegisterOperation && reg.Key.OperationID == operationID {
			return true
		}
	}
	return false
}

// waitMemberDone joins one member's terminal transition.
func waitMemberDone(t *testing.T, m *backgroundMember) {
	t.Helper()
	select {
	case <-m.done:
	case <-time.After(2 * time.Second):
		t.Fatalf("member done channel did not close")
	}
}

// deliveredCompletionText returns the content of the Session's latest
// background completion entry, read from the validated graph.
func deliveredCompletionText(t *testing.T, store *graphStorage, sessionID string) string {
	t.Helper()
	graph, err := validateFixture(t, store, sessionID)
	testassert.NoError(t, err)
	for i := len(graph.Entries) - 1; i >= 0; i-- {
		if graph.Entries[i].BackgroundCompletion != nil {
			return graph.Entries[i].BackgroundCompletion.Content
		}
	}
	t.Fatalf("session %q carries no background completion entry", sessionID)
	return ""
}

// archiveDuringPrepare returns a preparation callback that archives the
// prepared admission's own Session on the given call, then returns the result.
// The callback may run on the execution's goroutine, so it reports the archive
// failure through its own error instead of the test.
func archiveDuringPrepare(store *graphStorage, call int, result PreparedExecution) func(context.Context, PreparationRequest) (PreparedExecution, error) {
	calls := 0
	return func(_ context.Context, req PreparationRequest) (PreparedExecution, error) {
		calls++
		if calls == call {
			err := store.Transact(context.Background(), func(tx Transaction) error {
				return foreignArchiveChange(tx, req.Session.Identity.SessionID)
			})
			if err != nil {
				return PreparedExecution{}, err
			}
		}
		return result, nil
	}
}

// TestDeliverBackgroundCompletionModes proves the delivery path: an idle
// Session admits one background_completion Operation owning its completion
// entry, whose preparation receives the Session's latest Operation-owned input
// entry as its turn; a working Session buffers the completion after an earlier
// steering input and admits it only after that input's Operation; and a
// refused admission commits nothing and releases the member.
func TestDeliverBackgroundCompletionModes(t *testing.T) {
	t.Run("idle admits one completion Operation owning its entry before the first request", func(t *testing.T) {
		store := emptyStore(t)
		script := newModelScript()
		var (
			kinds    []RequestKind
			turns    []EntryRef
			contents [][]model.ContentPart
		)
		prepare := func(_ context.Context, req PreparationRequest) (PreparedExecution, error) {
			kinds = append(kinds, req.RequestKind)
			turns = append(turns, req.TurnEntry)
			contents = append(contents, req.Content)
			return modelPrepared(script.model), nil
		}
		h, cancel := newCancelableHarness(t, store, PreparedExecution{}, prepare)
		defer cancel()
		session := createSession(t, h)
		watch := watchSettlements(store)
		c := leaseCoordinator(t, h, session)
		member, err := admitLocked(h, c, memberSession, completionChildID)
		testassert.NoError(t, err)

		{
			err := h.DeliverBackgroundCompletion(context.Background(), session, member.completionID, BackgroundCompletion{ID: completionChildID, Label: "child", Content: "background answer"})
			testassert.NoError(t, err)
		}
		waitMemberDone(t, member)
		watch.next() // the admitted completion settles

		{
			rec := settledOperation(t, store, session, member.completionID)
			testassert.Equal(t, rec.State.Status, OperationSuccess)
			testassert.Equal(t, rec.Admission.RequestKind, RequestKindBackgroundCompletion)
		}
		{
			completions := storedCompletions(t, store, session)
			testassert.Require(t, len(completions) == 1, "committed completions = %+v, want one", completions)
			got := completions[0]
			testassert.Require(t, got.OperationID == member.completionID && got.ID == completionChildID && got.Label == "child" && got.Content == "background answer", "committed completion = %+v, want the member's owned entry", got)
		}
		{
			testassert.Require(t, len(kinds) == 1 && kinds[0] == RequestKindBackgroundCompletion, "preparation kinds = %v, want one background completion", kinds)
			testassert.Require(t, turns[0] == (EntryRef{}), "fresh Session turn entry = %+v, want the zero entry", turns[0])
			testassert.Require(t, contents[0] == nil, "completion preparation content = %+v, want none", contents[0])
		}
		{
			texts := strings.Join(script.lastTexts(), "|")
			want := backgroundCompletionText(BackgroundCompletion{ID: completionChildID, Label: "child", Content: "background answer"})
			testassert.Require(t, strings.Contains(texts, want), "first request = %q, want the completion block %q", texts, want)
		}
	})

	t.Run("idle preparation receives the latest Operation-owned input as its turn", func(t *testing.T) {
		store := emptyStore(t)
		script := newModelScript()
		var turns []EntryRef
		prepare := func(_ context.Context, req PreparationRequest) (PreparedExecution, error) {
			if req.RequestKind == RequestKindBackgroundCompletion {
				turns = append(turns, req.TurnEntry)
			}
			return modelPrepared(script.model), nil
		}
		h, cancel := newCancelableHarness(t, store, PreparedExecution{}, prepare)
		defer cancel()
		session := createSession(t, h)
		watch := watchSettlements(store)
		{
			_, err := submitText(t, h, session, "op-1", MessageModeRegular, "hello")
			testassert.NoError(t, err)
		}
		watch.next() // op-1 settles
		c := leaseCoordinator(t, h, session)
		member, err := admitLocked(h, c, memberSession, completionChildID)
		testassert.NoError(t, err)
		{
			err := h.DeliverBackgroundCompletion(context.Background(), session, member.completionID, BackgroundCompletion{ID: completionChildID, Label: "child", Content: "answer"})
			testassert.NoError(t, err)
		}
		waitMemberDone(t, member)
		watch.next()

		graph, err := validateFixture(t, store, session)
		testassert.NoError(t, err)
		var turn EntryRef
		for _, entry := range graph.Entries {
			if entry.Input != nil && entry.Envelope.OperationID == "op-1" {
				turn = EntryRef{SessionID: session, EntryID: entry.Envelope.ID}
			}
		}
		testassert.Require(t, len(turns) == 1 && turns[0] == turn, "completion turn entry = %+v, want the latest owned input %+v", turns, turn)
	})

	t.Run("working steers after an earlier input, then the input's Operation, then the completion's", func(t *testing.T) {
		store := emptyStore(t)
		script := newModelScript(turn(testToolCall("call-1")))
		script.gate = make(chan struct{})
		var contents [][]model.ContentPart
		prepare := func(_ context.Context, req PreparationRequest) (PreparedExecution, error) {
			if req.RequestKind == RequestKindBackgroundCompletion {
				contents = append(contents, req.Content)
			}
			return modelPrepared(script.model), nil
		}
		h, cancel := newCancelableHarness(t, store, PreparedExecution{}, prepare)
		defer cancel()
		session := createSession(t, h)
		watch := watchSettlements(store)
		c := leaseCoordinator(t, h, session)
		member, err := admitLocked(h, c, memberSession, completionChildID)
		testassert.NoError(t, err)
		{
			_, err := submitText(t, h, session, "op-1", MessageModeRegular, "hello")
			testassert.NoError(t, err)
		}
		<-script.arrived // op-1 is parked at its first model boundary
		{
			_, err := submitText(t, h, session, "op-2", MessageModeRegular, "steered input")
			testassert.NoError(t, err)
		}
		{
			err := h.DeliverBackgroundCompletion(context.Background(), session, member.completionID, BackgroundCompletion{ID: completionChildID, Label: "child", Content: "steered completion"})
			testassert.NoError(t, err)
		}
		waitMemberDone(t, member)
		// The waiting completion shows in the pending read under its own
		// Operation identity, with the runtime origin and the model block.
		{
			view, err := h.ReadSessionView(context.Background(), session)
			testassert.NoError(t, err)
			var pending *PendingInput
			for i := range view.Steering {
				if view.Steering[i].OperationID == member.completionID {
					pending = &view.Steering[i]
				}
			}
			want := backgroundCompletionText(BackgroundCompletion{ID: completionChildID, Label: "child", Content: "steered completion"})
			testassert.Require(t, pending != nil && pending.Origin == InputOriginRuntime && len(pending.Content) == 1 && pending.Content[0].Text == want, "pending read = %+v, want the completion block under %q", view.Steering, member.completionID)
		}

		script.releaseGate()
		watch.next() // op-1 settles at the steering boundary
		watch.next() // op-2 settles
		watch.next() // the completion settles
		awaitHarnessQuiet(t, h, session)

		// The buffered completion's preparation receives no content, exactly
		// as an idle completion's does.
		testassert.Require(t, len(contents) == 1 && contents[0] == nil, "buffered completion preparation content = %+v, want none", contents)

		graph, err := validateFixture(t, store, session)
		testassert.NoError(t, err)
		var inputSeq, completionSeq int64
		for _, entry := range graph.Entries {
			if entry.Input != nil && entry.Envelope.OperationID == "op-2" {
				inputSeq = entry.Envelope.Sequence
			}
			if entry.BackgroundCompletion != nil {
				completionSeq = entry.Envelope.Sequence
			}
		}
		testassert.Require(t, inputSeq > 0 && completionSeq > inputSeq, "input sequence %d, completion sequence %d: want the earlier input before the completion", inputSeq, completionSeq)
		{
			op2, ok := graph.Operation("op-2")
			testassert.Require(t, ok && op2.State.SettledAt != nil, "op-2 = %+v, want a settled Operation", op2.State)
			completion, ok := graph.Operation(member.completionID)
			testassert.Require(t, ok && !completion.Admission.AdmittedAt.Before(*op2.State.SettledAt), "completion admitted before the earlier input's Operation settled")
		}
		{
			testassert.Require(t, len(script.seen()) == 3, "model requests = %d, want one per Operation", len(script.seen()))
		}
	})

	t.Run("refused admission commits nothing and releases the member", func(t *testing.T) {
		cases := []struct {
			name    string
			prepare func(context.Context, PreparationRequest) (PreparedExecution, error)
			archive bool
		}{
			{
				name:    "archived during preparation",
				archive: true,
			},
			{
				name: "preparation refusal",
				prepare: func(context.Context, PreparationRequest) (PreparedExecution, error) {
					return PreparedExecution{}, fmt.Errorf("no model configured: %w", ErrInvalid)
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				store := emptyStore(t)
				script := newModelScript()
				prepare := tc.prepare
				if tc.archive {
					prepare = archiveDuringPrepare(store, 1, modelPrepared(script.model))
				}
				h, cancel := newCancelableHarness(t, store, PreparedExecution{}, prepare)
				defer cancel()
				session := createSession(t, h)
				c := leaseCoordinator(t, h, session)
				member, err := admitLocked(h, c, memberSession, completionChildID)
				testassert.NoError(t, err)

				_ = h.DeliverBackgroundCompletion(context.Background(), session, member.completionID, BackgroundCompletion{ID: completionChildID, Label: "child", Content: "refused report"})
				waitMemberDone(t, member)
				testassert.Require(t, storedEntryCount(store, session) == 0, "the refused completion committed %d entries", storedEntryCount(store, session))
				testassert.Require(t, !storedOperationExists(store, session, member.completionID), "the refused completion admitted an Operation")
				c.mu.Lock()
				live := liveBackground(c)
				c.mu.Unlock()
				testassert.Require(t, !live, "the refused completion left its member live")
			})
		}
	})

	t.Run("a report-free child settles its member without a parent entry", func(t *testing.T) {
		store := completionChildGraph(completionParentID, false, OperationSuccess, "", "child text").storage(t)
		addRootSession(t, store, completionParentID)
		h := newTestHarness(t, store, nil)
		cP := leaseCoordinator(t, h, completionParentID)
		cC := leaseCoordinator(t, h, completionChildID)
		member, err := admitLocked(h, cP, memberSession, completionChildID)
		testassert.NoError(t, err)
		cC.mu.Lock()
		cC.pendingCompletion = &launchInfo{completionID: member.completionID, outputLimit: 1024}
		cC.mu.Unlock()

		h.childCompletionSettled(cC, "")
		waitMemberDone(t, member)
		testassert.Require(t, storedEntryCount(store, completionParentID) == 0, "the report-free child delivered %d parent entries", storedEntryCount(store, completionParentID))
		testassert.Require(t, len(storedCompletions(t, store, completionParentID)) == 0, "the report-free child committed a completion")
		cC.mu.Lock()
		pending := cC.pendingCompletion
		cC.mu.Unlock()
		testassert.Require(t, pending == nil, "the report-free obligation survived settlement")
		cP.mu.Lock()
		live := liveBackground(cP)
		cP.mu.Unlock()
		testassert.Require(t, !live, "the report-free member stayed live")
	})

	t.Run("a stop blocked on the member still admits the report", func(t *testing.T) {
		store := emptyStore(t)
		script := newModelScript()
		h, cancel := newCancelableHarness(t, store, modelPrepared(script.model), nil)
		defer cancel()
		session := createSession(t, h)
		watch := watchSettlements(store)
		c := leaseCoordinator(t, h, session)
		member, err := admitLocked(h, c, memberSession, completionChildID)
		testassert.NoError(t, err)

		stopDone := make(chan error, 1)
		go func() { stopDone <- h.Stop(context.Background(), session) }()
		awaitStopInterval(t, c, stopDone) // the stop waits on the live member

		{
			err := h.DeliverBackgroundCompletion(context.Background(), session, member.completionID, BackgroundCompletion{ID: completionChildID, Label: "child", Content: "report during the stop"})
			testassert.NoError(t, err)
		}
		waitMemberDone(t, member)
		{
			err := stopResult(t, stopDone)
			testassert.NoError(t, err)
		}
		watch.next() // the admitted report's own Operation settles
		{
			got := deliveredCompletionText(t, store, session)
			testassert.Equal(t, got, "report during the stop")
		}
	})
}

// TestDeliverBackgroundCompletionEmptyIDDropped proves an empty completion
// identity fails the entry codec after the member is claimed: the completion
// is dropped, nothing is committed, and the member finishes.
func TestDeliverBackgroundCompletionEmptyIDDropped(t *testing.T) {
	store := freshSessionStore(t)
	h := newTestHarness(t, store, func(context.Context, PreparationRequest) (PreparedExecution, error) {
		return validPrepared(), nil
	})
	c := leaseCoordinator(t, h, testSessionID)
	member, err := admitLocked(h, c, memberSession, completionChildID)
	testassert.NoError(t, err)
	{
		err := h.DeliverBackgroundCompletion(context.Background(), testSessionID, member.completionID, BackgroundCompletion{Label: "child", Content: "content"})
		testassert.Require(t, errors.Is(err, ErrInvalid), "empty completion id = %v, want ErrInvalid", err)
	}
	waitMemberDone(t, member)
	testassert.Require(t, storedEntryCount(store, testSessionID) == 0, "the dropped completion committed %d entries", storedEntryCount(store, testSessionID))
	testassert.Require(t, !storedOperationExists(store, testSessionID, member.completionID), "the dropped completion admitted an Operation")
}

// TestDeliverBackgroundCompletionSecondDeliveryIsNoOp proves the first-writer
// claim: after the first delivery's own Operation completes stably, a second
// delivery of the same completion changes no durable state, causes no second
// model call, and commits no parent signal.
func TestDeliverBackgroundCompletionSecondDeliveryIsNoOp(t *testing.T) {
	store := emptyStore(t)
	script := newModelScript()
	h, cancel := newCancelableHarness(t, store, modelPrepared(script.model), nil)
	defer cancel()
	session := createSession(t, h)
	watch := watchSettlements(store)
	c := leaseCoordinator(t, h, session)
	member, err := admitLocked(h, c, memberSession, completionChildID)
	testassert.NoError(t, err)

	{
		err := h.DeliverBackgroundCompletion(context.Background(), session, member.completionID, BackgroundCompletion{ID: completionChildID, Label: "child", Content: "first"})
		testassert.NoError(t, err)
	}
	waitMemberDone(t, member)
	watch.next() // the delivered completion's own Operation settles
	awaitOperationTerminal(t, store, session, member.completionID, OperationSuccess)
	{
		calls := len(script.seen())
		testassert.Equal(t, calls, 1)
	}
	beforeEntries, beforeRegs := storedSessionState(store, session)

	{
		err := h.DeliverBackgroundCompletion(context.Background(), session, member.completionID, BackgroundCompletion{ID: completionChildID, Label: "child", Content: "second"})
		testassert.NoError(t, err)
	}

	afterEntries, afterRegs := storedSessionState(store, session)
	testassert.Require(t, reflect.DeepEqual(beforeEntries, afterEntries) && reflect.DeepEqual(beforeRegs, afterRegs), "the duplicate delivery changed the durable registers or entries")
	{
		calls := len(script.seen())
		testassert.Equal(t, calls, 1)
	}
	{
		completions := storedCompletions(t, store, session)
		testassert.Require(t, len(completions) == 1 && completions[0].Content == "first", "committed completions = %+v, want the one first delivery", completions)
	}

	{
		got := entryTexts(t, store, session)
		testassert.Require(t, len(got) == 0, "committed inputs = %q, want no input entry", got)
	}
	testassert.Require(t, storedOperationExists(store, session, member.completionID), "the completion identity was not admitted")

	// A refused completion follows the same first-writer rule: nothing is
	// recorded, and a duplicate delivery changes nothing.
	t.Run("refused completion duplicate is a no-op", func(t *testing.T) {
		store := emptyStore(t)
		script := newModelScript()
		h, cancel := newCancelableHarness(t, store, PreparedExecution{}, archiveDuringPrepare(store, 1, modelPrepared(script.model)))
		defer cancel()
		session := createSession(t, h)
		c := leaseCoordinator(t, h, session)
		member, err := admitLocked(h, c, memberSession, completionChildID)
		testassert.NoError(t, err)

		{
			_ = h.DeliverBackgroundCompletion(context.Background(), session, member.completionID, BackgroundCompletion{ID: completionChildID, Label: "child", Content: "refused"})
		}
		waitMemberDone(t, member)
		beforeEntries, beforeRegs := storedSessionState(store, session)
		{
			err := h.DeliverBackgroundCompletion(context.Background(), session, member.completionID, BackgroundCompletion{ID: completionChildID, Label: "child", Content: "second"})
			testassert.NoError(t, err)
		}
		afterEntries, afterRegs := storedSessionState(store, session)
		testassert.Require(t, reflect.DeepEqual(beforeEntries, afterEntries) && reflect.DeepEqual(beforeRegs, afterRegs), "the duplicate delivery changed the durable registers or entries")
		testassert.Require(t, len(storedCompletions(t, store, session)) == 0, "the refused completion committed a record")
	})
}

// TestDeliverBackgroundCompletionCorruptParent proves an unavailable parent
// returns the ordinary corruption error with no durable write, closes the
// claimed member once for both producers, and a duplicate callback is a
// no-op.
func TestDeliverBackgroundCompletionCorruptParent(t *testing.T) {
	store := freshSessionStore(t)
	h := newTestHarness(t, store, nil)
	c := leaseCoordinator(t, h, testSessionID)
	childMember, err := admitLocked(h, c, memberSession, completionChildID)
	testassert.NoError(t, err)
	jobMember, err := admitLocked(h, c, memberJob, jobFixtureID)
	testassert.NoError(t, err)
	h.mu.Lock()
	c.corru = corruptSession(testSessionID, "injected corruption")
	h.mu.Unlock()

	for _, member := range []*backgroundMember{childMember, jobMember} {
		err := h.DeliverBackgroundCompletion(context.Background(), testSessionID, member.completionID, BackgroundCompletion{ID: member.id, Label: "member", Content: "x"})
		var corrupt *CorruptionError
		testassert.Require(t, errors.As(err, &corrupt), "%s delivery = %v, want a corruption error", member.kind, err)
	}
	entries, regs := storedSessionState(store, testSessionID)
	testassert.Require(t, len(entries) == 0 && len(regs) == 1, "corrupt-parent delivery wrote entries %d registers %d, want none beyond the session register", len(entries), len(regs))
	waitMemberDone(t, childMember)
	waitMemberDone(t, jobMember)

	{
		err := h.DeliverBackgroundCompletion(context.Background(), testSessionID, childMember.completionID, BackgroundCompletion{ID: childMember.id, Label: "member", Content: "x"})
		testassert.NoError(t, err)
	}
}

// TestDeliverBackgroundCompletionIdleRaceReRoutesToSteering proves the idle
// race: a completion that resolved idle takes the steering path when an
// operation becomes active before its reservation is granted.
func TestDeliverBackgroundCompletionIdleRaceReRoutesToSteering(t *testing.T) {
	store := emptyStore(t)
	script := newModelScript()
	script.gate = make(chan struct{})
	stub := newPrepareStub(modelPrepared(script.model))
	stub.gate = make(chan struct{})
	h, cancel := newCancelableHarness(t, store, PreparedExecution{}, stub.prepare)
	defer cancel()
	session := createSession(t, h)
	c := leaseCoordinator(t, h, session)
	member, err := admitLocked(h, c, memberSession, completionChildID)
	testassert.NoError(t, err)

	submitted := make(chan error, 1)
	go func() {
		_, err := h.Submit(context.Background(), SubmitRequest{
			SessionID:   session,
			OperationID: "op-1",
			Origin:      InputOriginUser,
			Content:     admissionContent("hello"),
			Mode:        MessageModeRegular,
		})
		submitted <- err
	}()
	<-stub.arrived // the submission parks in preparation, holding the reservation

	delivered := make(chan error, 1)
	go func() {
		delivered <- h.DeliverBackgroundCompletion(context.Background(), session, member.completionID, BackgroundCompletion{ID: completionChildID, Label: "child", Content: "raced"})
	}()
	close(stub.gate) // the submission publishes, installs its run, releases the reservation
	{
		err := <-submitted
		testassert.NoError(t, err)
	}
	{
		err := <-delivered
		testassert.NoError(t, err)
	}

	// The rerouted completion is steering, never a separate admission while
	// it waits: it is either still buffered or already delivered through its
	// own successor admission after the boundary exit.
	testassert.Require(t, !storedOperationExists(store, session, member.completionID), "the raced completion admitted a new operation")

	script.releaseGate()
	<-script.arrived // the boundary exits; the successor admission delivers the steering
	// The rerouted completion actually reached the model boundary: whether
	// the steering committed before the winning Operation started or during
	// its first boundary, the request that carries it is sent by its own
	// successor admission.
	deadline := time.After(2 * time.Second)
	for {
		reqs := script.seen()
		if len(reqs) > 0 && strings.Contains(strings.Join(script.lastTexts(), "|"), "raced") {
			break
		}
		select {
		case <-script.arrived:
		case <-deadline:
			t.Fatalf("the rerouted completion never reached a model boundary (requests %d)", len(reqs))
		}
	}
	{
		reqs := script.seen()
		testassert.Require(t, len(reqs) <= 2, "model requests = %d, want the boundary plus at most the drained continuation", len(reqs))
	}
	// The completion executes as its own successor Operation: wait for its
	// terminal commit and Session quiet before any raw graph validation.
	awaitOperationTerminal(t, store, session, member.completionID, OperationSuccess)
	awaitHarnessQuiet(t, h, session)
	{
		got := entryTexts(t, store, session)
		testassert.Require(t, reflect.DeepEqual(got, []string{"hello"}), "committed inputs = %q, want only the original message", got)
	}
	{
		completions := storedCompletions(t, store, session)
		testassert.Require(t, len(completions) == 1 && completions[0].OperationID == member.completionID && completions[0].Content == "raced", "committed completions = %+v, want the rerouted completion as steering", completions)
	}
	waitMemberDone(t, member)
}

// TestDeliverBackgroundCompletionAdmissionFailuresFinal proves the idle
// admission attempt is final under the one-attempt rule: the original error
// returns, the member finishes once, no replacement Operation is admitted,
// and no retry or fallback signal write happens. A storage-class failure and
// an otherwise unknown transaction failure are both retained as a failed
// publication with their own cause; a known conflict rejection keeps its class
// and is not latched.
func TestDeliverBackgroundCompletionAdmissionFailuresFinal(t *testing.T) {
	plain := errors.New("injected plain failure")
	cases := []struct {
		name        string
		err         error
		wantLatched bool
		wantErr     func(t *testing.T, err error)
	}{
		{"storage failure", fmt.Errorf("%w: injected storage failure", ErrStorage), true, func(t *testing.T, err error) {
			testassert.Require(t, errors.Is(err, ErrStorage), "delivery error = %v, want the storage class", err)
		}},
		{"plain transaction failure", plain, false, func(t *testing.T, err error) {
			testassert.Equal(t, err, plain) // general admission keeps the transaction error's own identity
		}},
		{"conflict failure", fmt.Errorf("%w: injected conflict", ErrConflict), false, func(t *testing.T, err error) {
			testassert.Require(t, errors.Is(err, ErrInvalid) && strings.Contains(err.Error(), "already exists in another session"), "delivery error = %v, want the cross-session reuse rejection", err)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := freshSessionStore(t)
			h := newTestHarness(t, store, func(context.Context, PreparationRequest) (PreparedExecution, error) {
				return validPrepared(), nil
			})
			c := leaseCoordinator(t, h, testSessionID)
			member, err := admitLocked(h, c, memberSession, completionChildID)
			testassert.NoError(t, err)

			store.txHook = func(string) error { return tc.err } // the delivery's admission transaction fails once
			err = h.DeliverBackgroundCompletion(context.Background(), testSessionID, member.completionID, BackgroundCompletion{ID: completionChildID, Label: "child", Content: "content"})
			store.txHook = nil
			tc.wantErr(t, err)

			waitMemberDone(t, member)
			testassert.Require(t, !storedOperationExists(store, testSessionID, member.completionID), "the failed admission published a replacement Operation")
			{
				n := storedEntryCount(store, testSessionID)
				testassert.Equal(t, n, 0)
			}
			{
				completions := storedCompletions(t, store, testSessionID)
				testassert.Require(t, len(completions) == 0, "a fallback write committed %+v, want none", completions)
			}
			h.mu.Lock()
			latched := h.storageFailure != nil
			h.mu.Unlock()
			testassert.Equal(t, latched, tc.wantLatched)
			{
				err := h.DeliverBackgroundCompletion(context.Background(), testSessionID, member.completionID, BackgroundCompletion{ID: completionChildID, Label: "child", Content: "content"})
				testassert.NoError(t, err)
			}
		})
	}
}

// TestCompletionEntryCommitsBeforeMemberFinish proves the ordering contract:
// the member's done channel closes only after the completion entry committed.
func TestCompletionEntryCommitsBeforeMemberFinish(t *testing.T) {
	store := emptyStore(t)
	script := newModelScript()
	h, cancel := newCancelableHarness(t, store, modelPrepared(script.model), nil)
	defer cancel()
	session := createSession(t, h)
	c := leaseCoordinator(t, h, session)
	member, err := admitLocked(h, c, memberJob, jobFixtureID)
	testassert.NoError(t, err)

	arrived := make(chan struct{}, 1)
	gate := make(chan struct{})
	store.entryHook = func(draft EntryDraft) error {
		if draft.Kind == EntryBackgroundCompletion {
			select {
			case arrived <- struct{}{}:
			default:
			}
			<-gate
		}
		return nil
	}
	delivered := make(chan error, 1)
	go func() {
		delivered <- h.DeliverBackgroundCompletion(context.Background(), session, member.completionID, BackgroundCompletion{ID: jobFixtureID, Label: "job", Content: "durable first"})
	}()
	<-arrived // the admission transaction is parked inside storage, the coordinator mutex held
	select {
	case <-member.done:
		t.Fatalf("the member finished before the completion entry committed")
	default:
	}
	close(gate)
	{
		err := <-delivered
		testassert.NoError(t, err)
	}
	waitMemberDone(t, member)
	completions := storedCompletions(t, store, session)
	testassert.Require(t, len(completions) == 1 && completions[0].OperationID == member.completionID && completions[0].ID == jobFixtureID && completions[0].Content == "durable first", "committed completion = %+v, want the job member's entry", completions)
}

// TestFailedCompletionInsertRetainedBeforeMemberFinish proves the retention
// ordering of a failed completion entry insert: the storage failure is
// retained before the member finish can release a joiner. A controlled
// observer barrier parks the producer after the member's done channel has
// closed, and the public Wait must already return the original storage error
// through that interval.
func TestFailedCompletionInsertRetainedBeforeMemberFinish(t *testing.T) {
	store := emptyStore(t)
	script := newModelScript()
	h, cancel := newCancelableHarness(t, store, modelPrepared(script.model), nil)
	defer cancel()
	session := createSession(t, h)
	c := leaseCoordinator(t, h, session)
	member, err := admitLocked(h, c, memberJob, jobFixtureID)
	testassert.NoError(t, err)

	// The completion entry insert fails before any durable write with a
	// storage-class error.
	store.entryHook = func(draft EntryDraft) error {
		if draft.Kind == EntryBackgroundCompletion {
			return fmt.Errorf("%w: injected storage failure", ErrStorage)
		}
		return nil
	}

	// The barrier parks the producer inside the member finish's Job-scoped
	// invalidation — after done closed — without injecting the failure latch
	// or altering state; only the Job's own invalidation is gated.
	parked := make(chan struct{}, 1)
	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	defer release()
	finished := 0
	h.deps.Observe = func(fact HarnessFact) {
		if fact.Kind != FactInvalidation || fact.JobID != jobFixtureID {
			return
		}
		finished++
		select {
		case parked <- struct{}{}:
		default:
		}
		<-gate
	}

	produced := make(chan error, 1)
	go func() {
		produced <- h.DeliverBackgroundCompletion(context.Background(), session, member.completionID, BackgroundCompletion{ID: jobFixtureID, Label: "job", Content: "job done"})
	}()
	<-parked
	select {
	case <-member.done:
	default:
		t.Fatalf("the member finish invalidation fired before done closed")
	}
	cancel()
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer waitCancel()
	{
		err := h.Wait(waitCtx)
		testassert.Require(t, errors.Is(err, ErrStorage) && strings.Contains(err.Error(), "injected storage failure"), "Wait while the failed delivery is parked after member finish = %v, want the retained storage failure", err)
	}

	release()
	{
		err := <-produced
		testassert.Require(t, errors.Is(err, ErrStorage), "delivery = %v, want the storage class", err)
	}
	c.mu.Lock()
	_, present := c.group.members[member.completionID]
	c.mu.Unlock()
	testassert.Require(t, !present, "the member survived its finish")
	testassert.Equal(t, finished, 1)
}

// TestJobCompletionWaitsForChildSuccessorRetirement proves the recursive
// completion flow: a job completion arriving while the child Operation runs is
// queued, the member-finish tail defers, the post-terminal drain admits the
// completion as the successor Operation, the settlement check defers on the
// installed run until the successor retires, and the parent-facing result
// reaches the parent only afterwards — carrying the successor's own text or
// empty content for a refusal-only successor, never the predecessor's earlier
// text.
func TestJobCompletionWaitsForChildSuccessorRetirement(t *testing.T) {
	refusal := turnDelta("stop", "")
	refusal.RefusalFragment = "no"
	for _, tc := range []struct {
		name      string
		successor modelAttempt
		want      string
	}{
		{"text-bearing successor", modelAttempt{stream: streamOf(turnDelta("stop", "final"))}, "final"},
		{"refusal-only successor", modelAttempt{stream: streamOf(refusal, usageDelta(model.Usage{InputTokens: 2, OutputTokens: 1}))}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := completionChildGraph(completionParentID, false, OperationSuccess, "", "").storage(t)
			addRootSession(t, store, completionParentID)
			script := newModelScript(modelAttempt{stream: streamOf(turnDelta("stop", "earlier", testToolCall("call-1")))}, tc.successor)
			script.gate = make(chan struct{})
			stub := newPrepareStub(modelPrepared(script.model))
			h, cancel := newCancelableHarness(t, store, PreparedExecution{}, stub.prepare)
			defer cancel()
			watch := watchSettlements(store)
			cP := leaseCoordinator(t, h, completionParentID)
			cC := leaseCoordinator(t, h, completionChildID)
			member, err := admitLocked(h, cP, memberSession, completionChildID)
			testassert.NoError(t, err)
			cC.mu.Lock()
			cC.pendingCompletion = &launchInfo{completionID: member.completionID, outputLimit: 1024, report: true}
			cC.mu.Unlock()
			jobMember, err := admitLocked(h, cC, memberJob, jobFixtureID)
			testassert.NoError(t, err)

			{
				_, err := h.Submit(context.Background(), SubmitRequest{
					SessionID:   completionChildID,
					OperationID: "op-1",
					Origin:      InputOriginUser,
					Content:     admissionContent("hello"),
					Mode:        MessageModeRegular,
				})
				testassert.NoError(t, err)
			}
			<-script.arrived // the child run is parked at its model boundary

			{
				err := h.DeliverBackgroundCompletion(context.Background(), completionChildID, jobMember.completionID, BackgroundCompletion{ID: jobFixtureID, Label: "job", Content: "job done"})
				testassert.NoError(t, err)
			}
			waitMemberDone(t, jobMember)
			cC.mu.Lock()
			pending, steering := cC.pendingCompletion != nil, len(cC.steering)
			cC.mu.Unlock()
			testassert.Require(t, pending && steering == 1, "after the job delivery: pending %v steering %d, want the obligation deferred and the completion queued", pending, steering)
			testassert.Require(t, !storedOperationExists(store, completionChildID, jobMember.completionID), "the job completion admitted an operation while the run was active")

			stub.gate = make(chan struct{}) // the drain's admission of the completion will park here
			script.releaseGate()            // op-1 settles quiet success with the completion still queued
			<-stub.arrived                  // the drain is parked in preparation, the retired run still installed
			watch.next()                    // op-1's settlement committed

			// the retired-but-not-drained state: the settlement check defers on the run
			h.childCompletionSettled(cC, "")
			cC.mu.Lock()
			pendingDeferred, runInstalled := cC.pendingCompletion != nil, cC.run != nil
			cC.mu.Unlock()
			testassert.Require(t, pendingDeferred && runInstalled, "deferred check: pending %v run %v, want the obligation held on the installed run", pendingDeferred, runInstalled)
			testassert.Require(t, !storedOperationExists(store, completionParentID, member.completionID), "the parent received the completion before the successor retired")

			close(stub.gate) // the drain admits the completion as the successor operation
			watch.next()     // the successor's settlement committed
			watch.next()     // the parent completion's settlement committed

			{
				rec := settledOperation(t, store, completionParentID, member.completionID)
				testassert.Equal(t, rec.State.Status, OperationSuccess)
			}
			{
				got := deliveredCompletionText(t, store, completionParentID)
				testassert.Require(t, got == tc.want && !strings.Contains(got, "earlier"), "delivered completion = %q, want %q and never the predecessor's earlier text", got, tc.want)
			}
			cC.mu.Lock()
			pendingAfter := cC.pendingCompletion
			cC.mu.Unlock()
			testassert.Require(t, pendingAfter == nil, "the pending obligation survived the completed delivery")
			waitMemberDone(t, member)
		})
	}
}

// TestChildCompletionSettledAbandonment proves the settlement check abandons
// only on a non-empty settled operation identity still current — the failed
// terminal commit — and defers on an empty one while the child runs.
func TestChildCompletionSettledAbandonment(t *testing.T) {
	newRunningChild := func(t *testing.T) (*Harness, *graphStorage, *coordinator, *backgroundMember) {
		t.Helper()
		store := completionChildGraph(completionParentID, true, OperationRunning, "", "hi").storage(t)
		addRootSession(t, store, completionParentID)
		h := newTestHarness(t, store, nil)
		cC := leaseCoordinator(t, h, completionChildID)
		cP := leaseCoordinator(t, h, completionParentID)
		member, err := admitLocked(h, cP, memberSession, completionChildID)
		testassert.NoError(t, err)
		cC.mu.Lock()
		cC.pendingCompletion = &launchInfo{completionID: member.completionID, outputLimit: 1024, report: true}
		cC.mu.Unlock()
		return h, store, cC, member
	}

	t.Run("abandons on the failed settlement identity", func(t *testing.T) {
		h, store, cC, member := newRunningChild(t)
		h.childCompletionSettled(cC, childFixtureOp)
		waitMemberDone(t, member)
		cC.mu.Lock()
		pending := cC.pendingCompletion
		cC.mu.Unlock()
		testassert.Require(t, pending == nil, "the abandoned obligation survived")
		{
			n := storedEntryCount(store, completionParentID)
			testassert.Equal(t, n, 0)
		}
	})

	t.Run("defers on an empty settled identity", func(t *testing.T) {
		h, _, cC, member := newRunningChild(t)
		h.childCompletionSettled(cC, "")
		select {
		case <-member.done:
			t.Fatalf("the deferred obligation finished the member")
		default:
		}
		cC.mu.Lock()
		pending := cC.pendingCompletion != nil
		cC.mu.Unlock()
		testassert.Require(t, pending, "the deferred obligation was taken")
	})
}

// TestChildCompletionSettledWaitsForBuffers proves the quiet predicate's FIFO
// half: a terminal child that still holds a steering or queued item is not
// settled, and its obligation delivers only after both buffers are empty.
func TestChildCompletionSettledWaitsForBuffers(t *testing.T) {
	for _, name := range []string{"steering", "queued"} {
		t.Run(name, func(t *testing.T) {
			store := completionChildGraph(completionParentID, false, OperationSuccess, "", "child text").storage(t)
			addRootSession(t, store, completionParentID)
			script := newModelScript()
			h, cancel := newCancelableHarness(t, store, modelPrepared(script.model), nil)
			defer cancel()
			watch := watchSettlements(store)
			cP := leaseCoordinator(t, h, completionParentID)
			cC := leaseCoordinator(t, h, completionChildID)
			member, err := admitLocked(h, cP, memberSession, completionChildID)
			testassert.NoError(t, err)
			cC.mu.Lock()
			cC.pendingCompletion = &launchInfo{completionID: member.completionID, label: "child", outputLimit: 1024, report: true}
			item := &pendingMessage{operationID: "op-2", origin: InputOriginUser, content: admissionContent("later")}
			if name == "steering" {
				cC.steering = append(cC.steering, item)
			} else {
				cC.queued = append(cC.queued, item)
			}
			cC.mu.Unlock()

			h.childCompletionSettled(cC, "")
			select {
			case <-member.done:
				t.Fatalf("the buffered child settled its member")
			default:
			}
			cC.mu.Lock()
			pending := cC.pendingCompletion != nil
			cC.mu.Unlock()
			testassert.Require(t, pending, "the buffered child's obligation was taken")

			cC.mu.Lock()
			cC.steering, cC.queued = nil, nil // the drain consumed the item
			cC.mu.Unlock()
			h.childCompletionSettled(cC, "")
			waitMemberDone(t, member)
			watch.next() // the parent completion's own Operation settles
			completions := storedCompletions(t, store, completionParentID)
			testassert.Require(t, len(completions) == 1 && completions[0].Label == "child" && completions[0].Content == "child text", "committed completion = %+v, want the quiet child's report", completions)
		})
	}
}

// TestChildCompletionRendersParentFacingText proves the rendered report
// content per settlement status: the joined text of the Session's last
// assistant entry on success, the settlement detail followed by a newline and
// that text when the latest settlement failed or was interrupted, and the
// detail or text alone when the other is empty.
func TestChildCompletionRendersParentFacingText(t *testing.T) {
	// failureAfterEarlier extends the successful single-Operation fixture
	// with a later failed Operation that carries no assistant text.
	failureAfterEarlier := func(parentID string) *testGraph {
		graph := completionChildGraph(parentID, false, OperationSuccess, "", "earlier")
		stamped := testTime
		second := validOperationRecord()
		second.Admission.SessionID = completionChildID
		second.Admission.OperationID = "child-op-2"
		second.Admission.AdmittedEntry = EntryRef{SessionID: completionChildID, EntryID: hexID(4)}
		second.State.Status = OperationFailure
		second.State.SettledAt = &stamped
		second.State.Terminal = &OperationTerminal{SettlementEntry: EntryRef{SessionID: completionChildID, EntryID: hexID(6)}, Detail: "boom"}
		input := validInputEntry("child-op-2")
		input.SessionID = completionChildID
		input.EntryID = hexID(4)
		settlement := validSettlementEntry()
		settlement.SessionID = completionChildID
		settlement.EntryID = hexID(6)
		settlement.OperationID = "child-op-2"
		settlement.Status = OperationFailure
		settlement.Detail = "boom"
		graph.ops = append(graph.ops, second)
		graph.entries = append(graph.entries,
			testEntry{env: Entry{SessionID: completionChildID, ID: hexID(4), OperationID: "child-op-2", Kind: EntryInput, Sequence: 4, CommittedAt: testTime}, input: &input},
			testEntry{env: Entry{SessionID: completionChildID, ID: hexID(6), OperationID: "child-op-2", Kind: EntryOperationSettlement, Sequence: 5, CommittedAt: testTime}, settlement: &settlement},
		)
		return graph
	}
	cases := []struct {
		name          string
		status        OperationState
		detail        string
		assistantText string
		want          string
		graph         func(parentID string) *testGraph
	}{
		{"success assistant text", OperationSuccess, "", "done", "done", nil},
		{"empty success", OperationSuccess, "", "", "", nil},
		{"interruption detail", OperationInterruption, "stopped", "", "stopped", nil},
		{"interruption detail and text", OperationInterruption, "stopped", "halted", "stopped\nhalted", nil},
		{"failure detail and text", OperationFailure, "boom", "ignored", "boom\nignored", nil},
		{"failure after an earlier Operation's text", OperationFailure, "boom", "", "boom\nearlier", failureAfterEarlier},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			graph := completionChildGraph(completionParentID, false, tc.status, tc.detail, tc.assistantText)
			if tc.graph != nil {
				graph = tc.graph(completionParentID)
			}
			store := graph.storage(t)
			addRootSession(t, store, completionParentID)
			script := newModelScript()
			h, cancel := newCancelableHarness(t, store, modelPrepared(script.model), nil)
			defer cancel()
			watch := watchSettlements(store)
			cC := leaseCoordinator(t, h, completionChildID)
			cP := leaseCoordinator(t, h, completionParentID)
			member, err := admitLocked(h, cP, memberSession, completionChildID)
			testassert.NoError(t, err)
			cC.mu.Lock()
			cC.pendingCompletion = &launchInfo{completionID: member.completionID, label: "child", outputLimit: 1024, report: true}
			cC.mu.Unlock()

			h.childCompletionSettled(cC, "")
			waitMemberDone(t, member)
			watch.next() // the parent completion's settlement committed
			{
				rec := settledOperation(t, store, completionParentID, member.completionID)
				testassert.Equal(t, rec.State.Status, OperationSuccess)
			}
			{
				completions := storedCompletions(t, store, completionParentID)
				testassert.Require(t, len(completions) == 1, "committed completions = %+v, want one", completions)
				testassert.Equal(t, completions[0].Content, tc.want)
				testassert.Require(t, completions[0].ID == completionChildID && completions[0].Label == "child", "completion identity/label = %q/%q, want the child and its start label", completions[0].ID, completions[0].Label)
			}
			cC.mu.Lock()
			pending := cC.pendingCompletion
			cC.mu.Unlock()
			testassert.Require(t, pending == nil, "the delivered obligation survived")
		})
	}
}

// TestChildCompletionTruncatesAtOutputLimit proves the rendered report content
// is capped at the requested limit in UTF-8 bytes, retaining the longest
// complete-character prefix that fits the trailing marker.
func TestChildCompletionTruncatesAtOutputLimit(t *testing.T) {
	text := strings.Repeat("é", 700) // 1400 UTF-8 bytes
	cases := []struct {
		name  string
		limit int
		body  string
	}{
		{"even byte boundary", 1000, strings.Repeat("é", 494) + "\n[truncated]"},
		{"backed off to a complete character", 999, strings.Repeat("é", 493) + "\n[truncated]"},
		{"under the bound", 10000, text},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := completionChildGraph(completionParentID, false, OperationSuccess, "", text).storage(t)
			addRootSession(t, store, completionParentID)
			script := newModelScript()
			h, cancel := newCancelableHarness(t, store, modelPrepared(script.model), nil)
			defer cancel()
			watch := watchSettlements(store)
			cC := leaseCoordinator(t, h, completionChildID)
			cP := leaseCoordinator(t, h, completionParentID)
			member, err := admitLocked(h, cP, memberSession, completionChildID)
			testassert.NoError(t, err)
			cC.mu.Lock()
			cC.pendingCompletion = &launchInfo{completionID: member.completionID, label: "child", outputLimit: tc.limit, report: true}
			cC.mu.Unlock()

			h.childCompletionSettled(cC, "")
			waitMemberDone(t, member)
			watch.next()
			completions := storedCompletions(t, store, completionParentID)
			testassert.Equal(t, len(completions), 1)
			{
				got := completions[0].Content
				testassert.Equal(t, got, tc.body)
			}
			testassert.Require(t, len(completions[0].Content) <= tc.limit, "truncated report exceeds the body limit: %d > %d", len(completions[0].Content), tc.limit)
		})
	}
}

// TestChildCompletionWholeReportBound proves the whole-content bound applies in
// addition to the requested body limit: the marker counts against the bound,
// and a zero limit keeps the 1 MiB bound.
func TestChildCompletionWholeReportBound(t *testing.T) {
	store := completionChildGraph(completionParentID, false, OperationSuccess, "", strings.Repeat("x", maxCompletionReportBytes+100)).storage(t)
	graph, err := validateFixture(t, store, completionChildID)
	testassert.NoError(t, err)

	zero := childCompletionContent(graph, 0)
	testassert.Require(t, len(zero) <= maxCompletionReportBytes, "zero-limit report = %d bytes, want at most %d", len(zero), maxCompletionReportBytes)
	testassert.Require(t, strings.HasSuffix(zero, "\n[truncated]"), "zero-limit report does not carry the truncation marker")
	testassert.Equal(t, len(zero), maxCompletionReportBytes)
}

// TestShutdownContendedRetirementDiscardsBuffers proves the shutdown case of the
// completion owner: when shutdown cancels the drain reservation while another
// holder contends it, the retiring run discards both FIFOs itself, so the
// quiet settlement notification still delivers the Session's own report while
// the discarded buffered report never becomes a signal and Wait joins only
// after the contended holder releases.
func TestShutdownContendedRetirementDiscardsBuffers(t *testing.T) {
	store := emptyStore(t)
	script := newModelScript()
	script.gate = make(chan struct{})
	h, cancel := newCancelableHarness(t, store, PreparedExecution{}, func(context.Context, PreparationRequest) (PreparedExecution, error) {
		return modelPrepared(script.model), nil
	})
	defer cancel()
	root := createSession(t, h)
	res, err := h.LaunchChildSession(context.Background(), launchRequestFor(root))
	testassert.NoError(t, err)
	child := res.ChildSessionID
	childC := leaseCoordinator(t, h, child)

	jobMember, err := admitLocked(h, childC, memberJob, jobFixtureID)
	testassert.NoError(t, err)
	{
		err := h.DeliverBackgroundCompletion(context.Background(), child, jobMember.completionID, BackgroundCompletion{ID: jobFixtureID, Label: "job", Content: "discarded report"})
		testassert.NoError(t, err)
	}
	waitMemberDone(t, jobMember) // the handoff buffers the report under the running child
	childC.mu.Lock()
	buffered := len(childC.steering)
	childC.mu.Unlock()
	testassert.Equal(t, buffered, 1)

	held, err := h.reserve(context.Background(), childC) // the contended reservation the drain must not take
	testassert.NoError(t, err)
	defer held()
	cancel()             // shutdown: the draining acquisition now sees contention and the dead context
	script.releaseGate() // the child's parked execution finishes and retires
	childC.mu.Lock()
	run := childC.run
	childC.mu.Unlock()
	if run != nil {
		select {
		case <-run.done:
		case <-time.After(5 * time.Second):
			t.Fatal("the retiring run did not converge")
		}
	}

	waited := make(chan error, 1)
	go func() { waited <- h.Wait(context.Background()) }()
	select {
	case err := <-waited:
		t.Fatalf("Wait returned before the contended reservation released: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	held()
	select {
	case err := <-waited:
		testassert.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Wait did not join after the contended reservation released")
	}

	// The retired run discarded both FIFOs, so its quiet notification tried to
	// settle the child's own report against the closing Harness; the report is
	// refused exactly as a message is and never becomes a record, and the
	// discarded buffered report never reappeared.
	childC.mu.Lock()
	discarded := len(childC.steering) + len(childC.queued)
	childC.mu.Unlock()
	testassert.Equal(t, discarded, 0)
	testassert.Require(t, len(storedCompletions(t, store, child)) == 0, "discarded report completions = %+v, want none", storedCompletions(t, store, child))
	testassert.Require(t, len(storedCompletions(t, store, root)) == 0, "root completions = %+v, want the closing Harness to drop the child's report", storedCompletions(t, store, root))
}

// TestBackgroundCompletionOrderAfterQueuedInput proves the reservation order:
// a queued input submitted before the completion keeps its place even while
// the finishing Operation's settlement holds the admission reservation, so the
// completion's Operation is admitted only after the queued input's Operation
// settles.
func TestBackgroundCompletionOrderAfterQueuedInput(t *testing.T) {
	store := emptyStore(t)
	script := newModelScript()
	script.gate = make(chan struct{})
	settled := make(chan struct{}, 1)
	settlementGate := make(chan struct{})
	h, cancel := newCancelableHarness(t, store, modelPrepared(script.model), nil)
	h.deps.Observe = func(fact HarnessFact) {
		if fact.Kind != FactOperationSettled || fact.OperationID != "op-1" {
			return
		}
		select {
		case settled <- struct{}{}:
		default:
		}
		<-settlementGate
	}
	defer cancel()
	session := createSession(t, h)
	c := leaseCoordinator(t, h, session)
	member, err := admitLocked(h, c, memberSession, completionChildID)
	testassert.NoError(t, err)
	{
		_, err := submitText(t, h, session, "op-1", MessageModeRegular, "hello")
		testassert.NoError(t, err)
	}
	<-script.arrived // op-1 is parked at its model boundary
	{
		_, err := submitText(t, h, session, "op-2", MessageModeQueued, "later")
		testassert.NoError(t, err)
	}

	// Release op-1: its terminal settlement commits and parks in the observer
	// while the finishing Operation still holds the admission reservation.
	script.releaseGate()
	<-settled

	delivered := make(chan error, 1)
	go func() {
		delivered <- h.DeliverBackgroundCompletion(context.Background(), session, member.completionID, BackgroundCompletion{ID: completionChildID, Label: "child", Content: "completion"})
	}()
	// A delivery that takes the reservation cannot return while the finishing
	// Operation holds it; one that bypasses the reservation enqueues
	// immediately.
	enqueuedBeforeSettlement := false
	select {
	case err := <-delivered:
		testassert.NoError(t, err)
		enqueuedBeforeSettlement = true
	case <-time.After(200 * time.Millisecond):
	}
	close(settlementGate)
	if !enqueuedBeforeSettlement {
		{
			err := <-delivered
			testassert.NoError(t, err)
		}
	}
	awaitOperationTerminal(t, store, session, "op-2", OperationSuccess)
	awaitOperationTerminal(t, store, session, member.completionID, OperationSuccess)
	awaitHarnessQuiet(t, h, session)

	graph, err := validateFixture(t, store, session)
	testassert.NoError(t, err)
	queued, ok := graph.Operation("op-2")
	testassert.Require(t, ok && queued.State.SettledAt != nil, "queued input operation = %+v, want a settled Operation", queued.State)
	completion, ok := graph.Operation(member.completionID)
	testassert.Require(t, ok, "the completion admitted no Operation")
	testassert.Require(t, !completion.Admission.AdmittedAt.Before(*queued.State.SettledAt), "the completion was admitted at %s, before the queued input's Operation settled at %s", completion.Admission.AdmittedAt, *queued.State.SettledAt)
}

// TestBackgroundCompletionDroppedWhileClosing proves the shutdown rule: a
// completion delivered once the harness is closing is dropped — nothing is
// recorded — and its member finishes.
func TestBackgroundCompletionDroppedWhileClosing(t *testing.T) {
	store := emptyStore(t)
	h, cancel := newCancelableHarness(t, store, PreparedExecution{}, nil)
	defer cancel()
	session := createSession(t, h)
	c := leaseCoordinator(t, h, session)
	member, err := admitLocked(h, c, memberSession, completionChildID)
	testassert.NoError(t, err)

	cancel() // the harness is closing
	_ = h.DeliverBackgroundCompletion(context.Background(), session, member.completionID, BackgroundCompletion{ID: completionChildID, Label: "child", Content: "late report"})
	waitMemberDone(t, member)
	testassert.Require(t, storedEntryCount(store, session) == 0, "the closing harness recorded %d entries, want the completion dropped", storedEntryCount(store, session))
	testassert.Require(t, !storedOperationExists(store, session, member.completionID), "the closing harness admitted the completion's Operation")
	c.mu.Lock()
	live := liveBackground(c)
	c.mu.Unlock()
	testassert.Require(t, !live, "the dropped completion left its member live")
}
