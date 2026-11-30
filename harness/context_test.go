package harness

import (
	"context"
	"reflect"
	"testing"

	"github.com/Syntheresis/melta/internal/testassert"
	"github.com/Syntheresis/melta/model"
)

// newProjectionFixture validates the fixture graph into a live coordinator so
// the context source projects from the landed validated view.
func newProjectionFixture(t *testing.T, fixture *testGraph) (*Harness, *coordinator) {
	t.Helper()
	h := newTestHarness(t, fixture.storage(t), nil)
	c := leaseCoordinator(t, h, testSessionID)
	return h, c
}

// projectionAssistant returns one assistant fixture entry with the given
// identity and text.
func projectionAssistant(entryID, text string, sequence int64) testEntry {
	v := validAssistantEntry(testOpID)
	v.EntryID = entryID
	v.Content = []model.ContentPart{{Kind: model.PartText, Text: text}}
	return testEntry{
		env:       Entry{SessionID: testSessionID, ID: entryID, OperationID: testOpID, Kind: EntryAssistant, Sequence: sequence, CommittedAt: testTime},
		assistant: &v,
	}
}

// projectionCompaction returns one compaction fixture entry with the given
// identity, boundary, and sequence.
func projectionCompaction(entryID, boundaryID string, sequence int64) testEntry {
	v := validCompactionEntry(testOpID)
	v.EntryID = entryID
	v.Facts[0].RequestID = "maintenance-" + entryID
	v.BoundaryEntryID = boundaryID
	return testEntry{
		env:        Entry{SessionID: testSessionID, ID: entryID, OperationID: testOpID, Kind: EntryCompaction, Sequence: sequence, CommittedAt: testTime},
		compaction: &v,
	}
}

// setSummaryMessage rewrites one fixture compaction's checkpoint message to
// the given summary text and producing source.
func setSummaryMessage(v *contextCheckpointEntry, summary string, source model.ModelRef) {
	v.Messages = []model.Message{{
		Role:    model.RoleAssistant,
		Source:  source,
		Content: []model.ContentPart{{Kind: model.PartText, Text: "[Previous conversation summary]\n\n" + summary + "\n\n[End of summary. Continue from here.]"}},
	}}
}

// projectionFollowUp returns one settled follow-up message Operation and its
// admitted input entry with the given identities and text — the split
// Operation shape every later delivered input takes, so fixture graphs keep
// the one admitted input per message Operation rule.
func projectionFollowUp(entryID, operationID, text, settlementID string, sequence, settlementSequence int64) (testEntry, testEntry, OperationRecord) {
	input := validInputEntry(operationID)
	input.EntryID = entryID
	input.Content = []model.ContentPart{{Kind: model.PartText, Text: text}}
	stamped := testTime
	settlement := validSettlementEntry()
	settlement.EntryID = settlementID
	settlement.OperationID = operationID
	settlement.Status = OperationSuccess
	op := validOperationRecord()
	op.Admission.OperationID = operationID
	op.Admission.AdmittedEntry = EntryRef{SessionID: testSessionID, EntryID: entryID}
	op.State.Status = OperationSuccess
	op.State.SettledAt = &stamped
	op.State.Terminal = &OperationTerminal{SettlementEntry: EntryRef{SessionID: testSessionID, EntryID: settlementID}}
	return testEntry{
			env:   Entry{SessionID: testSessionID, ID: entryID, OperationID: operationID, Kind: EntryInput, Sequence: sequence, CommittedAt: testTime},
			input: &input,
		}, testEntry{
			env:        Entry{SessionID: testSessionID, ID: settlementID, OperationID: operationID, Kind: EntryOperationSettlement, Sequence: settlementSequence, CommittedAt: testTime},
			settlement: &settlement,
		}, op
}

// projectionMessages calls the context source once and returns its messages.
// The first-request projection shape: these fixtures carry no steering, so no
// boundary token is ever returned.
func projectionMessages(t *testing.T, h *Harness, c *coordinator) []model.Message {
	t.Helper()
	msgs, err := fixtureProjection(h, c)(context.Background())
	testassert.NoError(t, err)
	return msgs
}

// wantSummaryMessage returns the one summary message the projection must
// carry for the given compaction payload.
func wantSummaryMessage(t *testing.T, compaction contextCheckpointEntry) model.Message {
	t.Helper()
	testassert.Require(t, len(compaction.Messages) == 1, "fixture compaction carries %d messages, want the one summary message", len(compaction.Messages))
	return compaction.Messages[0]
}

// assertProjectionEqual compares the projected messages against the expected
// list by value: the all-exported struct and the exact expected slice carry
// the complete assertion, including the absence of any second summary.
func assertProjectionEqual(t *testing.T, got, want []model.Message) {
	t.Helper()
	testassert.Require(t, reflect.DeepEqual(got, want), "projected messages = %+v, want %+v", got, want)
}

// TestRequestSourceSummarizedProjection proves the summarized projection: with
// the Session register's CheckpointEntryID set, the projected messages are
// exactly the system message, one summary message carrying the payload's
// verbatim framing and model identity, and the post-boundary entries in
// sequence order — nothing at or before the boundary projects.
func TestRequestSourceSummarizedProjection(t *testing.T) {
	fixture := validTestGraph()
	fixture.entries = append(fixture.entries, projectionCompaction(hexID(3), hexID(2), 3))
	followInput, followSettlement, followOp := projectionFollowUp(hexID(4), "op-2", "second", hexID(6), 4, 6)
	later := projectionAssistant(hexID(5), "later", 5)
	later.env.OperationID = "op-2"
	later.assistant.OperationID = "op-2"
	fixture.entries = append(fixture.entries, followInput, later, followSettlement)
	fixture.ops = append(fixture.ops, followOp)
	fixture.session.State.CheckpointEntryID = hexID(3)
	h, c := newProjectionFixture(t, fixture)

	got := projectionMessages(t, h, c)
	want := []model.Message{
		mustSystemMessage(t, "system"),
		wantSummaryMessage(t, *fixture.entries[2].compaction),
		mustInputMessage(t, "second"),
		mustAssistantMessage(t, "later"),
	}
	assertProjectionEqual(t, got, want)
}

// TestRequestSourceUncompactedProjectionGolden proves the empty-field
// projection is byte-identical to the pre-change behavior: the full history
// projects and the committed compaction entry (present in the graph, unnamed
// by the register) still projects no message.
func TestRequestSourceUncompactedProjectionGolden(t *testing.T) {
	fixture := validTestGraph()
	fixture.entries = append(fixture.entries, projectionCompaction(hexID(3), hexID(2), 3))
	h, c := newProjectionFixture(t, fixture)

	got := projectionMessages(t, h, c)
	want := []model.Message{
		mustSystemMessage(t, "system"),
		mustInputMessage(t, "hello"),
		mustAssistantMessage(t, "hi"),
	}
	assertProjectionEqual(t, got, want)
}

// TestRequestSourceTwoSequentialCompactions proves two sequential compaction
// entries: only the register-named entry's summary projects — the earlier
// compaction entry produces no second summary — and the entries after the
// named boundary alone project.
func TestRequestSourceTwoSequentialCompactions(t *testing.T) {
	fixture := validTestGraph()
	fixture.entries = append(fixture.entries, projectionCompaction(hexID(3), hexID(2), 3))
	secondInput, secondSettlement, secondOp := projectionFollowUp(hexID(4), "op-2", "second", hexID(7), 4, 7)
	fixture.entries = append(fixture.entries, secondInput, projectionCompaction(hexID(5), hexID(4), 5))
	thirdInput, thirdSettlement, thirdOp := projectionFollowUp(hexID(6), "op-3", "third", hexID(8), 6, 8)
	fixture.entries = append(fixture.entries, thirdInput, thirdSettlement, secondSettlement)
	fixture.ops = append(fixture.ops, secondOp, thirdOp)
	fixture.session.State.CheckpointEntryID = hexID(5)
	second := *fixture.entries[4].compaction
	setSummaryMessage(&second, "Second summary.", model.ModelRef{Provider: "other", Model: "sum-2"})
	fixture.entries[4].compaction = &second
	h, c := newProjectionFixture(t, fixture)

	got := projectionMessages(t, h, c)
	want := []model.Message{
		mustSystemMessage(t, "system"),
		wantSummaryMessage(t, second),
		mustInputMessage(t, "third"),
	}
	assertProjectionEqual(t, got, want)
}

// projectionCompletion appends one terminal background_completion Operation
// owning one completion entry at the given sequence and returns the completion
// entry plus its settlement entry, so the caller places both in sequence order.
func projectionCompletion(fixture *testGraph, entryID string, sequence int64, settlementID string, settlementSequence int64) (testEntry, testEntry) {
	op := validOperationRecord()
	op.Admission.OperationID = "op-completion"
	op.Admission.RequestKind = RequestKindBackgroundCompletion
	op.Admission.AdmittedEntry = EntryRef{}
	stamped := testTime
	op.State.Status = OperationSuccess
	op.State.SettledAt = &stamped
	op.State.Terminal = &OperationTerminal{SettlementEntry: EntryRef{SessionID: testSessionID, EntryID: settlementID}}
	settlement := validSettlementEntry()
	settlement.EntryID = settlementID
	settlement.OperationID = "op-completion"
	completion := validBackgroundCompletionEntry("op-completion")
	completion.EntryID = entryID
	fixture.ops = append(fixture.ops, op)
	return testEntry{
			env:                  Entry{SessionID: testSessionID, ID: entryID, OperationID: "op-completion", Kind: EntryBackgroundCompletion, Sequence: sequence, CommittedAt: testTime},
			backgroundCompletion: &completion,
		}, testEntry{
			env:        Entry{SessionID: testSessionID, ID: settlementID, OperationID: "op-completion", Kind: EntryOperationSettlement, Sequence: settlementSequence, CommittedAt: testTime},
			settlement: &settlement,
		}
}

// TestRequestSourceProjectsEntriesAfterTheBoundary proves the frozen-boundary
// projection rule: the named compaction entry's summary projects, then exactly
// the entries after the sequence of the boundary entry its payload records —
// an entry committed between the boundary target and the compaction entry
// still projects — and a compaction-kind boundary target hides every message
// kind, leaving the summary alone.
func TestRequestSourceProjectsEntriesAfterTheBoundary(t *testing.T) {
	t.Run("the entry between the boundary target and the compaction projects", func(t *testing.T) {
		fixture := validTestGraph()
		completion, completionSettlement := projectionCompletion(fixture, hexID(3), 3, hexID(5), 5)
		fixture.entries = append(fixture.entries, completion, projectionCompaction(hexID(4), hexID(2), 4), completionSettlement)
		laterInput, laterSettlement, laterOp := projectionFollowUp(hexID(6), "op-2", "later", hexID(7), 6, 7)
		fixture.entries = append(fixture.entries, laterInput, laterSettlement)
		fixture.ops = append(fixture.ops, laterOp)
		fixture.session.State.CheckpointEntryID = hexID(4)
		h, c := newProjectionFixture(t, fixture)

		got := projectionMessages(t, h, c)
		want := []model.Message{
			mustSystemMessage(t, "system"),
			wantSummaryMessage(t, *fixture.entries[3].compaction),
			mustInputMessage(t, backgroundCompletionText(BackgroundCompletion{ID: otherSession(), Label: "child", Content: "Task completed."})),
			mustInputMessage(t, "later"),
		}
		assertProjectionEqual(t, got, want)
	})

	t.Run("a compaction-kind boundary target projects only the summary", func(t *testing.T) {
		fixture := validTestGraph()
		fixture.entries = append(fixture.entries,
			projectionCompaction(hexID(3), hexID(2), 3),
			projectionCompaction(hexID(4), hexID(3), 4),
		)
		fixture.session.State.CheckpointEntryID = hexID(4)
		second := *fixture.entries[3].compaction
		setSummaryMessage(&second, "Second summary.", model.ModelRef{Provider: "other", Model: "sum-2"})
		fixture.entries[3].compaction = &second
		h, c := newProjectionFixture(t, fixture)

		got := projectionMessages(t, h, c)
		want := []model.Message{
			mustSystemMessage(t, "system"),
			wantSummaryMessage(t, second),
		}
		assertProjectionEqual(t, got, want)
	})
}

// mustSystemMessage builds the expected system message for the text.
func mustSystemMessage(t *testing.T, text string) model.Message {
	t.Helper()
	msg, err := model.NewMessage(model.Message{
		Role:    model.RoleSystem,
		Content: []model.ContentPart{{Kind: model.PartText, Text: text}},
	})
	testassert.NoError(t, err)
	return msg
}

// mustInputMessage builds the expected user message for the input text.
func mustInputMessage(t *testing.T, text string) model.Message {
	t.Helper()
	msg, err := model.NewMessage(model.Message{
		Role:    model.RoleUser,
		Content: []model.ContentPart{{Kind: model.PartText, Text: text}},
	})
	testassert.NoError(t, err)
	return msg
}

// mustAssistantMessage builds the expected assistant message for the text.
func mustAssistantMessage(t *testing.T, text string) model.Message {
	t.Helper()
	msg, err := model.NewMessage(model.Message{
		Role:    model.RoleAssistant,
		Source:  testModelRef(),
		Content: []model.ContentPart{{Kind: model.PartText, Text: text}},
	})
	testassert.NoError(t, err)
	return msg
}

// TestRequestViewSeedsFromInitialToolNames proves the first advertisement is
// the preparation-selected starting visibility, not the full captured
// catalog: nil keeps the Harness all-tools default, present-empty advertises
// nothing, and a reordered selection preserves its order.
func TestRequestViewSeedsFromInitialToolNames(t *testing.T) {
	other := testToolDefinition()
	other.Name = "other"
	base := testCapture()
	base.Tools = append(base.Tools, other)
	for _, row := range []struct {
		name  string
		input []string
		want  []string
	}{
		{"nil default", nil, []string{"echo", "other"}},
		{"empty", []string{}, nil},
		{"reordered", []string{"other", "echo"}, []string{"other", "echo"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			capture := base
			capture.InitialToolNames = row.input
			view := newRequestView(capture, "", "", nil)
			if err := view.captureStage(InvocationExecution{}); err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, definition := range view.tools {
				got = append(got, definition.Name)
			}
			if len(got) != len(row.want) {
				t.Fatalf("effective tools = %v, want %v", got, row.want)
			}
			for i := range got {
				if got[i] != row.want[i] {
					t.Fatalf("effective tools = %v, want %v", got, row.want)
				}
			}
			names := fixtureDefinitionNames(view.evidenceFor().Tools)
			if len(names) != len(row.want) {
				t.Fatalf("evidence names = %v, want %v", names, row.want)
			}
			for i := range names {
				if names[i] != row.want[i] {
					t.Fatalf("evidence names = %v, want %v", names, row.want)
				}
			}
		})
	}
}
