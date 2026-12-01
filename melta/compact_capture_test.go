package melta

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Syntheresis/melta/extension"
	"github.com/Syntheresis/melta/harness"
	"github.com/Syntheresis/melta/internal/catalog"
	"github.com/Syntheresis/melta/internal/config"
	"github.com/Syntheresis/melta/internal/testassert"
	"github.com/Syntheresis/melta/model"
)

// retainedSummarizerPrompt is the compact built-in's retained summarizer
// prompt, pinned here as an independent literal of the resolved compact
// configuration.
const retainedSummarizerPrompt = `You are summarizing a coding agent conversation so the agent can continue working with reduced context. Your summary must preserve everything the agent needs to continue without re-reading files or re-asking the user.

Produce a summary with these sections:

## Goal
What the user asked for, in their words. Include exact quotes of key instructions.

## Files
Which files were read, created, or modified. For modified files: what changed and why.

## Current state
What has been done so far. What works, what doesn't.

## Unfinished work
Tasks started but not completed. Errors not yet resolved. Things the agent said it would do next.

## Decisions
Choices the user made or confirmed. Constraints they stated. Things they rejected.

Be specific — include file paths, function names, error messages, line numbers. Do not generalize. If the user said "don't use React," write that exactly, not "user has framework preferences."`

// Compaction-capture fixtures: the concrete preparation must populate the
// capture's conversation window, output reserve and compact configuration
// from one revision, with the compact selection falling back to the
// conversation model when the compact type's model does not resolve.

// compactPrepConfigDocument is the compaction-capture fixture document: the
// baseline conversation model beside the referenced keyed provider and one
// provider whose credential stays absent, both pointed at the given endpoint.
// Every model carries its own captured-price fixture rate.
func compactPrepConfigDocument(endpoint string) string {
	return `{"model":"prov/m","providers":{"prov":` + nominalProvMember(endpoint, "PREP_COMPACT_KEY",
		`{"m":{"name":"M","context_window":4096,"cost":{"input":1.5,"output":3,"cache_read":0.5,"cache_write":0.25}},`+
			`"m2":{"name":"M2","context_window":2048,"max_output_tokens":1000,"cost":{"input":0.5,"output":1,"cache_read":0.125,"cache_write":0.0625}},`+
			`"mzero":{"name":"MZ","context_window":0,"max_output_tokens":500,"cost":{"input":0.25}}}`) +
		`,"p2":` + nominalProvMember(endpoint, "PREP_COMPACT_ABSENT_KEY",
		`{"m3":{"name":"M3","context_window":1024,"max_output_tokens":200,"cost":{"input":7}}}`) + `},"sessions":{}}`
}

// compactAgentsDocument is the preparation agents document: one "solo"
// definition on the conversation model with the fixture tool.
const compactAgentsDocument = `{"solo":{"model":"prov/m","system_prompt":"simple","tools":["echo"]}}`

func agentsWithCompact(overlay string) string {
	return strings.TrimSuffix(compactAgentsDocument, "}") + ",\n  \"compact\": " + overlay + "}"
}

// compactPrepConfigDocumentWith appends one top-level compaction section to
// the compact fixture document.
func compactPrepConfigDocumentWith(endpoint, compaction string) string {
	return strings.TrimSuffix(compactPrepConfigDocument(endpoint), "}") + `,"compaction":` + compaction + `}`
}

// compactPrep wires one concrete preparation over the compact fixture
// documents, publishes the configuration once, and returns that publication's
// own snapshot+credential capture with the preparation bound to it.
func compactPrep(t *testing.T, agentsDoc, endpoint string) (configurationCapture, *preparation) {
	t.Helper()
	return compactPrepWith(t, agentsDoc, compactPrepConfigDocument(endpoint), endpoint)
}

// compactPrepWith publishes the exact config document together with the
// agents document and returns that publication's own capture.
func compactPrepWith(t *testing.T, agentsDoc, configDoc, endpoint string) (configurationCapture, *preparation) {
	t.Helper()
	sh := newServiceHarness(t)
	t.Setenv("PREP_COMPACT_KEY", "compact-secret")
	t.Setenv("PREP_COMPACT_ABSENT_KEY", "")
	writeServiceFile(t, sh.configPath, configDoc)
	writeAgentDefinitions(t, sh.configPath, agentsDoc)
	enableFixturePlugin(t, sh.configPath, "compacttools")
	owner, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	svc := sh.preparedService(owner, compactToolsPlugin(), fixtureAgentPlugin())
	captured, err := svc.publish(context.Background())
	testassert.NoError(t, err)
	return captured, newPreparation(svc, sh.locations(), "", nil, nil, newArtifactIntervals(), nil)
}

// compactToolsPlugin registers the fixture's noop tools through the
// activation API.
func compactToolsPlugin() extension.Extension {
	return testNative("compacttools", func(_ context.Context, api extension.API) (func(context.Context) error, error) {
		for _, id := range []string{"echo", "read"} {
			if _, err := api.RegisterTool(testDescribeTool(id), testRegisteredTool, nil); err != nil {
				return nil, err
			}
		}
		return nil, nil
	})
}

func compactPrepRequest() harness.PreparationRequest {
	return harness.PreparationRequest{
		Session: harness.PreparationSession{
			Identity:       harness.SessionIdentity{SessionID: "000000000000000000000000000000aa", Workspace: "/tmp/compact-ws", CreatedAt: time.Now()},
			ExtensionState: agentState("solo"),
		},
		RequestKind: harness.RequestKindMessage,
	}
}

// compactPrepSelection builds one preparation selection over the published
// capture: the baseline candidate, the included strategy, the retained
// activation capture and the frozen credential set.
func compactPrepSelection(t *testing.T, captured configurationCapture, agentName string) selection {
	t.Helper()
	_ = agentName
	snapshot := captured.snapshot
	candidate := extension.AdmissionCandidate{Model: snapshot.baselineModel}
	candidate.Strategy.ID = harness.IncludedStrategyID
	native := snapshot.native.capture()
	if native == nil {
		t.Fatal("activation capture failed")
	}
	t.Cleanup(func() { _ = native.release() })
	var catalog []model.ToolDefinition
	for _, item := range standardToolDeclarations() {
		catalog = append(catalog, item.definition)
	}
	return selection{
		candidate:   candidate,
		native:      native,
		prompt:      newSurfacePrompt(surfaceRequest{globalRulesDir: t.TempDir(), workspace: "/tmp/compact-ws", sessionStart: time.Now()}),
		catalog:     catalog,
		strategy:    harness.StrategyCapture{ID: harness.IncludedStrategyID, RequiresContextWindow: true},
		invocation:  Invocation{snapshot: snapshot},
		credentials: snapshot.credentials,
	}
}

func concretePrepareTest(ctx context.Context, prep *preparation, req harness.PreparationRequest, sel selection) (harness.ExecutionCapture, openInvocation, error) {
	entry, transport, err := prep.bindModel(ctx, &sel)
	if err != nil {
		return harness.ExecutionCapture{}, nil, err
	}
	return prep.concretePrepare(ctx, req, sel, entry, transport)
}

// TestConcretePrepareCompactCapture pins every capture field the compaction
// configuration must carry from one revision: the conversation window, the
// output reserve with the 131072 fallback, the compact selection from the
// top-level compaction section with the conversation-model fallback when it
// does not resolve or its transport cannot be built (a missing key keeps the
// configured model), the unchanged builtin prompt, and the captured pricing of
// the final effective conversation and compact models — the conversation
// model's own rates exactly when the fallback kept that model and its
// transport, and the fallback candidate's rates never reaching a capture it
// did not select.
func TestConcretePrepareCompactCapture(t *testing.T) {
	conversationRef := model.ModelRef{Provider: "prov", Model: "m"}
	m2Ref := model.ModelRef{Provider: "prov", Model: "m2"}
	p2Ref := model.ModelRef{Provider: "p2", Model: "m3"}
	fpr := func(v float64) *float64 { return &v }
	mPricing := &harness.ModelPricing{Input: fpr(1.5), Output: fpr(3), CacheRead: fpr(0.5)}
	m2Pricing := &harness.ModelPricing{Input: fpr(0.5), Output: fpr(1), CacheRead: fpr(0.125)}
	p2Pricing := &harness.ModelPricing{Input: fpr(7)}

	cases := []struct {
		name               string
		agentsDoc          string
		compaction         string
		agent              string
		wantModel          model.ModelRef
		wantWindow         int
		wantReserve        int
		wantCompactRef     model.ModelRef
		wantCompactPrompt  string
		wantPricing        *harness.ModelPricing
		wantCompactPricing *harness.ModelPricing
	}{
		{
			name:               "conversation model with the reserve fallback",
			agentsDoc:          compactAgentsDocument,
			compaction:         `{}`,
			agent:              "solo",
			wantModel:          conversationRef,
			wantWindow:         4096,
			wantReserve:        131072,
			wantCompactRef:     conversationRef,
			wantCompactPrompt:  retainedSummarizerPrompt,
			wantPricing:        mPricing,
			wantCompactPricing: mPricing,
		},
		{
			name:               "compact model override via settings",
			agentsDoc:          compactAgentsDocument,
			compaction:         `{"model":"prov/m2"}`,
			agent:              "solo",
			wantModel:          conversationRef,
			wantWindow:         4096,
			wantReserve:        131072,
			wantCompactRef:     m2Ref,
			wantCompactPrompt:  retainedSummarizerPrompt,
			wantPricing:        mPricing,
			wantCompactPricing: m2Pricing,
		},
		{
			name:               "compact model that does not resolve falls back",
			agentsDoc:          compactAgentsDocument,
			compaction:         `{"model":"prov/absent"}`,
			agent:              "solo",
			wantModel:          conversationRef,
			wantWindow:         4096,
			wantReserve:        131072,
			wantCompactRef:     conversationRef,
			wantCompactPrompt:  retainedSummarizerPrompt,
			wantPricing:        mPricing,
			wantCompactPricing: mPricing,
		},
		{
			name:               "compact key that does not resolve keeps the compact model",
			agentsDoc:          compactAgentsDocument,
			compaction:         `{"model":"p2/m3"}`,
			agent:              "solo",
			wantModel:          conversationRef,
			wantWindow:         4096,
			wantReserve:        131072,
			wantCompactRef:     p2Ref,
			wantCompactPrompt:  retainedSummarizerPrompt,
			wantPricing:        mPricing,
			wantCompactPricing: p2Pricing,
		},
		{
			// catalog.Lookup rejects the zero-window model, so the
			// conversation-model default applies.
			name:               "compact entry with no positive window falls back",
			agentsDoc:          compactAgentsDocument,
			compaction:         `{"model":"prov/mzero"}`,
			agent:              "solo",
			wantModel:          conversationRef,
			wantWindow:         4096,
			wantReserve:        131072,
			wantCompactRef:     conversationRef,
			wantCompactPrompt:  retainedSummarizerPrompt,
			wantPricing:        mPricing,
			wantCompactPricing: mPricing,
		},
		{
			name:               "conversation reserve from the entry's max output tokens",
			agentsDoc:          strings.TrimSuffix(compactAgentsDocument, "}") + ",\n  \"reservable\": {\"model\": \"prov/m2\", \"system_prompt\": \"simple\", \"tools\": [\"echo\"]}}",
			compaction:         `{}`,
			agent:              "reservable",
			wantModel:          m2Ref,
			wantWindow:         2048,
			wantReserve:        1000,
			wantCompactRef:     m2Ref,
			wantCompactPrompt:  retainedSummarizerPrompt,
			wantPricing:        m2Pricing,
			wantCompactPricing: m2Pricing,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			captured, prep := compactPrepWith(t, tc.agentsDoc, compactPrepConfigDocumentWith("https://prov.test/v1", tc.compaction), "https://prov.test/v1")
			sel := compactPrepSelection(t, captured, tc.agent)
			if tc.agent == "reservable" {
				sel.candidate.Model = m2Ref
			}
			capture, opener, err := concretePrepareTest(context.Background(), prep, compactPrepRequest(), sel)
			testassert.NoError(t, err)
			testassert.Require(t, opener != nil, "concretePrepare returned no opener")
			if capture.Model != tc.wantModel {
				t.Fatalf("capture Model = %s, want %s", capture.Model.String(), tc.wantModel.String())
			}
			testassert.Require(t, capture.ContextWindow == tc.wantWindow && capture.OutputReserve == tc.wantReserve, "got %v, want %v; got %v, want %v", capture.ContextWindow, tc.wantWindow, capture.OutputReserve, tc.wantReserve)
			if capture.Compact.Model != tc.wantCompactRef {
				t.Fatalf("capture Compact.Model = %s, want %s", capture.Compact.Model.String(), tc.wantCompactRef.String())
			}
			testassert.Equal(t, capture.Compact.SystemPrompt, tc.wantCompactPrompt)
			testassert.Require(t, capture.Pricing.Equal(tc.wantPricing), "capture pricing = %+v, want the conversation entry's catalog rates", capture.Pricing)
			testassert.Require(t, capture.Compact.Pricing.Equal(tc.wantCompactPricing), "capture compact pricing = %+v, want the final effective compact model's catalog rates", capture.Compact.Pricing)
		})
	}
}

// TestCapturedPricingDropsNonFiniteCatalogRates pins the catalog-to-capture
// rate copy: a nil cost means unknown pricing, present finite rates are
// copied independently, and a non-finite catalog rate becomes an absent
// rate rather than a preparation failure.
func TestCapturedPricingDropsNonFiniteCatalogRates(t *testing.T) {
	fpr := func(v float64) *float64 { return &v }
	if capturedPricing(nil) != nil {
		t.Fatal("capturedPricing(nil) is not unknown pricing")
	}
	cost := &catalog.Cost{
		Input:      fpr(math.NaN()),
		Output:     fpr(math.Inf(1)),
		CacheRead:  fpr(0.5),
		CacheWrite: fpr(0.25),
	}
	got := capturedPricing(cost)
	// The catalog's cache-write metadata is not a captured rate: only the
	// finite input, output, and cache-read rates are carried.
	testassert.Require(t, got != nil && got.Input == nil && got.Output == nil && got.CacheRead != nil && *got.CacheRead == 0.5,
		"capturedPricing(%+v) = %+v, want only the finite captured rate kept", cost, got)
	*cost.CacheRead = 99 // the capture owns its rate pointees
	testassert.Require(t, *got.CacheRead == 0.5, "mutating the catalog rate reached the captured pricing: %v", *got.CacheRead)
}

// compactRecordingServer records every request's model and authorization and
// answers one text turn.
type compactRecordingServer struct {
	*httptest.Server
	models []string
	auths  []string
}

func newCompactRecordingServer(t *testing.T) *compactRecordingServer {
	t.Helper()
	s := &compactRecordingServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var wire struct {
			Model string `json:"model"`
		}
		_ = json.Unmarshal(body, &wire) // malformed bodies record an empty model
		s.models = append(s.models, wire.Model)
		s.auths = append(s.auths, r.Header.Get("Authorization"))
		writeTextTurn(w, "done")
	}))
	t.Cleanup(s.Close)
	return s
}

// TestConcreteOpenerCompactModel proves the invocation factory's maintenance
// Model callback reaches the compact model's transport — its catalog model and
// resolved credential — that when the effective compact model is the
// conversation model the closure is built identically over the same transport,
// and that a missing compact credential keeps the compact model and fails its
// summary request without sending.
func TestConcreteOpenerCompactModel(t *testing.T) {
	conversationRef := model.ModelRef{Provider: "prov", Model: "m"}
	cases := []struct {
		name          string
		compaction    string
		wantCompactOn string
		missingKey    bool
	}{
		{"compact model override", `{"model":"prov/m2"}`, "m2", false},
		{"conversation model default", `{}`, "m", false},
		{"missing compact credential keeps the compact model", `{"model":"p2/m3"}`, "m3", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := newCompactRecordingServer(t)
			doc := compactPrepConfigDocumentWith(server.URL, tc.compaction)
			doc = strings.Replace(doc, `"m":{"name":"M",`, `"m":{"name":"M","extra_body":{"bound_default":"conversation"},`, 1)
			doc = strings.Replace(doc, `"m2":{"name":"M2",`, `"m2":{"name":"M2","extra_body":{"bound_default":"maintenance"},`, 1)
			captured, prep := compactPrepWith(t, compactAgentsDocument, doc, server.URL)
			sel := compactPrepSelection(t, captured, "solo")
			capture, opener, err := concretePrepareTest(context.Background(), prep, compactPrepRequest(), sel)
			testassert.NoError(t, err)
			admission := harness.OperationAdmission{
				SessionID:     "000000000000000000000000000000aa",
				OperationID:   "op-1",
				AdmittedEntry: harness.EntryRef{SessionID: "000000000000000000000000000000aa", EntryID: "entry-1"},
				Execution:     capture,
				AdmittedAt:    time.Now(),
			}
			inv := opener(context.Background(), admission, sel, harness.InvocationRequest{
				ID:      "inv-maintenance",
				Purpose: harness.InvocationPurposeMaintenance,
				Model:   capture.Compact.Model,
			})
			testassert.Require(t, inv.Model != nil, "opened maintenance invocation carries no Model callback")
			if tc.missingKey {
				testassert.Require(t, capture.Compact.Model.String() == "p2/m3", "compact capture model = %s, want the configured compact model", capture.Compact.Model)
			} else {
				wantDefault := `"conversation"`
				if tc.wantCompactOn == "m2" {
					wantDefault = `"maintenance"`
				}
				testassert.Equal(t, string(inv.ModelParameters["bound_default"]), wantDefault)
			}
			req, err := model.NewRequest(model.Request{Messages: []model.Message{{
				Role:    "user",
				Content: []model.ContentPart{{Kind: model.PartText, Text: "summarize"}},
			}}})
			testassert.NoError(t, err)
			if tc.missingKey {
				maintenanceStream, err := inv.Model(context.Background(), req, nil)
				testassert.Require(t, maintenanceStream == nil && errors.Is(err, config.ErrMissingEnvVar) && strings.Contains(err.Error(), "PREP_COMPACT_ABSENT_KEY") && strings.Contains(err.Error(), `for provider "p2"`), "maintenance Model = (%v, %v), want the missing compact credential", maintenanceStream, err)
				testassert.Require(t, len(server.models) == 0, "maintenance Model wire models = %v, want no request", server.models)
			} else {
				stream, err := inv.Model(context.Background(), req, nil)
				testassert.NoError(t, err)
				stream.Close()
				testassert.Require(t, len(server.models) == 1 && server.models[0] == tc.wantCompactOn && len(server.auths) == 1 && server.auths[0] == "Bearer compact-secret", "maintenance Model wire models = %v, want exactly one request on %q; maintenance Model authorization = %v, want the compact transport's resolved credential", server.models, tc.wantCompactOn, server.auths)
			}

			// The conversation invocation's callback rides its own transport;
			// when the compact model is the conversation model the two closures
			// are built identically over the one shared transport, so both hit
			// the same wire model and credential.
			conv := opener(context.Background(), admission, sel, harness.InvocationRequest{
				ID:      "inv-conversation",
				Purpose: harness.InvocationPurposeConversation,
				Model:   capture.Model,
			})
			testassert.Equal(t, string(conv.ModelParameters["bound_default"]), `"conversation"`)
			stream, err := conv.Model(context.Background(), req, nil)
			testassert.NoError(t, err)
			stream.Close()
			wantRequests := 1
			if !tc.missingKey {
				wantRequests = 2
			}
			testassert.Require(t, len(server.models) == wantRequests && server.models[wantRequests-1] == "m", "conversation Model wire models = %v, want the conversation model last", server.models)
			if capture.Compact.Model == conversationRef {
				testassert.Require(t, server.auths[1] == server.auths[0], "conversation authorization = %q differs from the compact one %q on the shared-model case", server.auths[1], server.auths[0])
			}
		})
	}
}
