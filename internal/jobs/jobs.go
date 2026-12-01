// Package jobs is the background-jobs service the Runtime owner constructs
// directly: reservation-native job identities, per-Session attribution over
// real background processes, per-Session limits, and a total StopJob over
// every state. It carries no composition-plugin authority: the owner consumes
// the Jobs contract for tool-facing calls and hands the same instance to the
// Harness as the job-stop seam.
package jobs

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/Syntheresis/melta/harness"
	"github.com/Syntheresis/melta/internal/cmdoutput"
	"github.com/Syntheresis/melta/internal/tool"
)

// StartRequest is one reserved job's launch input. Config is the opaque
// top-level jobs section the caller forwards; Env is the exact child
// environment; TimeoutSec 0 means no timeout; Capture is the caller's bounded
// capture, closed by the job after its callback; OnExit receives the sh
// leader's process ID and the command's terminal text.
type StartRequest struct {
	JobID, SessionID, Workspace, Command string
	TimeoutSec                           int
	Env                                  []string
	Config                               json.RawMessage
	Capture                              *cmdoutput.Capture
	OnExit                               func(pid int, text string)
}

// Jobs is the capability contract: a reservation-native identity mint, a
// reservation release, and the start of a reserved background process.
type Jobs interface {
	Reserve() (string, error)                                 // mint an 8-hex job ID (crypto/rand, the newProcessID shape) and register it reserved
	Abort(jobID string)                                       // resolve a reservation that will not start; idempotent
	Start(ctx context.Context, req StartRequest) (int, error) // start the reserved job; returns the sh leader's PID
}

// settings is the service's private configuration, decoded with json.Unmarshal
// from the top-level jobs section. Nil input and missing or null-valued members
// keep the defaults; unknown members are ignored; every consumed field is
// range-checked against the retained bounds.
type settings struct {
	MaxBackgroundProcesses int `json:"max_background_processes"`
}

func defaultSettings() settings {
	return settings{MaxBackgroundProcesses: 10}
}

// decodeSettings decodes one supplied top-level jobs section on top of the
// defaults and enforces the retained ranges.
func decodeSettings(raw json.RawMessage) (settings, error) {
	s := defaultSettings()
	if len(bytes.TrimSpace(raw)) != 0 {
		if err := json.Unmarshal(raw, &s); err != nil {
			return settings{}, fmt.Errorf("jobs: invalid settings: %w", err)
		}
	}
	if s.MaxBackgroundProcesses < 1 || s.MaxBackgroundProcesses > 50 {
		return settings{}, errors.New("jobs: max_background_processes must be between 1 and 50")
	}
	return s, nil
}

// ValidateSettings validates one captured top-level jobs section on top of the
// defaults; the Runtime publisher calls it directly for every publication.
func ValidateSettings(raw json.RawMessage) error {
	_, err := decodeSettings(raw)
	return err
}

// Manager is one constructed jobs service: the manager mutex guards the record
// map and every record, the closed flag, and the work group covering every
// wait goroutine (and therefore every admitted callback and all capture
// cleanup).
type Manager struct {
	mu     sync.Mutex
	jobs   map[string]*jobRecord
	closed bool
	wg     sync.WaitGroup
}

var _ Jobs = (*Manager)(nil)
var _ harness.JobStopper = (*Manager)(nil)

// New constructs one Manager.
func New() *Manager {
	return &Manager{jobs: make(map[string]*jobRecord)}
}

// jobRecord is one map record: a session identity, its cancel function and its
// reaped notification. A reservation is a record whose cancel and done are
// nil. Every field is guarded by the manager mutex.
type jobRecord struct {
	sessionID string
	cancel    context.CancelFunc
	done      chan struct{}
}

// Reserve mints an 8-hex job identity and registers it reserved.
func (j *Manager) Reserve() (string, error) {
	id, err := newJobID()
	if err != nil {
		return "", err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return "", fmt.Errorf("process: manager is closed")
	}
	j.jobs[id] = &jobRecord{}
	return id, nil
}

// Abort removes a reservation that will not start; it is idempotent and a
// no-op over running or absent records.
func (j *Manager) Abort(jobID string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if rec, ok := j.jobs[jobID]; ok && rec.cancel == nil {
		delete(j.jobs, jobID)
	}
}

// Start consumes the identified reservation on every result: a successful
// spawn changes it to running, and every error — config, limit, spawn, or a
// non-reserved identity failing the retained unknown-ID check — removes only
// the identified reserved record when it is one. The manager mutex spans the
// closed, reserved-record, config, and limit checks through the spawn and the
// running registration, so a child is either registered before a close or
// never starts after it. The job is not cancellable through its start: only its
// timeout or an explicit stop ends it.
func (j *Manager) Start(ctx context.Context, req StartRequest) (int, error) {
	j.mu.Lock()
	if j.closed {
		j.mu.Unlock()
		return 0, fmt.Errorf("process: manager is closed")
	}
	rec, ok := j.jobs[req.JobID]
	if !ok || rec.cancel != nil {
		j.mu.Unlock()
		return 0, fmt.Errorf("process: no process with ID %q", req.JobID)
	}
	s, err := decodeSettings(req.Config)
	if err != nil {
		delete(j.jobs, req.JobID)
		j.mu.Unlock()
		return 0, err
	}
	running := 0
	for _, other := range j.jobs {
		if other.sessionID == req.SessionID {
			running++
		}
	}
	if running >= s.MaxBackgroundProcesses {
		delete(j.jobs, req.JobID)
		j.mu.Unlock()
		return 0, fmt.Errorf("process: background process limit reached (%d/%d). Kill existing processes or wait for them to exit", running, s.MaxBackgroundProcesses)
	}
	command, err := tool.StartCommand(ctx, req.Command, req.Workspace, req.Env, req.Capture)
	if err != nil {
		delete(j.jobs, req.JobID)
		j.mu.Unlock()
		return 0, err
	}
	pid := command.PID()
	waitCtx, cancel := context.WithCancel(context.Background())
	rec.sessionID = req.SessionID
	rec.cancel = cancel
	rec.done = make(chan struct{})
	// Every wait goroutine is added to the work group under the manager mutex
	// before it can start, so Close's mark-then-wait cannot race an Add.
	j.wg.Add(1)
	j.mu.Unlock()

	go j.waitJob(req.JobID, rec, command, waitCtx, req.TimeoutSec, pid, req.Capture, req.OnExit)
	return pid, nil
}

// waitJob waits for the process, removes the record and closes its done
// channel under the manager mutex when it is reaped, then, outside the lock,
// renders and delivers the callback when admitted and closes the capture. A
// shutdown-suppressed callback renders nothing, so it leaves no visible spill.
func (j *Manager) waitJob(jobID string, rec *jobRecord, command *tool.Command, ctx context.Context, timeoutSec, pid int, capture *cmdoutput.Capture, onExit func(int, string)) {
	defer j.wg.Done()
	result := command.Wait(ctx, timeoutSec)

	j.mu.Lock()
	if j.jobs[jobID] == rec {
		delete(j.jobs, jobID)
	}
	close(rec.done)
	admit := onExit != nil && !j.closed
	j.mu.Unlock()

	if admit {
		onExit(pid, result.Text())
	}
	capture.Close()
}

// StopJob is the Harness job-stop seam: a reservation is removed; a running
// job is cancelled and waited on until it is reaped; an absent identity,
// which covers a reaped job, returns.
func (j *Manager) StopJob(sessionID, jobID string) {
	j.mu.Lock()
	rec, ok := j.jobs[jobID]
	if !ok {
		j.mu.Unlock()
		return
	}
	if rec.cancel == nil {
		delete(j.jobs, jobID)
		j.mu.Unlock()
		return
	}
	if rec.sessionID != sessionID {
		j.mu.Unlock()
		return
	}
	cancel, done := rec.cancel, rec.done
	j.mu.Unlock()

	cancel()
	<-done
}

// Close takes the manager mutex once, marks the instance closed, deletes the
// reservations and collects the running records' cancels, then unlocks and
// waits for reaping, callbacks and capture cleanup.
func (j *Manager) Close() error {
	j.mu.Lock()
	j.closed = true
	cancels := make([]context.CancelFunc, 0, len(j.jobs))
	for id, rec := range j.jobs {
		if rec.cancel == nil {
			delete(j.jobs, id)
			continue
		}
		cancels = append(cancels, rec.cancel)
	}
	j.mu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}
	j.wg.Wait()
	return nil
}

func newJobID() (string, error) {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
