package tool

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/Syntheresis/melta/internal/cmdoutput"
	"golang.org/x/sys/unix"
)

// Ending is why a command stopped.
type Ending int

const (
	RanToEnd Ending = iota
	TimedOut
	Cancelled
	Killed
)

// CommandResult is one command's terminal outcome: the ending and what its
// exact text needs. Text renders that text and formats the capture only when
// the ending uses its output.
type CommandResult struct {
	Ending Ending
	// Err is the wait failure that carried no exit status; its text is the
	// result text in both modes, and the foreground reports it as an error.
	Err error

	capture    *cmdoutput.Capture
	exitCode   int
	signal     syscall.Signal
	timeoutSec int
}

// Text renders the exact result text, formatting the capture when the ending
// uses its output.
func (r CommandResult) Text() string {
	var text string
	if r.Err != nil {
		text = r.Err.Error()
	} else {
		output := ""
		if r.capture != nil {
			output = r.capture.Format()
		}
		switch r.Ending {
		case TimedOut:
			text = fmt.Sprintf("The command timed out after %d seconds, before it finished.%s", r.timeoutSec, outputSuffix(output))
		case Cancelled:
			text = cancelledText(output)
		case Killed:
			text = killedText(r.signal, output)
		default:
			text = ranToEndText(output, r.exitCode)
		}
	}
	if !utf8.ValidString(text) {
		text = string([]rune(text))
	}
	return text
}

// CancelledResult is the result of a start prevented by cancellation: the
// cancelled text with no output.
func CancelledResult() CommandResult {
	return CommandResult{Ending: Cancelled}
}

// Command is one started command. Its caller closes the capture after Wait or
// a failed start; Wait itself closes nothing.
type Command struct {
	cmd     *exec.Cmd
	capture *cmdoutput.Capture
	done    chan struct{}
	waitErr error
}

// StartCommand starts command through "sh -c" with the given environment in
// dir (empty means the current directory), in its own process group, with its
// output written to capture. It returns ctx's error without spawning when ctx
// is already done.
func StartCommand(ctx context.Context, command, dir string, env []string, capture *cmdoutput.Capture) (*Command, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cmd := exec.Command("sh", "-c", command)
	cmd.Env = env
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.SysProcAttr = childProcAttr()
	cmd.Stdout = capture.Stdout()
	cmd.Stderr = capture.Stderr()
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	c := &Command{cmd: cmd, capture: capture, done: make(chan struct{})}
	go func() {
		c.waitErr = cmd.Wait()
		close(c.done)
	}()
	return c, nil
}

// PID returns the leader's OS process ID, which is also the group ID.
func (c *Command) PID() int {
	if c.cmd.Process == nil {
		return 0
	}
	return c.cmd.Process.Pid
}

// Wait waits for the command. When ctx ends or the command's own timeout fires
// first, the group gets SIGTERM, then SIGKILL after 500 ms; the ending is
// Cancelled when ctx ended, which wins over the timeout, and TimedOut
// otherwise. A Wait that had already returned keeps the real outcome, as does
// a SIGTERM that fails because the group is already gone.
func (c *Command) Wait(ctx context.Context, timeoutSec int) CommandResult {
	parent := ctx
	if timeoutSec > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(parent, time.Duration(timeoutSec)*time.Second)
		defer cancel()
	}

	select {
	case <-c.done:
	case <-ctx.Done():
		select {
		case <-c.done:
		default:
			if terminateCommand(c.cmd, c.done) {
				<-c.done
				if parent.Err() != nil {
					return CommandResult{Ending: Cancelled, capture: c.capture}
				}
				return CommandResult{Ending: TimedOut, capture: c.capture, timeoutSec: timeoutSec}
			}
			// The SIGTERM failed because the group was already gone; the real
			// wait outcome settles below.
			<-c.done
		}
	}
	result := settleWait(c.waitErr)
	result.capture = c.capture
	return result
}

// settleWait classifies a Wait-returned command by the leader's own status.
func settleWait(waitErr error) CommandResult {
	if waitErr == nil {
		return CommandResult{Ending: RanToEnd}
	}
	var exitErr *exec.ExitError
	if errors.As(waitErr, &exitErr) {
		if status, ok := exitErr.Sys().(syscall.WaitStatus); ok && status.Signaled() {
			return CommandResult{Ending: Killed, signal: status.Signal()}
		}
		return CommandResult{Ending: RanToEnd, exitCode: exitErr.ExitCode()}
	}
	return CommandResult{Ending: RanToEnd, Err: waitErr}
}

// StartFailureText renders one failure that prevented the process from
// starting.
func StartFailureText(err error) string {
	return "The command could not be started: " + strings.TrimRight(err.Error(), ".") + "."
}

// SignalName returns the signal's name, or its decimal number when it has
// none.
func SignalName(signal syscall.Signal) string {
	if name := unix.SignalName(signal); name != "" {
		return name
	}
	return strconv.Itoa(int(signal))
}

func ranToEndText(output string, code int) string {
	if code == 0 {
		return output
	}
	line := fmt.Sprintf("Exit code: %d", code)
	if output == "" {
		return line
	}
	if strings.HasSuffix(output, "\n") {
		return output + line
	}
	return output + "\n" + line
}

func cancelledText(output string) string {
	return "The command was cancelled before it finished." + outputSuffix(output)
}

func killedText(signal syscall.Signal, output string) string {
	return "The command was killed by signal " + SignalName(signal) + " before it finished." + outputSuffix(output)
}

func outputSuffix(output string) string {
	if output == "" {
		return " It produced no output."
	}
	return " Its output up to that point:\n" + output
}

// terminateCommand terminates the command's process group: SIGTERM, then the
// leader's reaping or a 500 ms grace, whichever comes first, then SIGKILL to
// the group. The final SIGKILL always runs once SIGTERM was delivered, so a
// TERM-ignoring member cannot outlive a leader that died early on TERM; an
// ESRCH result means nothing remains. It reports whether the SIGTERM was
// delivered — a failed delivery (ESRCH) proves the process group was already
// gone.
func terminateCommand(cmd *exec.Cmd, done <-chan struct{}) bool {
	if cmd.Process == nil {
		return false
	}
	if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM); err != nil {
		return false
	}
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
	}
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	return true
}
