package tracker

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
)

// Kinds of request.
const (
	KindRead  = "read"
	KindWrite = "write"
)

// Target states.
const (
	statusPending = "pending" // waiting for the tracker to be connected
	statusSending = "sending" // the GPS server has the command
	statusDone    = "done"
	statusFailed  = "failed"
	statusExpired = "expired"
)

// Steps. A write reads the old values, writes, and reads again: it is done only
// when the tracker itself reports the new values.
const (
	stepRead   = "read"
	stepWrite  = "write"
	stepVerify = "verify"
)

// What the GPS server reports for one command.
const (
	resultReplied      = "replied"       // reply holds the tracker's answer
	resultNotConnected = "not_connected" // never sent
	resultBusy         = "busy"          // never sent: another command is open
	resultNoReply      = "no_reply"      // sent, no answer; it may have been applied
	resultRefused      = "refused"       // the GPS server's own list does not allow it
)

// maxAttempts counts commands that got no answer and writes that did not take.
// Waiting for a tracker that is not connected does not count.
const maxAttempts = 5

// target is one tracker in a job.
type target struct {
	id       int64
	imei     string
	status   string
	step     string
	kind     string
	want     map[string]int // parameter ID -> value; nil for a read
	params   []int
	before   map[string]string // parameter ID -> value
	after    map[string]string
	attempts int
	lastErr  string
}

// command is the text to send for the target's current step.
func (t *target) command() string {
	parts := make([]string, len(t.params))
	for i, id := range t.params {
		parts[i] = strconv.Itoa(id)
		if t.step == stepWrite {
			parts[i] += ":" + strconv.Itoa(t.want[parts[i]])
		}
	}
	if t.step == stepWrite {
		return "setparam " + strings.Join(parts, ";")
	}
	return "getparam " + strings.Join(parts, ";")
}

// advance moves the target on after one command. Afterwards it is done, failed,
// or pending at the step to run next. It reports whether the tracker is there to
// take that next command now.
func (t *target) advance(result, reply string) (more bool) {
	t.status = statusPending
	switch result {
	case resultNotConnected, resultBusy:
		return false
	case resultRefused:
		t.fail(fmt.Sprintf("the GPS server refused the command: %.200q", reply))
		return false
	case resultReplied:
		return t.answered(reply)
	default: // no_reply
		if t.step == stepRead {
			t.again("the tracker did not answer")
		} else {
			t.again("the tracker did not answer; it may have taken the change")
			t.step = stepVerify
		}
		return false // the GPS server closed the connection
	}
}

func (t *target) answered(reply string) (more bool) {
	if t.step == stepWrite {
		// Not judged by its answer: the next read shows what the tracker holds.
		t.step = stepVerify
		return true
	}
	got := parseParams(reply)
	for _, id := range t.params {
		if _, ok := got[strconv.Itoa(id)]; !ok {
			t.fail(fmt.Sprintf("the tracker gave no value for parameter %d; check its model. Its answer: %.200q", id, reply))
			return false
		}
	}
	if t.before == nil {
		t.before = got
	}
	t.after = got
	if t.kind == KindRead || t.holds(got) {
		t.status, t.lastErr = statusDone, ""
		return false
	}
	if t.step == stepVerify {
		t.again("the tracker still reports the old values")
	}
	t.step = stepWrite
	return t.status == statusPending
}

func (t *target) fail(why string) { t.status, t.lastErr = statusFailed, why }

func (t *target) again(why string) {
	t.attempts++
	t.lastErr = why
	if t.attempts >= maxAttempts {
		t.status = statusFailed
	}
}

func (t *target) holds(got map[string]string) bool {
	for id, n := range t.want {
		if got[id] != strconv.Itoa(n) {
			return false
		}
	}
	return true
}

// parseParams reads a getparam answer: "Param ID:10000 Value:180" for one,
// "Param ID:10000 Value:180;10050:90" for several. A value that is not a number
// is left out.
func parseParams(reply string) map[string]string {
	out := map[string]string{}
	s, ok := strings.CutPrefix(strings.TrimSpace(reply), "Param ID:")
	if !ok {
		return out
	}
	s = strings.Replace(s, " Value:", ":", 1)
	for _, part := range strings.Split(s, ";") {
		id, value, _ := strings.Cut(strings.TrimSpace(part), ":")
		n, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil {
			continue
		}
		out[strings.TrimSpace(id)] = strconv.Itoa(n)
	}
	return out
}

// paramsOf lists the parameter IDs of a write, in order.
func paramsOf(want map[int]int) []int { return slices.Sorted(maps.Keys(want)) }
