package sdk

// PullCause is what queued a conversation for the pull loop (Trace.Pull).
type PullCause int

const (
	PullNotify  PullCause = iota + 1 // a NOTIFY above Held + 1, or one without its message inline
	PullSend                         // the device's own Send or group change above Held + 1 (plan 4b O9)
	PullCatchup                      // the catch-up after a sync, or Catchup
)

// String returns "notify", "send" or "catchup"; "" for another value.
func (p PullCause) String() string {
	switch p {
	case PullNotify:
		return "notify"
	case PullSend:
		return "send"
	case PullCatchup:
		return "catchup"
	}
	return ""
}

// Trace is instrumentation (loadgen, plan 6c). It changes no behaviour. Its
// funcs run on the client's run loop, like OnEvent: they must not block or
// call Client methods. A nil func is skipped.
type Trace struct {
	// Pull: the pull loop sends one PULL of conv after seq after. cause is
	// what queued the conversation's current turn.
	Pull func(conv string, after int64, cause PullCause)
	// SyncDone: a sync run ended; err nil means every page merged.
	SyncDone func(err error)
}
