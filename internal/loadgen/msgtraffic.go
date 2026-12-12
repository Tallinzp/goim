package loadgen

// msgRun is a run's messaging state (plan 6c); Runner.msgs is nil without
// messaging.
type msgRun struct {
	rec  *msgRec
	body []byte        // BodyBytes of 'x'
	stop chan struct{} // closed by Finish: no more ticks (Task 5)
}

// peerOf is client i's one-to-one peer of n (n >= 2): i^1, or i-1 when
// i^1 is n.
func peerOf(i, n int) int {
	if p := i ^ 1; p < n {
		return p
	}
	return i - 1
}

// blockOf is the group block of client i among n in blocks of size: its
// first client and its client count (the last block may be smaller).
// count < 2 means no group.
func blockOf(i, n, size int) (first, count int) {
	first = i / size * size
	return first, min(size, n-first)
}
