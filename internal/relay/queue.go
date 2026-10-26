package relay

func newQueue(max int, dropOldest bool) *frameQueue {
	return &frameQueue{max: max, dropOldest: dropOldest}
}

// frameQueue holds DATA payloads. Serve and overflow tests use the same queue.
type frameQueue struct {
	payloads   [][]byte
	max        int
	dropOldest bool
}

func (q *frameQueue) push(payload []byte) bool {
	if len(q.payloads) < q.max {
		q.payloads = append(q.payloads, payload)
		return false
	}
	if !q.dropOldest {
		return true
	}
	q.payloads = append(q.payloads[1:], payload)
	return true
}

func (q *frameQueue) pop() ([]byte, bool) {
	if len(q.payloads) == 0 {
		return nil, false
	}
	p := q.payloads[0]
	q.payloads = q.payloads[1:]
	return p, true
}

func (q *frameQueue) clear() int {
	n := len(q.payloads)
	q.payloads = nil
	return n
}
