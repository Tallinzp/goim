package sdk

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/clientconn"
	"google.golang.org/protobuf/proto"
)

var (
	errConnLost = errors.New("sdk: connection lost") // the connection ended, or the frame could not be sent
	errNoReply  = errors.New("sdk: no reply")        // RequestTimeout passed
)

// requests is an attempt's table of requests waiting for a reply. Its IDs
// start at 2^31, so they never equal Login's 1 or the pinger's counter.
type requests struct {
	mu    sync.Mutex
	next  uint32
	wait  map[uint32]chan clientconn.Frame
	ended bool
}

// add registers a new req_id; ok is false once the connection ended.
func (r *requests) add() (id uint32, ch chan clientconn.Frame, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ended {
		return 0, nil, false
	}
	if r.next < 1<<31 {
		r.next = 1 << 31
	}
	id, r.next = r.next, r.next+1
	if r.wait == nil {
		r.wait = make(map[uint32]chan clientconn.Frame)
	}
	ch = make(chan clientconn.Frame, 1)
	r.wait[id] = ch
	return id, ch, true
}

func (r *requests) remove(id uint32) {
	r.mu.Lock()
	delete(r.wait, id)
	r.mu.Unlock()
}

// deliver hands f to the call waiting for its req_id. A frame no call waits
// for (its caller gave up) is dropped.
func (r *requests) deliver(f clientconn.Frame) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ch, ok := r.wait[f.ReqID]; ok {
		delete(r.wait, f.ReqID)
		ch <- f
	}
}

// end fails every waiting call with errConnLost; later calls fail at once.
func (r *requests) end() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ended = true
	for id, ch := range r.wait {
		close(ch)
		delete(r.wait, id)
	}
}

// call sends cmd with msg under a new req_id and waits for the frame with
// that req_id (the response, or BUSY), ctx, timeout or the end of the
// connection.
func (a *attempt) call(ctx context.Context, timeout time.Duration, cmd clientpb.Cmd, msg proto.Message) (clientconn.Frame, error) {
	id, ch, ok := a.reqs.add() // before Send, so a fast reply is not lost
	if !ok {
		return clientconn.Frame{}, errConnLost
	}
	defer a.reqs.remove(id)
	if err := a.cc.Send(cmd, id, msg); err != nil {
		return clientconn.Frame{}, errConnLost
	}
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case f, ok := <-ch:
		if !ok {
			return clientconn.Frame{}, errConnLost
		}
		return f, nil
	case <-ctx.Done():
		return clientconn.Frame{}, ctx.Err()
	case <-t.C:
		return clientconn.Frame{}, errNoReply
	}
}
