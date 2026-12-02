package sdk

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/clientconn"
)

// online connects c and returns its logged-in attempt.
func online(t *testing.T, c *Client, r *rec) *attempt {
	t.Helper()
	c.Connect()
	expect(t, r.take(), EventConnecting, EventOnline)
	a, err := c.conn()
	if a == nil || err != nil {
		t.Fatalf("conn() = %v, %v after EventOnline", a, err)
	}
	return a
}

var sendReq = &clientpb.SendReq{ToUid: "b", Cmid: "m1", Body: []byte("hi")}

func ackSeq(t *testing.T, f clientconn.Frame) int64 {
	t.Helper()
	var m clientpb.SendAck
	if f.Cmd != clientpb.Cmd_CMD_SEND_ACK || f.Decode(&m) != nil {
		t.Fatalf("frame %v, want a SEND_ACK", f.Cmd)
	}
	return m.Seq
}

func TestCallMatchesRepliesByReqID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFake(t, func(n int, c *fakeConn) {
			c.online(nil)
			var ids []uint32
			for range 2 {
				cmd, id, _, err := c.recvFrame()
				if err != nil || cmd != clientpb.Cmd_CMD_SEND {
					t.Errorf("frame %v, %v; want a SEND", cmd, err)
					return
				}
				ids = append(ids, id)
			}
			if ids[0] < 1<<31 || ids[1] < 1<<31 || ids[0] == ids[1] {
				t.Errorf("req_ids %d, %d; want two different ones ≥ 2^31", ids[0], ids[1])
			}
			for _, id := range []uint32{ids[1], ids[0]} {
				c.send(clientpb.Cmd_CMD_SEND_ACK, id, &clientpb.SendAck{Seq: int64(id)})
			}
			c.pong()
		})
		c, r := testClient(t, f, &MemStore{}, nil)
		a := online(t, c, r)
		type res struct {
			f   clientconn.Frame
			err error
		}
		got := make(chan res, 2)
		for range 2 {
			go func() {
				f, err := a.call(t.Context(), time.Minute, clientpb.Cmd_CMD_SEND, sendReq)
				got <- res{f, err}
			}()
		}
		for range 2 {
			x := <-got
			if x.err != nil {
				t.Fatal(x.err)
			}
			if seq := ackSeq(t, x.f); seq != int64(x.f.ReqID) {
				t.Fatalf("req_id %d got the ack for %d", x.f.ReqID, seq)
			}
		}
	})
}

func TestBusyAfterLoginRefusesOneRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFake(t, func(n int, c *fakeConn) {
			c.online(nil)
			_, id, _, _ := c.recvFrame()
			c.send(clientpb.Cmd_CMD_BUSY, id, &clientpb.Busy{RetryAfterMs: 1000})
			_, id, _, _ = c.recvFrame()
			c.send(clientpb.Cmd_CMD_SEND_ACK, id, &clientpb.SendAck{Seq: 4})
			c.pong()
		})
		c, r := testClient(t, f, &MemStore{}, nil)
		a := online(t, c, r)
		got, err := a.call(t.Context(), time.Minute, clientpb.Cmd_CMD_SEND, sendReq)
		if err != nil || got.Cmd != clientpb.Cmd_CMD_BUSY {
			t.Fatalf("call = %v, %v; want the BUSY frame", got.Cmd, err)
		}
		expect(t, r.take())
		if n := f.dials(); n != 1 {
			t.Fatalf("%d dials, want 1", n)
		}
		got, err = a.call(t.Context(), time.Minute, clientpb.Cmd_CMD_SEND, sendReq)
		if err != nil || ackSeq(t, got) != 4 {
			t.Fatalf("second call = %v, %v; want the SEND_ACK on the same connection", got.Cmd, err)
		}
	})
}

func TestCallFailsWhenTheConnectionEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFake(t, func(n int, c *fakeConn) {
			c.online(nil)
			if n == 1 {
				c.recvFrame() // then close
				return
			}
			c.pong()
		})
		c, r := testClient(t, f, &MemStore{}, nil)
		a := online(t, c, r)
		if _, err := a.call(t.Context(), time.Minute, clientpb.Cmd_CMD_SEND, sendReq); !errors.Is(err, errConnLost) {
			t.Fatalf("call = %v, want errConnLost", err)
		}
		start := time.Now()
		if _, err := a.call(t.Context(), time.Minute, clientpb.Cmd_CMD_SEND, sendReq); !errors.Is(err, errConnLost) || time.Since(start) != 0 {
			t.Fatalf("call on the ended attempt = %v after %v, want errConnLost at once", err, time.Since(start))
		}
	})
}

func TestCallTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFake(t, func(n int, c *fakeConn) {
			c.online(nil)
			c.pong() // reads the SEND, never answers it
		})
		c, r := testClient(t, f, &MemStore{}, nil)
		a := online(t, c, r)
		if c.cfg.RequestTimeout != 10*time.Second {
			t.Fatalf("RequestTimeout %v, want the 10s default", c.cfg.RequestTimeout)
		}
		start := time.Now()
		if _, err := a.call(t.Context(), c.cfg.RequestTimeout, clientpb.Cmd_CMD_SEND, sendReq); !errors.Is(err, errNoReply) {
			t.Fatalf("call = %v, want errNoReply", err)
		}
		if d := time.Since(start); d != 10*time.Second {
			t.Fatalf("gave up after %v, want 10s", d)
		}
	})
}

func TestLateReplyIsDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFake(t, func(n int, c *fakeConn) {
			c.online(nil)
			_, id, _, _ := c.recvFrame()
			time.Sleep(2 * time.Second)
			c.send(clientpb.Cmd_CMD_SEND_ACK, id, &clientpb.SendAck{Seq: 1})
			_, id, _, _ = c.recvFrame()
			c.send(clientpb.Cmd_CMD_SEND_ACK, id, &clientpb.SendAck{Seq: 2})
			c.pong()
		})
		c, r := testClient(t, f, &MemStore{}, func(cfg *Config) { cfg.RequestTimeout = time.Second })
		a := online(t, c, r)
		if _, err := a.call(t.Context(), c.cfg.RequestTimeout, clientpb.Cmd_CMD_SEND, sendReq); !errors.Is(err, errNoReply) {
			t.Fatalf("call = %v, want errNoReply", err)
		}
		time.Sleep(2 * time.Second) // the late reply arrives meanwhile
		expect(t, r.take())
		got, err := a.call(t.Context(), c.cfg.RequestTimeout, clientpb.Cmd_CMD_SEND, sendReq)
		if err != nil || ackSeq(t, got) != 2 {
			t.Fatalf("next call = %v, %v; want its own SEND_ACK", got.Cmd, err)
		}
	})
}

func TestConnIsNilWhenNotOnlineAndErrClosedAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFake(t, func(n int, c *fakeConn) { c.drain() })
		c, _ := testClient(t, f, &MemStore{}, nil)
		if a, err := c.conn(); a != nil || err != nil {
			t.Fatalf("conn() = %v, %v before Connect; want nil, nil", a, err)
		}
		c.Connect() // the fake never answers the handshake
		if a, err := c.conn(); a != nil || err != nil {
			t.Fatalf("conn() = %v, %v while connecting; want nil, nil", a, err)
		}
		c.Close()
		if _, err := c.conn(); !errors.Is(err, ErrClosed) {
			t.Fatalf("conn() after Close = %v, want ErrClosed", err)
		}
	})
}
