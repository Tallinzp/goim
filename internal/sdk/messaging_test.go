package sdk

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"google.golang.org/protobuf/proto"
)

// got is one SEND or PULL the fake gateway read.
type got struct {
	conn int // the connection, from 1
	cmd  clientpb.Cmd
	body []byte
	at   time.Time
}

// script is a fake gateway that answers each SEND or PULL with the next
// reply; a nil reply closes the connection. Past the script it answers
// with last, or reads without answering when last is nil.
type script struct {
	mu      sync.Mutex
	got     []got
	replies []func(c *fakeConn, id uint32) bool // false: close the connection
	last    func(c *fakeConn, id uint32) bool
}

func (s *script) serve(n int, c *fakeConn) {
	if c.online(nil) == nil {
		return
	}
	for {
		cmd, id, body, err := c.recvFrame()
		if err != nil {
			return
		}
		s.mu.Lock()
		s.got = append(s.got, got{n, cmd, body, time.Now()})
		reply := s.last
		if len(s.replies) > 0 {
			reply, s.replies = s.replies[0], s.replies[1:]
		}
		s.mu.Unlock()
		if reply == nil {
			continue
		}
		if !reply(c, id) {
			return
		}
	}
}

func (s *script) all() []got {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]got(nil), s.got...)
}

func ack(m *clientpb.SendAck) func(*fakeConn, uint32) bool {
	return func(c *fakeConn, id uint32) bool { c.send(clientpb.Cmd_CMD_SEND_ACK, id, m); return true }
}

func code(cd clientpb.MsgCode) func(*fakeConn, uint32) bool { return ack(&clientpb.SendAck{Code: cd}) }

// okAck's seq is Held + 1 on a new device: a higher seq makes the SDK pull
// the gap, and that PULL would race the test's reads of the frames.
var (
	okAck  = ack(&clientpb.SendAck{Code: clientpb.MsgCode_MSG_CODE_OK, Conv: "s:app:a:b", Seq: 1, Ts: 30})
	hangUp = func(*fakeConn, uint32) bool { return false }
)

// sendReqs decodes the SENDs the fake read.
func sendReqs(t *testing.T, gs []got) []*clientpb.SendReq {
	t.Helper()
	var out []*clientpb.SendReq
	for _, g := range gs {
		var m clientpb.SendReq
		if g.cmd != clientpb.Cmd_CMD_SEND || proto.Unmarshal(g.body, &m) != nil {
			t.Fatalf("frame %v, want a SEND", g.cmd)
		}
		out = append(out, &m)
	}
	return out
}

// onlineClient starts a client against s and waits until it is online.
func onlineClient(t *testing.T, s *script) (*Client, *fakeGW) {
	t.Helper()
	f := newFake(t, s.serve)
	c, r := testClient(t, f, &MemStore{}, nil)
	c.Connect()
	expect(t, r.take(), EventConnecting, EventOnline)
	return c, f
}

var hi = Outgoing{ToUID: "b", Cmid: "m1", Body: []byte("hi")}

func TestSendRetriesRetryableCodesWithTheSameCmid(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{replies: []func(*fakeConn, uint32) bool{code(clientpb.MsgCode_MSG_CODE_OWNER_MISSING),
			code(clientpb.MsgCode_MSG_CODE_NOT_OWNER), code(clientpb.MsgCode_MSG_CODE_UNAVAILABLE), okAck}}
		c, _ := onlineClient(t, s)
		sent, err := c.Send(t.Context(), hi)
		if want := (Sent{Conv: "s:app:a:b", Cmid: "m1", Seq: 1, Ts: 30}); err != nil || sent != want {
			t.Fatalf("Send = %+v, %v; want %+v", sent, err, want)
		}
		gs := s.all()
		reqs := sendReqs(t, gs)
		if len(reqs) != 4 {
			t.Fatalf("%d SENDs, want 4", len(reqs))
		}
		for i, r := range reqs {
			if r.Cmid != "m1" || r.ToUid != "b" || string(r.Body) != "hi" {
				t.Fatalf("SEND %d = %v, want the same message", i, r)
			}
			if i > 0 {
				if gap := gs[i].at.Sub(gs[i-1].at); gap < time.Second || gap > 3*time.Second {
					t.Fatalf("gap %d = %v, want in [1s, 3s]", i, gap)
				}
			}
		}
	})
}

func TestSendStopsAtFinalCodes(t *testing.T) {
	for _, cd := range []clientpb.MsgCode{clientpb.MsgCode_MSG_CODE_NOT_MEMBER, clientpb.MsgCode_MSG_CODE_TOO_LARGE,
		clientpb.MsgCode_MSG_CODE_BAD_REQUEST, 99} {
		t.Run(cd.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &script{last: code(cd)}
				c, _ := onlineClient(t, s)
				_, err := c.Send(t.Context(), hi)
				var me *MsgError
				if !errors.As(err, &me) || me.Code != cd {
					t.Fatalf("Send = %v, want a MsgError with %v", err, cd)
				}
				synctest.Wait()
				if n := len(s.all()); n != 1 {
					t.Fatalf("%d SENDs, want 1", n)
				}
			})
		})
	}
}

func TestSendWaitsTheBusyRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		busy := func(c *fakeConn, id uint32) bool {
			c.send(clientpb.Cmd_CMD_BUSY, id, &clientpb.Busy{RetryAfterMs: 5000})
			return true
		}
		s := &script{replies: []func(*fakeConn, uint32) bool{busy, okAck}}
		c, _ := onlineClient(t, s)
		if _, err := c.Send(t.Context(), hi); err != nil {
			t.Fatal(err)
		}
		gs := s.all()
		if len(gs) != 2 || gs[1].at.Sub(gs[0].at) != 5*time.Second {
			t.Fatalf("%d SENDs, want 2 exactly 5s apart", len(gs))
		}
	})
}

func TestSendMakesACmidWhenEmpty(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{replies: []func(*fakeConn, uint32) bool{code(clientpb.MsgCode_MSG_CODE_UNAVAILABLE), okAck}}
		c, _ := onlineClient(t, s)
		sent, err := c.Send(t.Context(), Outgoing{ToUID: "b", Body: []byte("hi")})
		if err != nil {
			t.Fatal(err)
		}
		reqs := sendReqs(t, s.all())
		if _, herr := hex.DecodeString(sent.Cmid); len(sent.Cmid) != 32 || herr != nil {
			t.Fatalf("cmid %q, want 32 hex", sent.Cmid)
		}
		if len(reqs) != 2 || reqs[0].Cmid != sent.Cmid || reqs[1].Cmid != sent.Cmid {
			t.Fatalf("SENDs %v, want 2 with cmid %q", reqs, sent.Cmid)
		}
	})
}

func TestSendSurvivesAReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{replies: []func(*fakeConn, uint32) bool{hangUp, okAck}}
		c, _ := onlineClient(t, s)
		if _, err := c.Send(t.Context(), hi); err != nil {
			t.Fatal(err)
		}
		gs := s.all()
		reqs := sendReqs(t, gs)
		if len(gs) != 2 || gs[0].conn != 1 || gs[1].conn != 2 || reqs[0].Cmid != "m1" || reqs[1].Cmid != "m1" {
			t.Fatalf("SENDs %v on connections %d, %d; want m1 on 1 then on 2", reqs, gs[0].conn, gs[len(gs)-1].conn)
		}
	})
}

func TestSendWhileOfflineWaitsForTheConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{last: okAck}
		f := newFake(t, s.serve)
		c, _ := testClient(t, f, &MemStore{}, nil)
		done := make(chan error, 1)
		go func() {
			_, err := c.Send(t.Context(), hi)
			done <- err
		}()
		synctest.Wait()
		c.Connect()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if gs := s.all(); len(gs) != 1 || gs[0].conn != 1 {
			t.Fatalf("%d SENDs, want 1 on the first connection", len(gs))
		}
	})
}

func TestSendGivesUpWhenCtxEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{last: code(clientpb.MsgCode_MSG_CODE_UNAVAILABLE)}
		c, _ := onlineClient(t, s)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		_, err := c.Send(ctx, hi)
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "UNAVAILABLE") {
			t.Fatalf("Send = %v, want the deadline, naming UNAVAILABLE", err)
		}
	})
}

func TestSendAfterCloseIsErrClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{last: code(clientpb.MsgCode_MSG_CODE_UNAVAILABLE)}
		c, _ := onlineClient(t, s)
		done := make(chan error, 1)
		go func() {
			_, err := c.Send(t.Context(), hi)
			done <- err
		}()
		synctest.Wait() // Send waits to retry
		start := time.Now()
		c.Close()
		if err := <-done; !errors.Is(err, ErrClosed) || time.Since(start) != 0 {
			t.Fatalf("Send = %v after %v, want ErrClosed at once", err, time.Since(start))
		}
	})
}

func TestPullReturnsAPageAndRetriesUnavailable(t *testing.T) {
	pull := func(m *clientpb.PullResp) func(*fakeConn, uint32) bool {
		return func(c *fakeConn, id uint32) bool { c.send(clientpb.Cmd_CMD_PULL_RESP, id, m); return true }
	}
	synctest.Test(t, func(t *testing.T) {
		msgs := []*clientpb.Message{{Seq: 4, From: "a", Body: []byte("x")}, {Seq: 5, From: "b", Body: []byte("y")}}
		s := &script{replies: []func(*fakeConn, uint32) bool{
			pull(&clientpb.PullResp{Code: clientpb.MsgCode_MSG_CODE_UNAVAILABLE}),
			pull(&clientpb.PullResp{Code: clientpb.MsgCode_MSG_CODE_OK, Msgs: msgs, More: true}),
			pull(&clientpb.PullResp{Code: clientpb.MsgCode_MSG_CODE_NOT_MEMBER}),
		}}
		c, _ := onlineClient(t, s)
		p, err := c.Pull(t.Context(), "s:app:a:b", 3, 2)
		if err != nil || len(p.Msgs) != 2 || p.Msgs[0].Seq != 4 || p.Msgs[1].Seq != 5 || !p.More {
			t.Fatalf("Pull = %v, %v; want seq 4 and 5, more", p, err)
		}
		gs := s.all()
		if len(gs) != 2 {
			t.Fatalf("%d PULLs, want 2", len(gs))
		}
		for _, g := range gs {
			var m clientpb.PullReq
			if g.cmd != clientpb.Cmd_CMD_PULL || proto.Unmarshal(g.body, &m) != nil ||
				m.Conv != "s:app:a:b" || m.AfterSeq != 3 || m.Limit != 2 {
				t.Fatalf("PULL %v %v, want conv, after_seq 3, limit 2", g.cmd, &m)
			}
		}
		_, err = c.Pull(t.Context(), "s:app:a:b", 0, 0)
		var me *MsgError
		if !errors.As(err, &me) || me.Code != clientpb.MsgCode_MSG_CODE_NOT_MEMBER {
			t.Fatalf("Pull = %v, want a NOT_MEMBER MsgError", err)
		}
	})
}

// A Send waiting to retry ends at Logout: Logout cancels every pending retry.
func TestSendEndsAtLogout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{replies: []func(*fakeConn, uint32) bool{code(clientpb.MsgCode_MSG_CODE_UNAVAILABLE)}}
		c, _ := onlineClient(t, s)
		done := make(chan error, 1)
		go func() {
			_, err := c.Send(t.Context(), hi)
			done <- err
		}()
		synctest.Wait() // Send waits to retry
		c.Logout()
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, ErrLoggedOut) {
				t.Fatalf("Send = %v, want ErrLoggedOut", err)
			}
		default:
			t.Fatal("Send still waiting after Logout")
		}
	})
}

// A message sent as one account never goes out as the next one.
func TestSendDoesNotCrossSwitchAccount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &script{replies: []func(*fakeConn, uint32) bool{code(clientpb.MsgCode_MSG_CODE_UNAVAILABLE)}, last: okAck}
		c, _ := onlineClient(t, s)
		done := make(chan error, 1)
		go func() {
			_, err := c.Send(t.Context(), hi)
			done <- err
		}()
		synctest.Wait()
		c.SwitchAccount(func(context.Context, bool) (string, error) { return "tok-b", nil })
		if err := <-done; !errors.Is(err, ErrLoggedOut) {
			t.Fatalf("Send = %v, want ErrLoggedOut", err)
		}
		synctest.Wait()
		for _, g := range s.all() {
			if g.conn != 1 && g.cmd == clientpb.Cmd_CMD_SEND {
				t.Fatalf("SEND went out on connection %d, as the next account", g.conn)
			}
		}
	})
}
