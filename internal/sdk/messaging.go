package sdk

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/clientconn"
	"google.golang.org/protobuf/proto"
)

// Outgoing is a message to send: exactly one of Conv and ToUID (the server
// checks), a Cmid (empty: Send makes one, 32 hex), and Body.
type Outgoing struct {
	Conv, ToUID, Cmid string
	Body              []byte
}

// Sent is the server's acknowledgement; Cmid is the one used.
type Sent struct {
	Conv, Cmid string
	Seq, Ts    int64
}

// Pulled is one page of a conversation.
type Pulled struct {
	Msgs []*clientpb.Message
	More bool
}

// MsgError is a final result code: NOT_MEMBER, TOO_LARGE, BAD_REQUEST or a
// code this SDK does not know.
type MsgError struct{ Code clientpb.MsgCode }

func (e *MsgError) Error() string { return "sdk: " + e.Code.String() }

var errNotOnline = errors.New("sdk: not online")

// Send sends m and waits for its SendAck, retrying by the retry rule with the
// same cmid until ctx ends. A dedup hit returns the first seq.
func (c *Client) Send(ctx context.Context, m Outgoing) (Sent, error) {
	if m.Cmid == "" {
		m.Cmid = NewDeviceID()
	}
	account, err := c.accountDone()
	if err != nil {
		return Sent{}, err
	}
	req := &clientpb.SendReq{Conv: m.Conv, ToUid: m.ToUID, Cmid: m.Cmid, Body: m.Body}
	var sent Sent
	err = c.requestAs(ctx, account, clientpb.Cmd_CMD_SEND_ACK, clientpb.Cmd_CMD_SEND, req, func(f clientconn.Frame) (clientpb.MsgCode, error) {
		var ack clientpb.SendAck
		if err := f.Decode(&ack); err != nil {
			return 0, err
		}
		sent = Sent{Conv: ack.Conv, Cmid: m.Cmid, Seq: ack.Seq, Ts: ack.Ts}
		return ack.Code, nil
	})
	if err == nil {
		c.do(func() { c.sentSeq(account, sent.Conv, sent.Seq) })
	}
	return sent, err
}

// Pull returns the messages of conv after afterSeq, at most limit, retrying
// like Send. It is a history read: it does not move Held and its messages are
// not handed over by EventMessages; use Catchup to fetch what the device does
// not hold.
func (c *Client) Pull(ctx context.Context, conv string, afterSeq int64, limit uint32) (Pulled, error) {
	req := &clientpb.PullReq{Conv: conv, AfterSeq: afterSeq, Limit: limit}
	var page Pulled
	err := c.request(ctx, clientpb.Cmd_CMD_PULL_RESP, clientpb.Cmd_CMD_PULL, req, func(f clientconn.Frame) (clientpb.MsgCode, error) {
		var resp clientpb.PullResp
		if err := f.Decode(&resp); err != nil {
			return 0, err
		}
		page = Pulled{Msgs: resp.Msgs, More: resp.More}
		return resp.Code, nil
	})
	return page, err
}

// request runs the retry rule (spec: Errors): NOT_OWNER, OWNER_MISSING,
// UNAVAILABLE, a Busy, a lost connection, no reply and "not online" wait and
// retry with the same request; any other code is final. The wait is a
// sample of the retryable-reject window, or the Busy's retry_after capped at
// Backoff.Max. It ends when ctx ends, the Client is closed, or Logout or
// SwitchAccount runs (ErrLoggedOut).
func (c *Client) request(ctx context.Context, respCmd, cmd clientpb.Cmd, msg proto.Message,
	decode func(clientconn.Frame) (clientpb.MsgCode, error)) error {
	account, err := c.accountDone()
	if err != nil {
		return err
	}
	return c.requestAs(ctx, account, respCmd, cmd, msg, decode)
}

// requestAs is request for the account whose logout closes account: a
// request queued on the run loop takes its account there, so a Logout or
// SwitchAccount before it starts ends it with ErrLoggedOut.
func (c *Client) requestAs(ctx context.Context, account <-chan struct{}, respCmd, cmd clientpb.Cmd, msg proto.Message,
	decode func(clientconn.Frame) (clientpb.MsgCode, error)) error {
	var cause error
	gaveUp := func() error {
		if cause == nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w; last try: %v", ctx.Err(), cause)
	}
	for {
		if ctx.Err() != nil {
			return gaveUp()
		}
		a, err := c.conn()
		if err != nil {
			return err
		}
		select {
		case <-account: // a is the next account's connection, if any
			return ErrLoggedOut
		default:
		}
		wait := time.Duration(-1)
		if a == nil {
			cause = errNotOnline
		} else {
			f, err := a.call(ctx, c.cfg.RequestTimeout, cmd, msg)
			switch {
			case err != nil:
				if ctx.Err() != nil {
					return gaveUp()
				}
				cause = err
			case f.Cmd == clientpb.Cmd_CMD_BUSY:
				var b clientpb.Busy
				_ = f.Decode(&b) // undecodable: retry_after 0
				wait = min(time.Duration(b.RetryAfterMs)*time.Millisecond, c.cfg.Backoff.Max)
				cause = errors.New("sdk: busy")
			case f.Cmd != respCmd:
				return fmt.Errorf("sdk: %v answered with %v", cmd, f.Cmd)
			default:
				code, err := decode(f)
				switch {
				case err != nil:
					return fmt.Errorf("sdk: decode %v: %w", f.Cmd, err)
				case code == clientpb.MsgCode_MSG_CODE_OK:
					return nil
				case code == clientpb.MsgCode_MSG_CODE_NOT_OWNER, code == clientpb.MsgCode_MSG_CODE_OWNER_MISSING,
					code == clientpb.MsgCode_MSG_CODE_UNAVAILABLE:
					cause = &MsgError{Code: code}
				default:
					return &MsgError{Code: code}
				}
			}
		}
		if wait < 0 {
			ran := false
			c.do(func() { ran, wait = true, c.pol.w.Retryable.Sample(c.cfg.Rand) })
			if !ran {
				return ErrClosed
			}
		}
		t := time.NewTimer(wait)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return gaveUp()
		case <-c.done:
			t.Stop()
			return ErrClosed
		case <-account:
			t.Stop()
			return ErrLoggedOut
		}
	}
}
