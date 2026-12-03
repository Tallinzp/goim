package sdk

import (
	"context"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/clientconn"
	"google.golang.org/protobuf/proto"
)

// GroupResult is a group call's answer. Seq is the system message's seq;
// 0 means the group was already as asked: no message was written by this
// answer (an earlier try of the same call may have written one: an add or a
// leave resent after a lost answer gets 0).
type GroupResult struct {
	Conv    string
	Seq, Ts int64
}

// GroupCreate makes a group of the user (its owner) and uids. It retries
// by the retry rule with the same request (one cmid per call), so a resend
// finds the same group.
func (c *Client) GroupCreate(ctx context.Context, uids []string) (GroupResult, error) {
	return c.group(ctx, clientpb.Cmd_CMD_GROUP_CREATE, &clientpb.GroupCreate{Uids: uids, Cmid: NewDeviceID()})
}

// GroupAdd adds uids to the group conv; any member may add.
func (c *Client) GroupAdd(ctx context.Context, conv string, uids []string) (GroupResult, error) {
	return c.group(ctx, clientpb.Cmd_CMD_GROUP_ADD, &clientpb.GroupAdd{Conv: conv, Uids: uids})
}

// GroupLeave takes the user out of the group conv.
func (c *Client) GroupLeave(ctx context.Context, conv string) (GroupResult, error) {
	return c.group(ctx, clientpb.Cmd_CMD_GROUP_LEAVE, &clientpb.GroupLeave{Conv: conv})
}

// GroupRemove needs the owner; another member gets *MsgError NOT_GROUP_OWNER.
func (c *Client) GroupRemove(ctx context.Context, conv, uid string) (GroupResult, error) {
	return c.group(ctx, clientpb.Cmd_CMD_GROUP_REMOVE, &clientpb.GroupRemove{Conv: conv, Uid: uid})
}

// group sends cmd with req by the retry rule and, on a written system
// message, steps Held like Send: the caller's connection gets no notify for it.
func (c *Client) group(ctx context.Context, cmd clientpb.Cmd, req proto.Message) (GroupResult, error) {
	account, err := c.accountDone()
	if err != nil {
		return GroupResult{}, err
	}
	var res GroupResult // each answer overwrites it; only an OK's is returned
	err = c.requestAs(ctx, account, clientpb.Cmd_CMD_GROUP_RESP, cmd, req, func(f clientconn.Frame) (clientpb.MsgCode, error) {
		var resp clientpb.GroupResp
		if err := f.Decode(&resp); err != nil {
			return 0, err
		}
		res = GroupResult{Conv: resp.Conv, Seq: resp.Seq, Ts: resp.Ts}
		return resp.Code, nil
	})
	if err != nil {
		return GroupResult{}, err
	}
	if res.Seq > 0 {
		c.do(func() { c.sentSeq(account, res.Conv, res.Seq) })
	}
	return res, nil
}
