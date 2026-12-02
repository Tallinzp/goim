package sdk

import (
	"errors"

	"github.com/Tallinzp/goim/api/clientpb"
)

// onNotify applies the gap rule to one NOTIFY: a seq the device holds is
// ignored; the next seq, with its message inline, is handed to the app; any
// other seq is queued for a pull. A conversation the index never synced
// starts a sync. Run loop only.
func (c *Client) onNotify(n *clientpb.Notify) {
	conv, seq := n.GetConv(), n.GetSeq()
	if conv == "" || seq <= 0 {
		c.emit(Event{Kind: EventAnomaly, Err: errors.New("sdk: bad NOTIFY")})
		return
	}
	if c.st.Index.Convs == nil {
		c.st.Index.Convs = make(map[string]ConvState)
	}
	s := c.st.Index.Convs[conv]
	// A sync in flight may not know the conversation yet, but one sync at a
	// time is enough for a burst; the entry's V stays 0 until a page has it.
	if s.V == 0 && !c.cfg.NoAutoSync && !c.syncRunning {
		c.triggerSync(nil)
	}
	s.Last = max(s.Last, seq)
	held := s.Held
	msg := n.GetMsg()
	inline := msg != nil && msg.Seq == seq && seq == held+1
	if inline {
		s.Held = seq
	}
	c.st.Index.Convs[conv] = s
	switch {
	case seq <= held:
	case inline:
		c.save()
		c.emit(Event{Kind: EventMessages, Conv: conv, Msgs: []*clientpb.Message{msg}})
	default:
		c.queuePull(conv, seq)
	}
}

// queuePull asks for conv to be pulled up to at least seq. Run loop only.
func (c *Client) queuePull(conv string, seq int64) {
	if c.pullWant == nil {
		c.pullWant = make(map[string]int64)
	}
	c.pullWant[conv] = max(c.pullWant[conv], seq)
}
