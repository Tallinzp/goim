package gateway

import "context"

// missingItem is a connection waiting for a one-entry chunk after msg
// answered OWNER_MISSING (messaging spec: Send path step 1).
type missingItem struct {
	ls *loopState
	id uint64
}

// queueMissing runs on c's loop after an OWNER_MISSING SendAck. A connection
// already queued or in a chunk is coalesced: that chunk does the same work.
func (g *Gateway) queueMissing(c *Conn) {
	if c.missingQueued || c.inChunk {
		g.m.MissingReconciles.WithLabelValues("coalesced").Inc()
		return
	}
	select {
	case g.missing <- missingItem{c.ls, c.id}:
		c.missingQueued = true
	default:
		g.m.MissingReconciles.WithLabelValues("dropped").Inc()
	}
}

// runMissing sends one-entry chunks: one Reconcile entry each, outside any
// pass, with no ReconcileEnd. It takes a slot before an item, so items wait
// in the queue and its cap counts them. A REFUSED entry or a failed call is
// not retried: the client's resend gets OWNER_MISSING again.
func (r *reconciler) runMissing(ctx context.Context) {
	g := r.g
	slots := make(chan struct{}, g.cfg.Reconcile.MissingInFlight)
	for {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		var it missingItem
		select {
		case it = <-g.missing:
		case <-ctx.Done():
			return
		}
		free := func() { <-slots }
		ls := it.ls
		err := ls.loop().Execute(func() {
			var b built
			id := g.chunkSeq.Add(1)
			if c := ls.conns[it.id]; c != nil {
				c.missingQueued = false
				if !g.draining.Load() {
					b = g.buildChunk(ls, id, []passItem{{id: it.id}}, false)
				}
			}
			if len(b.ids) == 0 {
				g.m.MissingReconciles.WithLabelValues("skipped").Inc()
				free()
				return
			}
			g.m.MissingReconciles.WithLabelValues("sent").Inc()
			go func() {
				defer free()
				r.call(ctx, ls, id, b)
			}()
		})
		if err != nil {
			free()
		}
	}
}
