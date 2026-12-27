package messageloopgo

import (
	"context"
	"fmt"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
	sharedv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/shared/v2"
)

// SubRefreshItem is one entry of a SubRefresh request (PRR-12 / D13-A): a
// channel paired with that channel's refreshed subscription token, which the
// server forwards to the authorization backend instead of the subscribe-time
// token.
type SubRefreshItem struct {
	// Channel is the exact channel to re-validate; empty and wildcard names
	// are rejected by the server as per-item soft errors.
	Channel string
	// Token is the channel's refreshed subscription token; empty means the
	// client has no token to carry and the re-validation runs without one.
	Token string
}

// SubRefreshAck is the server's answer to a SubRefresh request (PRR-12).
// The request is always acked: per-item input rejections and backend
// failures travel as separate top-level error frames (surfaced on OnError),
// never as a failed call.
type SubRefreshAck struct {
	// Revoked lists the channels this refresh revoked (proxy ACL denials
	// only); every other channel keeps its subscription, including channels
	// whose re-validation hit a backend failure.
	Revoked []string
}

// subRefreshAckFromPB converts a protocol SubRefreshAck to the SDK type.
func subRefreshAckFromPB(a *clientpb.SubRefreshAck) *SubRefreshAck {
	return &SubRefreshAck{
		Revoked: append([]string(nil), a.GetRevoked()...),
	}
}

// SubRefresh asks the server to re-validate the subscriptions for the given
// channel/token items (e.g. after an ACL change on the backend) and waits
// for the ack (PRR-12). Each item's refreshed token is re-checked by the
// authorization backend. The ack's Revoked lists the channels the server
// revoked (proxy ACL denials) — those also arrive as an Unsubscribed
// notification with reason ACL_REVOKED (PRR-11). A backend failure keeps the
// subscription and is reported as a top-level PROXY_ERROR frame on OnError,
// never as revocation. The wait happens on the caller's goroutine, so it
// must not be invoked synchronously from receive-loop callbacks; disconnect
// and Close fail the pending call.
func (c *client) SubRefresh(ctx context.Context, items []SubRefreshItem) (*SubRefreshAck, error) {
	if !c.connected.Load() {
		return nil, fmt.Errorf("not connected")
	}

	id := c.generateID()
	rp := &rpcPending{ch: make(chan *clientpb.OutboundMessage, 1)}

	// Register the pending refresh before sending so the ack can never be
	// missed between the send and the registration.
	c.pendingSubRefreshMu.Lock()
	c.pendingSubRefresh[id] = rp
	c.pendingSubRefreshMu.Unlock()
	defer func() {
		c.pendingSubRefreshMu.Lock()
		delete(c.pendingSubRefresh, id)
		c.pendingSubRefreshMu.Unlock()
		rp.close()
	}()

	pbItems := make([]*clientpb.SubRefreshItem, 0, len(items))
	for _, item := range items {
		pbItems = append(pbItems, &clientpb.SubRefreshItem{
			Channel: item.Channel,
			Token:   item.Token,
		})
	}
	msg := &clientpb.InboundMessage{
		Id: id,
		Envelope: &clientpb.InboundMessage_SubRefresh{
			SubRefresh: &clientpb.SubRefresh{Items: pbItems},
		},
	}

	c.mu.RLock()
	trans := c.transport
	c.mu.RUnlock()
	if err := trans.Send(c.ctx, msg); err != nil {
		return nil, fmt.Errorf("sub refresh failed: %w", err)
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case outMsg := <-rp.ch:
		if outMsg == nil {
			return nil, fmt.Errorf("sub refresh failed: no response")
		}
		// Per-item input rejections and backend failures arrive as separate
		// top-level error frames; the ack itself always carries the outcome.
		ack := outMsg.GetSubRefreshAck()
		if ack == nil {
			return nil, fmt.Errorf("sub refresh failed: no ack")
		}
		return subRefreshAckFromPB(ack), nil
	}
}

// deliverSubRefreshAck routes a SubRefreshAck envelope whose id matches a
// pending SubRefresh to the waiting caller, and removes the entry. It
// reports whether the message was routed. Delivery is non-blocking and
// happens under the pending write lock, mirroring deliverPresence.
func (c *client) deliverSubRefreshAck(id string, ack *clientpb.SubRefreshAck) bool {
	c.pendingSubRefreshMu.Lock()
	rp, ok := c.pendingSubRefresh[id]
	if ok {
		delete(c.pendingSubRefresh, id)
	}
	c.pendingSubRefreshMu.Unlock()
	if !ok {
		return false
	}
	select {
	case rp.ch <- &clientpb.OutboundMessage{
		Envelope: &clientpb.OutboundMessage_SubRefreshAck{SubRefreshAck: ack},
	}:
	default:
	}
	return ok
}

// rejectPendingSubRefresh fails all pending SubRefresh calls when the
// connection is lost before their ack arrives.
func (c *client) rejectPendingSubRefresh(err error) {
	c.pendingSubRefreshMu.Lock()
	for id, rp := range c.pendingSubRefresh {
		delete(c.pendingSubRefresh, id)
		select {
		case rp.ch <- &clientpb.OutboundMessage{
			Envelope: &clientpb.OutboundMessage_Error{
				Error: &sharedv2.Error{
					Code:    "INTERNAL_ERROR",
					Type:    "server_error",
					Message: "connection lost before sub refresh ack: " + err.Error(),
				},
			},
		}:
		default:
		}
	}
	c.pendingSubRefreshMu.Unlock()
}
