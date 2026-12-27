package messageloopgo

import (
	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// SubscribedEntry is one subscription the server added on its own
// initiative (PRR-11), as the server stores it: the channel plus the flags
// of the stored entry. Request-time replay hints (recover / cursor / fresh /
// rewind / since_time) are not part of a stored subscription and are absent
// here.
type SubscribedEntry struct {
	// Channel is the subscribed channel, exactly as stored (a wildcard
	// pattern names the pattern itself).
	Channel string
	// Ephemeral is the stored subscription's ephemeral flag.
	Ephemeral bool
}

// SubscriptionChange reports one server-initiated subscription change
// (PRR-11): the Server API added or removed a subscription of this session,
// or a SubRefresh re-validation revoked one. Client-initiated subscribe and
// unsubscribe never produce one — their own ack envelopes cover them.
type SubscriptionChange struct {
	// Subscribed is true when subscriptions were added (the subscribed
	// envelope) and false when channels were removed (the unsubscribed
	// envelope).
	Subscribed bool
	// Reason is the wire SubscriptionReason: SERVER_API for a Server API
	// Subscribe / Unsubscribe, ACL_REVOKED for a SubRefresh revocation.
	Reason clientpb.SubscriptionReason
	// Subscriptions lists the added subscriptions (server-side entries);
	// populated when Subscribed is true.
	Subscriptions []SubscribedEntry
	// Channels lists the removed channels; populated when Subscribed is
	// false.
	Channels []string
}

// subscribedChangeFromPB converts a protocol Subscribed to the SDK type.
func subscribedChangeFromPB(s *clientpb.Subscribed) SubscriptionChange {
	out := SubscriptionChange{
		Subscribed: true,
		Reason:     s.GetReason(),
	}
	for _, sub := range s.GetSubscriptions() {
		out.Subscriptions = append(out.Subscriptions, SubscribedEntry{
			Channel:   sub.GetChannel(),
			Ephemeral: sub.GetEphemeral(),
		})
	}
	return out
}

// unsubscribedChangeFromPB converts a protocol Unsubscribed to the SDK type.
func unsubscribedChangeFromPB(u *clientpb.Unsubscribed) SubscriptionChange {
	return SubscriptionChange{
		Subscribed: false,
		Reason:     u.GetReason(),
		Channels:   append([]string(nil), u.GetChannels()...),
	}
}
