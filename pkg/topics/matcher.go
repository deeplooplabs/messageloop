package topics

import (
	"errors"
	"reflect"
	"strings"
)

const (
	delimiter = "."
	wildcard  = "*"
	// multiWildcard matches zero or more segments and is only valid as the
	// final segment of a pattern (MQTT-style suffix wildcard).
	multiWildcard = "**"
	empty         = ""
	// segmentMaxLen bounds each literal topic segment. Together with the
	// charset it keeps hub and Redis key derivations predictable.
	segmentMaxLen = 64
	// topicMaxLen bounds the whole topic, channel or pattern string at both
	// validation entry points (ValidateTopic and ValidateChannel each gate
	// their own input).
	topicMaxLen = 255
)

// validSegment reports whether seg is a legal literal topic segment: 1 to 64
// bytes from [A-Za-z0-9_-].
func validSegment(seg string) bool {
	if len(seg) == 0 || len(seg) > segmentMaxLen {
		return false
	}
	for i := 0; i < len(seg); i++ {
		c := seg[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9':
			// letter or digit
		case c == '_' || c == '-':
			// underscore or dash
		default:
			return false
		}
	}
	return true
}

// SplitSegments splits a topic, pattern or channel into its segments. Both
// delimiter (".") and NSDelimiter (":") separate segments, so the namespaced
// channel "acme:chat.room1" is the three segments [acme, chat, room1].
// Unlike strings.FieldsFunc, consecutive delimiters yield empty segments,
// preserving the invalid-topic detection in validTopic and matchCriteria.
func SplitSegments(s string) []string {
	segs := make([]string, 0, strings.Count(s, delimiter)+strings.Count(s, NSDelimiter)+1)
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == delimiter[0] || s[i] == NSDelimiter[0] {
			segs = append(segs, s[start:i])
			start = i + 1
		}
	}
	return append(segs, s[start:])
}

// IsWildcard reports whether the channel pattern contains a wildcard
// character. It is the routing predicate callers use to send a subscription
// to the matcher instead of the exact-channel path; full pattern validity
// is ValidateTopic's job. Under the validated grammar a "*" can only appear
// as a complete segment, so for validated input this is equivalent to
// "carries a wildcard segment".
func IsWildcard(ch string) bool {
	return strings.Contains(ch, wildcard)
}

// ErrBadTopic is returned when a topic is rejected: it is empty, longer than
// topicMaxLen bytes, contains explicit empty segments (e.g. "a.", ".a",
// "a..b"), contains a segment with characters outside [A-Za-z0-9_-] (e.g.
// "a/b", "a b"), a segment longer than segmentMaxLen bytes, or "*" not as a
// complete segment (e.g. "a*b", "a**b"), or "**" outside the complete final
// segment (e.g. "a.**.b").
var ErrBadTopic = errors.New("topic does not fit within topic space")

// ErrBadSubscriber is returned by Subscribe when sub cannot be used as a map
// key. Matcher implementations store subscribers in maps, so non-comparable
// values are rejected up front instead of panicking mid-operation.
var ErrBadSubscriber = errors.New("subscriber is not comparable")

// Subscriber is a value associated with a subscription.
//
// Subscribers must be comparable: implementations store them in maps and use
// them as keys. Non-comparable values are rejected by Subscribe with
// ErrBadSubscriber. A nil Subscriber is allowed.
type Subscriber interface{}

// Subscription represents a topic subscription. It is only valid for the
// Matcher that created it.
type Subscription struct {
	Topic      string
	Subscriber Subscriber
}

// Matcher contains topic subscriptions and performs matches on them.
//
// Topics are lists of segments separated by "." or ":" (e.g.
// "forex.eur", "acme:chat.room1", "*", "a.b.c"). A literal segment carries
// 1-64 bytes from [A-Za-z0-9_-]; the whole topic is bounded at 255 bytes.
// The single segment "*" is a
// wildcard matching exactly one segment. The final segment "**" is a multi-segment wildcard matching zero
// or more segments (MQTT-style suffix wildcard): "a.**" matches "a", "a.b"
// and "a.b.c", and a bare "**" matches every topic. "*" or "**" anywhere
// else (middle position like "a.**.b" or embedded like "a*b"/"a**b") is
// rejected. The empty topic, topics with explicit empty segments ("a.",
// ".a", "a..b") and topics whose segments fail the literal grammar are
// rejected by Subscribe with ErrBadTopic
// and never match in Lookup. Segment count is significant for everything but
// a trailing "**": "a" does not match "a.b".
//
// Subscribe is idempotent per (topic, Subscriber): subscribing the same
// subscriber to the same topic twice is a no-op, and one Unsubscribe removes
// it. (This was once per-implementation behavior; the retired comparison
// families — naive, trie, inverted bitmap, optimized inverted bitmap —
// documented divergent multi-subscription semantics here. One adapter, one
// contract.)
//
// Unsubscribe is idempotent: calling it twice with the same Subscription, or
// with a nil Subscription, is a no-op.
type Matcher interface {
	// Subscribe adds the Subscriber to the topic and returns a Subscription.
	Subscribe(topic string, sub Subscriber) (*Subscription, error)

	// Unsubscribe removes the Subscription. It is idempotent and safe to call
	// with a nil Subscription.
	Unsubscribe(sub *Subscription)

	// Lookup returns the Subscribers for the given topic.
	Lookup(topic string) []Subscriber
}

// ValidateTopic reports whether topic is a valid channel or subscription
// pattern: a non-empty list of segments separated by "." or ":", each either
// a literal segment (1-64 bytes from [A-Za-z0-9_-]), a complete "*" or —
// only in final position — a complete "**", with the whole string bounded at
// 255 bytes. It is the single grammar
// validation entry point shared by the matchers, the hub's exact-subscription
// path and the broker publish paths; the namespace grammar (ValidateChannel)
// layers on top of it at the session boundary.
func ValidateTopic(topic string) error {
	if !validTopic(topic) {
		return ErrBadTopic
	}
	return nil
}

// validTopic reports whether topic is a non-empty list of segments separated
// by "." or ":", each either a literal segment (validSegment), a complete
// "*" segment in any position, or a complete "**" segment in final position.
// Embedded wildcards ("a*b", "a**b") and segments with any other characters
// ("a/b", "a b") are rejected; the whole string is bounded at topicMaxLen
// bytes.
func validTopic(topic string) bool {
	if len(topic) == 0 || len(topic) > topicMaxLen {
		return false
	}
	constituents := SplitSegments(topic)
	last := len(constituents) - 1
	for i, constituent := range constituents {
		switch constituent {
		case wildcard:
			// A complete single-star segment is legal in any position.
		case multiWildcard:
			if i != last {
				return false
			}
		default:
			// Empty segments fail validSegment too.
			if !validSegment(constituent) {
				return false
			}
		}
	}
	return true
}

// validateSubscriber reports whether sub can be stored as a map key.
func validateSubscriber(sub Subscriber) error {
	if sub != nil && !reflect.TypeOf(sub).Comparable() {
		return ErrBadSubscriber
	}
	return nil
}

// Match reports whether the subscription pattern matches the concrete topic.
// It is the exported form of matchCriteria — the single pattern-matching
// implementation shared by every caller (e.g. sessionCoversChannel); there is
// no second glob dialect.
func Match(pattern, topic string) bool {
	return matchCriteria(pattern, topic)
}

// matchCriteria reports whether the subscription pattern (pattern) matches
// the concrete topic (topic). pattern may contain single-segment "*"
// wildcards and a trailing "**" multi-segment wildcard; topic must be
// literal. Without "**" both sides must have the same number of segments;
// with a trailing "**" the pattern's leading segments must match the topic's
// first segments and the rest of the topic is absorbed (zero or more
// segments). A topic with explicit empty segments never matches.
func matchCriteria(pattern, topic string) bool {
	patternConstituents := SplitSegments(pattern)
	topicConstituents := SplitSegments(topic)

	for _, constituent := range topicConstituents {
		if constituent == empty {
			return false
		}
	}

	multi := false
	if n := len(patternConstituents); n > 0 && patternConstituents[n-1] == multiWildcard {
		patternConstituents = patternConstituents[:n-1]
		multi = true
	}

	if multi {
		if len(topicConstituents) < len(patternConstituents) {
			return false
		}
		topicConstituents = topicConstituents[:len(patternConstituents)]
	}

	if len(patternConstituents) != len(topicConstituents) {
		return false
	}

	for i, constituent := range topicConstituents {
		if constituent != patternConstituents[i] && patternConstituents[i] != wildcard {
			return false
		}
	}

	return true
}
