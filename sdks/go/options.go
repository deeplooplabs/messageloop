package messageloopgo

import (
	"crypto/tls"
	"time"
)

// EncodingType represents the message encoding type.
type EncodingType int

const (
	// EncodingJSON uses JSON encoding (ProtoJSON for protobuf messages)
	EncodingJSON EncodingType = iota
	// EncodingProtobuf uses binary protobuf encoding
	EncodingProtobuf
)

// String returns the string representation of the encoding type.
func (e EncodingType) String() string {
	switch e {
	case EncodingJSON:
		return "json"
	case EncodingProtobuf:
		return "proto"
	default:
		return "json"
	}
}

// Subprotocol returns the WebSocket subprotocol for the encoding.
func (e EncodingType) Subprotocol() string {
	switch e {
	case EncodingJSON:
		return "messageloop+json"
	case EncodingProtobuf:
		return "messageloop+proto"
	default:
		return "messageloop+json"
	}
}

// Options contains client configuration options.
type Options struct {
	// Encoding is the message encoding type (JSON or Protobuf)
	Encoding EncodingType
	// DialTimeout is the timeout for establishing a connection
	DialTimeout time.Duration
	// ClientID is the client identifier
	ClientID string
	// ClientType is the type of client (e.g., "mobile", "web", "server")
	ClientType string
	// Token is the authentication token
	Token string
	// Version is the client version
	Version string
	// AutoSubscribe are channels to automatically subscribe to on connect
	AutoSubscribe []string
	// PingInterval is the interval between ping messages
	PingInterval time.Duration
	// PingTimeout is the timeout for waiting for a pong response
	PingTimeout time.Duration
	// RPCTimeout is the default timeout applied to RPC calls when the
	// caller's context does not carry a deadline. Zero disables the default.
	RPCTimeout time.Duration

	// AutoReconnect enables automatic reconnection on disconnect.
	AutoReconnect bool
	// ReconnectInitialDelay is the initial delay before the first reconnect attempt.
	ReconnectInitialDelay time.Duration
	// ReconnectMaxDelay is the maximum delay between reconnect attempts.
	ReconnectMaxDelay time.Duration
	// ReconnectBackoffFactor is the multiplier applied to the delay after each attempt.
	ReconnectBackoffFactor float64
	// ReconnectMaxAttempts is the maximum number of reconnect attempts (0 = unlimited).
	ReconnectMaxAttempts int
	// AllowRedirect lets the client act on the server's Redirect envelopes
	// (S1M-06): when true (the default) a reconnect after a Redirect waits at
	// least retry_after_ms and, when the Redirect carries an endpoint with the
	// same scheme as the current connection, dials that endpoint once before
	// returning to the original address. When false the retry_after delay is
	// still honored but the endpoint is ignored.
	AllowRedirect bool
	// DedupeByPosition suppresses duplicate publications by delivery position
	// (PRR-14, default false — see WithDedupeByPosition for the semantics).
	DedupeByPosition bool

	// TLSConfig is the TLS configuration used by DialQUIC, DialKCP and
	// DialGRPC. QUIC requires TLS 1.3; leave nil to use a default config
	// (NextProtos filled from Encoding). For DialGRPC a non-nil configuration
	// enables TLS (nil keeps the plaintext local path); the NextProtos and
	// MinVersion defaults above do not apply there. Combine with
	// InsecureSkipVerify for self-signed servers.
	TLSConfig *tls.Config
	// InsecureSkipVerify skips server certificate verification when TLS is
	// enabled (QUIC/KCP always; DialGRPC when a TLS configuration is set,
	// e.g. WithTLS). It does not enable TLS by itself, so the DialGRPC
	// default stays plaintext. Intended for local development against
	// self-signed servers.
	InsecureSkipVerify bool
}

// Option is a function that modifies Options.
type Option func(*Options)

// defaultOptions returns the default options.
func defaultOptions() *Options {
	return &Options{
		Encoding:               EncodingJSON,
		DialTimeout:            10 * time.Second,
		ClientID:               "",
		ClientType:             "sdk",
		Token:                  "",
		Version:                "2.0.0",
		AutoSubscribe:          nil,
		PingInterval:           30 * time.Second,
		PingTimeout:            10 * time.Second,
		RPCTimeout:             30 * time.Second,
		AutoReconnect:          false,
		ReconnectInitialDelay:  1 * time.Second,
		ReconnectMaxDelay:      30 * time.Second,
		ReconnectBackoffFactor: 2.0,
		ReconnectMaxAttempts:   0,
		AllowRedirect:          true,
		DedupeByPosition:       false,
	}
}

// WithEncoding sets the message encoding type.
func WithEncoding(enc EncodingType) Option {
	return func(o *Options) {
		o.Encoding = enc
	}
}

// WithDialTimeout sets the connection timeout.
func WithDialTimeout(timeout time.Duration) Option {
	return func(o *Options) {
		o.DialTimeout = timeout
	}
}

// WithClientID sets the client identifier.
func WithClientID(id string) Option {
	return func(o *Options) {
		o.ClientID = id
	}
}

// WithClientType sets the client type.
func WithClientType(clientType string) Option {
	return func(o *Options) {
		o.ClientType = clientType
	}
}

// WithToken sets the authentication token.
func WithToken(token string) Option {
	return func(o *Options) {
		o.Token = token
	}
}

// WithVersion sets the client version.
func WithVersion(version string) Option {
	return func(o *Options) {
		o.Version = version
	}
}

// WithAutoSubscribe sets channels to automatically subscribe to on connect.
func WithAutoSubscribe(channels ...string) Option {
	return func(o *Options) {
		o.AutoSubscribe = channels
	}
}

// WithPingInterval sets the interval between ping messages.
func WithPingInterval(interval time.Duration) Option {
	return func(o *Options) {
		o.PingInterval = interval
	}
}

// WithPingTimeout sets the timeout for waiting for a pong response.
func WithPingTimeout(timeout time.Duration) Option {
	return func(o *Options) {
		o.PingTimeout = timeout
	}
}

// WithRPCTimeout sets the default timeout applied to RPC calls when the
// caller's context has no deadline. Pass 0 to disable the default timeout.
func WithRPCTimeout(timeout time.Duration) Option {
	return func(o *Options) {
		o.RPCTimeout = timeout
	}
}

// WithAutoReconnect enables automatic reconnection with session resumption.
func WithAutoReconnect(enabled bool) Option {
	return func(o *Options) {
		o.AutoReconnect = enabled
	}
}

// WithReconnectBackoff configures the reconnection backoff parameters.
func WithReconnectBackoff(initial, max time.Duration, factor float64) Option {
	return func(o *Options) {
		o.ReconnectInitialDelay = initial
		o.ReconnectMaxDelay = max
		o.ReconnectBackoffFactor = factor
	}
}

// WithReconnectMaxAttempts sets the maximum number of reconnect attempts (0 = unlimited).
func WithReconnectMaxAttempts(max int) Option {
	return func(o *Options) {
		o.ReconnectMaxAttempts = max
	}
}

// WithAllowRedirect controls whether the client follows Redirect endpoint
// suggestions (S1M-06). The default is true; passing false keeps the
// retry_after delay but ignores the Redirect endpoint.
func WithAllowRedirect(enabled bool) Option {
	return func(o *Options) {
		o.AllowRedirect = enabled
	}
}

// WithDedupeByPosition enables optional deduplication of publications by
// delivery position (PRR-14). The default is off.
//
// When enabled, every publication message that carries a position is keyed by
// the triple (stream_epoch, channel, offset) — the same key the server's
// at-least-once delivery uses, not Message.id (the id is "<channel>-<offset>"
// and repeats after an epoch reset, and transient messages have no position).
// Within one epoch, a channel offset at or below the highest offset already
// delivered is suppressed, so server re-deliveries and replays of
// already-seen positions are delivered to OnMessage only once. Transient
// messages carry no position and are never deduplicated. The seen set lives
// in process memory for the client's lifetime (one high-water entry per
// (epoch, channel) — bounded, never persisted across restarts) and is
// deliberately not reset on reconnect: a resumed session's replay of
// already-delivered offsets is deduplicated too. The flip side: a deliberate
// full re-recover (WithFresh / WithRewind) of a channel whose offsets were
// already seen is suppressed as well.
func WithDedupeByPosition() Option {
	return func(o *Options) {
		o.DedupeByPosition = true
	}
}

// WithTLS enables TLS on a DialGRPC connection using the system root
// certificates. It is shorthand for WithTLSConfig(&tls.Config{}); the server
// name is taken from the dial address unless the configuration sets
// ServerName. QUIC/KCP already require a TLS configuration and ignore this.
func WithTLS() Option {
	return func(o *Options) {
		o.TLSConfig = &tls.Config{}
	}
}

// WithTLSConfig sets the TLS configuration used by DialQUIC, DialKCP and
// DialGRPC (system roots, a custom CA pool, client certificates and a
// ServerName override are all expressed here). For DialGRPC a non-nil
// configuration enables TLS; the configuration is cloned before use, so the
// caller's value is never mutated.
func WithTLSConfig(cfg *tls.Config) Option {
	return func(o *Options) {
		o.TLSConfig = cfg
	}
}

// WithInsecureSkipVerify skips TLS certificate verification when TLS is
// enabled (QUIC/KCP always; DialGRPC with WithTLS or WithTLSConfig). It does
// not enable TLS by itself: the DialGRPC default stays plaintext.
func WithInsecureSkipVerify() Option {
	return func(o *Options) {
		o.InsecureSkipVerify = true
	}
}
