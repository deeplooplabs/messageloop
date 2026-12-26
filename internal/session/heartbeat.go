package session

import (
	"context"
	"math/rand"
	"time"

	clientpb "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/client/v2"
)

// HeartbeatConfig contains parsed heartbeat configuration durations.
type HeartbeatConfig struct {
	IdleTimeout  time.Duration
	PingInterval time.Duration
	PingTimeout  time.Duration
}

// ReadDeadline computes the transport read deadline derived from this
// heartbeat configuration. The probing window (idle check plus ping
// deadline) must never be cut short by the read deadline, so the floor is
// max(2*idle, 3*ping, 10s); an explicit configured value may raise but
// never lower it. With heartbeat fully disabled (idle == 0 && ping == 0)
// the deadline is the configured value or 60s.
//
// This is the single implementation of the formula: the WS, QUIC and KCP
// read loops all resolve their deadline here (previously three hand copies
// whose only coupling was "the rules match the WebSocket handler").
func (c HeartbeatConfig) ReadDeadline(configured time.Duration) time.Duration {
	idle, ping := c.IdleTimeout, c.PingInterval
	if idle == 0 && ping == 0 {
		if configured > 0 {
			return configured
		}
		return 60 * time.Second
	}
	floor := 10 * time.Second
	if t := 2 * idle; t > floor {
		floor = t
	}
	if t := 3 * ping; t > floor {
		floor = t
	}
	if configured > floor {
		return configured
	}
	return floor
}

// idleTickFloor bounds the idle-probe period from below (S1M-04): a
// second-scale idle_timeout would otherwise divide to a zero or sub-tick
// period. 0 disables the probe entirely (IdleTimeout == 0 semantics
// unchanged).
const idleTickFloor = 250 * time.Millisecond

// idleTickPeriod is the heartbeatLoop's idle-probe period (S1M-04, design
// §2.1 #13): IdleTimeout / 4 (floored at idleTickFloor) instead of the full
// idle_timeout, so the actual detection window shrinks from 1–2× idle_timeout
// to ≤ 1.25× (a frame may arrive just after a tick and be detected at the
// next tick one period later). 0 keeps the probe disabled.
func idleTickPeriod(idle time.Duration) time.Duration {
	if idle <= 0 {
		return 0
	}
	period := idle / 4
	if period < idleTickFloor {
		period = idleTickFloor
	}
	return period
}

// HeartbeatManager manages client heartbeat monitoring.
type HeartbeatManager struct {
	config HeartbeatConfig
	// jitter scales ping intervals to 0.8~1.2 of their value so that
	// thousands of connections armed at the same moment do not ping in a
	// synchronized burst. Field (not package var) so tests can pin it
	// deterministically before Start; it is only written before the loop
	// goroutine starts and read by that single goroutine.
	jitter func(time.Duration) time.Duration
}

// defaultJitter is the production jitter function: 0.8~1.2 of the interval.
func defaultJitter(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.8 + 0.4*rand.Float64()))
}

// NewHeartbeatManager creates a new HeartbeatManager with the given config.
func NewHeartbeatManager(cfg HeartbeatConfig) *HeartbeatManager {
	return &HeartbeatManager{
		config: cfg,
		jitter: defaultJitter,
	}
}

// Start starts the heartbeat goroutine for a client session. It starts
// nothing only when both the idle timeout and server pings are disabled:
// a ping-only configuration (idle=0, ping_interval>0) still needs the loop
// to send pings and arm ping deadlines.
func (hm *HeartbeatManager) Start(ctx context.Context, client *Client) {
	if hm.config.IdleTimeout == 0 && hm.config.PingInterval == 0 {
		return
	}

	heartbeatCtx, cancel := context.WithCancel(ctx)
	client.setHeartbeatCancel(cancel)

	go hm.heartbeatLoop(heartbeatCtx, client)
}

// heartbeatLoop manages the heartbeat timers for a client.
//
// Strategy B (KD-14): every server ping arms a one-shot pingDeadline; the
// deadline fires at ping_timeout and disconnects with 3511 without waiting
// for the next ping tick or the idle check. Any inbound frame stops the
// pending deadline (HandleMessage), so traffic is as good as a pong.
func (hm *HeartbeatManager) heartbeatLoop(ctx context.Context, client *Client) {
	client.ResetActivity()

	// idleTicker exists only when an idle timeout is configured. It ticks at
	// IdleTimeout/4 (S1M-04): the loop only acts when time.Since(lastActivity)
	// exceeds the full timeout, so the probe period bounds the detection
	// overshoot — at a quarter period the window is ≤ 1.25× idle_timeout.
	var idleTicker *time.Ticker
	var idleCh <-chan time.Time
	if period := idleTickPeriod(hm.config.IdleTimeout); period > 0 {
		idleTicker = time.NewTicker(period)
		defer idleTicker.Stop()
		idleCh = idleTicker.C
	}

	// pingTimer fires one (jittered) interval after the last ping. The first
	// ping lands one interval after connect — never immediately — so a
	// connect burst is not amplified into a ping burst.
	var pingTimer *time.Timer
	var pingCh <-chan time.Time
	if hm.config.PingInterval > 0 {
		pingTimer = time.NewTimer(hm.jitter(hm.config.PingInterval))
		pingCh = pingTimer.C
		defer pingTimer.Stop()
	}

	for {
		select {
		case <-ctx.Done():
			return

		case <-pingCh:
			pingTimer.Reset(hm.jitter(hm.config.PingInterval))
			client.mu.Lock()
			closed := client.state == SessionClosed
			client.mu.Unlock()
			if closed {
				return
			}
			// Arm the one-shot deadline BEFORE sending the ping: a reply
			// racing the send (sub-RTT pongs, pipelined clients) must find
			// the deadline already armed — arming afterwards lets the reply
			// slip past an unarmed deadline and the stale one then fires a
			// false 3511. A previous deadline that is still armed (the
			// earlier ping was never answered) is replaced by this ping's
			// deadline.
			client.armPingDeadline(hm.config.PingTimeout)
			if err := client.Send(ctx, MakeOutboundMessage(nil, func(out *clientpb.OutboundMessage) {
				out.Envelope = &clientpb.OutboundMessage_Ping{
					Ping: &clientpb.Ping{},
				}
			})); err != nil {
				// The session is going away; disarm the deadline armed for
				// this ping so it cannot fire on the way out.
				client.mu.Lock()
				if client.pingDeadline != nil {
					client.pingDeadline.Stop()
					client.pingDeadline = nil
				}
				client.mu.Unlock()
				continue
			}

		case <-idleCh:
			client.mu.Lock()
			idle := time.Since(client.lastActivity) > hm.config.IdleTimeout
			if idle {
				client.mu.Unlock()
				client.disconnectHeartbeatTimeout()
				return
			}
			client.mu.Unlock()
		}
	}
}

// armPingDeadline arms the one-shot response deadline for the last outbound
// ping. When no inbound frame (not only a pong) arrives within timeout the
// connection is disconnected with 3511 immediately — strategy B, it does not
// wait for the next ping tick or the idle check.
func (c *Client) armPingDeadline(timeout time.Duration) {
	if timeout <= 0 {
		return
	}
	var deadline *time.Timer
	deadline = time.AfterFunc(timeout, func() {
		// The pointer compare disarms a deadline that was replaced by a newer
		// ping or already cancelled by inbound traffic; the status check
		// keeps the callback from firing after any other close path.
		c.mu.Lock()
		fired := c.pingDeadline == deadline && c.state != SessionClosed
		if fired {
			c.pingDeadline = nil
		}
		c.mu.Unlock()
		if !fired {
			return
		}
		c.disconnectHeartbeatTimeout()
	})
	c.mu.Lock()
	if c.pingDeadline != nil {
		c.pingDeadline.Stop()
	}
	c.pingDeadline = deadline
	c.mu.Unlock()
}

// disconnectHeartbeatTimeout closes the client with DisconnectIdleTimeout
// (3511) and counts the disconnect in heartbeat_idle_disconnects_total. The
// CAS guard ensures that when the ping deadline and the idle ticker race
// (ping_timeout ≈ idle), exactly one caller issues the close and counts.
func (c *Client) disconnectHeartbeatTimeout() {
	if !c.heartbeatDisconnectOnce.CompareAndSwap(false, true) {
		return
	}
	_ = c.Close(DisconnectIdleTimeout)
	if c.rt.Metrics() != nil {
		c.rt.Metrics().HeartbeatIdleDisconnects.Inc()
	}
}

// Config returns the heartbeat configuration.
func (hm *HeartbeatManager) Config() HeartbeatConfig {
	return hm.config
}
