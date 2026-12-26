package session

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestHeartbeatConfigReadDeadline pins the single read-deadline formula the
// WS, QUIC and KCP read loops resolve through ReadDeadline (previously three
// hand copies, each with its own per-transport test).
func TestHeartbeatConfigReadDeadline(t *testing.T) {
	assert := assert.New(t)
	cfg := func(idle, ping time.Duration) HeartbeatConfig {
		return HeartbeatConfig{IdleTimeout: idle, PingInterval: ping}
	}

	// Fully disabled heartbeat: 60s, configured wins.
	assert.Equal(60*time.Second, cfg(0, 0).ReadDeadline(0))
	assert.Equal(45*time.Second, cfg(0, 0).ReadDeadline(45*time.Second))

	// Floor is max(2*idle, 3*ping, 10s); configured may raise, never lower.
	assert.Equal(60*time.Second, cfg(30*time.Second, 0).ReadDeadline(20*time.Second))
	assert.Equal(2*time.Minute, cfg(30*time.Second, 0).ReadDeadline(2*time.Minute))
	assert.Equal(60*time.Second, cfg(0, 20*time.Second).ReadDeadline(0))
	assert.Equal(30*time.Second, cfg(15*time.Second, 5*time.Second).ReadDeadline(5*time.Second))
	assert.Equal(45*time.Second, cfg(15*time.Second, 5*time.Second).ReadDeadline(45*time.Second))
	assert.Equal(10*time.Second, cfg(0, time.Second).ReadDeadline(0))
}

// TestIdleTickPeriod pins the S1M-04 idle-probe period: IdleTimeout/4 so the
// detection window is ≤ 1.25× idle_timeout for second-scale configs, with a
// 250ms defensive floor, and 0 keeping the probe disabled.
func TestIdleTickPeriod(t *testing.T) {
	assert := assert.New(t)

	// Disabled idle timeout: no probe, semantics unchanged.
	assert.Zero(idleTickPeriod(0))
	assert.Zero(idleTickPeriod(-time.Second))

	// Quarter period for second-scale timeouts.
	assert.Equal(75*time.Second, idleTickPeriod(300*time.Second))
	assert.Equal(90*time.Second, idleTickPeriod(360*time.Second))
	assert.Equal(500*time.Millisecond, idleTickPeriod(2*time.Second))
	assert.Equal(250*time.Millisecond, idleTickPeriod(1*time.Second))

	// The 250ms floor defends against sub-second configurations.
	assert.Equal(250*time.Millisecond, idleTickPeriod(400*time.Millisecond))
	assert.Equal(250*time.Millisecond, idleTickPeriod(100*time.Millisecond))
}

// TestHeartbeatLoop_QuarterTickDetectsIdle wires the real heartbeat loop with
// a short idle timeout: the idle probe now ticks at idle/4 (floored to
// 250ms), so an inactive session is disconnected with 3511 well within one
// probe period after the timeout crosses.
func TestHeartbeatLoop_QuarterTickDetectsIdle(t *testing.T) {
	rt := newFakeRuntime()
	rt.heartbeat = NewHeartbeatManager(HeartbeatConfig{IdleTimeout: 100 * time.Millisecond})
	tr := &mockTransport{}
	client, _, err := NewClient(context.Background(), rt, tr, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-idle-tick", "user-1", "client-1")

	rt.heartbeat.Start(context.Background(), client)

	// Crossing at ~100ms; the next probe tick lands by ~350ms (floor period).
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		tr.mu.Lock()
		closed, code := tr.closed, tr.closeReason.Code
		tr.mu.Unlock()
		if closed {
			assert.Equal(t, uint32(3511), code, "idle detection must disconnect with 3511")
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("heartbeat loop never disconnected the idle session")
}

// TestHeartbeatManager_Start_DisabledStopsNothing pins the unchanged disable
// semantics: with both probes off, Start starts no loop and never closes the
// session.
func TestHeartbeatManager_Start_DisabledStopsNothing(t *testing.T) {
	rt := newFakeRuntime()
	rt.heartbeat = NewHeartbeatManager(HeartbeatConfig{})
	tr := &mockTransport{}
	client, _, err := NewClient(context.Background(), rt, tr, JSONMarshaler{})
	require.NoError(t, err)
	client.ForceTestIDs("sess-idle-off", "user-1", "client-1")

	rt.heartbeat.Start(context.Background(), client)

	time.Sleep(150 * time.Millisecond)
	tr.mu.Lock()
	closed := tr.closed
	tr.mu.Unlock()
	assert.False(t, closed, "a fully disabled heartbeat must never disconnect the session")
}
