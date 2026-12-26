package session

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSession_DetachFlushesOffsetsOnce pins the S1M-13 detach hook (写入面
// 一, design §3.2:242): a Detach of an Attached session drives exactly one
// FlushSessionOffsets call, after the state flip (the runtime sees the
// session's subscriptions while the hub still hosts them). A second Detach
// (or a Detach of a non-Attached session) is a no-op and must not call the
// runtime again.
func TestSession_DetachFlushesOffsetsOnce(t *testing.T) {
	ctx := context.Background()
	rt := newFakeRuntime()
	transport := newScriptedTransport()
	transport.unblock()
	sess, _, err := NewClient(ctx, rt, transport, JSONMarshaler{})
	require.NoError(t, err)

	// Detach on Authenticating: no-op, no runtime call.
	sess.Detach(Disconnect{})
	assert.Equal(t, int32(0), rt.flushOffsetCalls.Load(),
		"a non-Attached Detach must not write offsets")

	att := &Attachment{Transport: sess.attachment.Transport, Marshaler: JSONMarshaler{}, Protocol: "ws"}
	require.NoError(t, sess.Attach(att))
	sess.Detach(Disconnect{})
	assert.Equal(t, SessionDetached, sess.State())
	assert.Equal(t, int32(1), rt.flushOffsetCalls.Load(),
		"an Attached→Detached transition must drive exactly one offsets write")

	// Idempotent: a repeated Detach on the Detached session writes nothing.
	sess.Detach(Disconnect{})
	assert.Equal(t, int32(1), rt.flushOffsetCalls.Load())
}

// TestSession_DetachFlushFailureDoesNotBlock pins the best-effort contract:
// a failing runtime write is swallowed by the session plane — Detach still
// completes and lands in SessionDetached (写失败不阻断 Detach).
type failingFlushRuntime struct {
	fakeRuntime
}

func (f *failingFlushRuntime) FlushSessionOffsets(context.Context, *Session) error {
	return errFlushFailed
}

var errFlushFailed = &flushError{}

type flushError struct{}

func (*flushError) Error() string { return "offsets flush failed" }

func TestSession_DetachFlushFailureDoesNotBlock(t *testing.T) {
	ctx := context.Background()
	rt := &failingFlushRuntime{fakeRuntime: *newFakeRuntime()}
	transport := newScriptedTransport()
	transport.unblock()
	sess, _, err := NewClient(ctx, rt, transport, JSONMarshaler{})
	require.NoError(t, err)

	att := &Attachment{Transport: sess.attachment.Transport, Marshaler: JSONMarshaler{}, Protocol: "ws"}
	require.NoError(t, sess.Attach(att))

	sess.Detach(Disconnect{})
	assert.Equal(t, SessionDetached, sess.State(),
		"Detach must complete even when the offsets write fails")
}
