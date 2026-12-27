package channel

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/deeplooplabs/messageloop/internal/config"
)

// TestOverlay_PresenceBatching pins the S1M-22 effect key: a per-pattern
// presence_batching override lands on the compiled policy as a pointer
// (nil inherits the global server.presence_batching switch), exactly like
// the Batching precedent for server.broadcast.
func TestOverlay_PresenceBatching(t *testing.T) {
	off := false
	on := true

	// nil spec leaves the base policy untouched.
	base := DefaultChannelPolicy()
	assert.Nil(t, base.PresenceBatching)
	got := Overlay(base, CompilePolicySpec(config.ChannelPolicySpec{}))
	assert.Nil(t, got.PresenceBatching)

	// An explicit false survives the overlay as a pointer.
	got = Overlay(base, CompilePolicySpec(config.ChannelPolicySpec{PresenceBatching: &off}))
	assert.NotNil(t, got.PresenceBatching)
	assert.False(t, *got.PresenceBatching)

	// An explicit true too, and it must not clobber the batching switch.
	got = Overlay(base, CompilePolicySpec(config.ChannelPolicySpec{PresenceBatching: &on}))
	assert.NotNil(t, got.PresenceBatching)
	assert.True(t, *got.PresenceBatching)
	assert.Nil(t, got.Batching, "presence_batching must not touch the broadcast batching key")
}
