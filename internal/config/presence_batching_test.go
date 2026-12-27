package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// validPresenceBatching returns a PresenceBatchingConfig that passes the
// frame-budget gate against the 64KB default max_message_size.
func validPresenceBatching() *PresenceBatchingConfig {
	return &PresenceBatchingConfig{}
}

func presenceBatchingConfig(b *PresenceBatchingConfig) *Config {
	cfg := &Config{
		Transport: validTransport(),
		Server:    validServer(),
	}
	cfg.Server.PresenceBatching = b
	return cfg
}

func TestPresenceBatchingConfig_ResolveDefaults(t *testing.T) {
	s, err := validPresenceBatching().Resolve()
	require.NoError(t, err)
	assert.Equal(t, DefaultPresenceBatchMaxDelay, s.MaxDelay)
	assert.Equal(t, DefaultPresenceBatchMaxEvents, s.MaxEvents)
	assert.Equal(t, DefaultPresenceBatchMaxBytes, s.MaxBatchBytes)
	assert.Equal(t, DefaultPresenceBatchIdleReap, s.IdleReap)
}

func TestPresenceBatchingConfig_ResolveOverrides(t *testing.T) {
	s, err := (&PresenceBatchingConfig{
		MaxDelay:      "700ms",
		MaxEvents:     8,
		MaxBatchBytes: 4096,
	}).Resolve()
	require.NoError(t, err)
	assert.Equal(t, 700*time.Millisecond, s.MaxDelay)
	assert.Equal(t, 8, s.MaxEvents)
	assert.Equal(t, 4096, s.MaxBatchBytes)
	// The idle reaper is fixed: no config key, always the documented 30s.
	assert.Equal(t, DefaultPresenceBatchIdleReap, s.IdleReap)
}

func TestPresenceBatchingConfig_ResolveInvalid(t *testing.T) {
	cases := []struct {
		name string
		cfg  PresenceBatchingConfig
	}{
		{"zero delay", PresenceBatchingConfig{MaxDelay: "0s"}},
		{"negative delay", PresenceBatchingConfig{MaxDelay: "-5ms"}},
		{"oversize delay", PresenceBatchingConfig{MaxDelay: "1500ms"}},
		{"garbage delay", PresenceBatchingConfig{MaxDelay: "soon"}},
		{"one event", PresenceBatchingConfig{MaxEvents: 1}},
		{"tiny bytes", PresenceBatchingConfig{MaxBatchBytes: 512}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.cfg.Resolve()
			assert.Error(t, err)
		})
	}
}

func TestValidate_PresenceBatching(t *testing.T) {
	// A nil presence_batching block stays valid (the default: batching off).
	cfg := &Config{Transport: validTransport(), Server: validServer()}
	assert.NoError(t, cfg.Validate())

	// Defaults pass the frame-budget gate against the 64KB default
	// max_message_size (2 × 16KiB ≤ 64KiB).
	assert.NoError(t, presenceBatchingConfig(validPresenceBatching()).Validate())

	// The parameter matrix flows through Resolve.
	for _, tc := range []struct {
		name string
		cfg  PresenceBatchingConfig
	}{
		{"zero delay", PresenceBatchingConfig{MaxDelay: "0s"}},
		{"oversize delay", PresenceBatchingConfig{MaxDelay: "1200ms"}},
		{"one event", PresenceBatchingConfig{MaxEvents: 1}},
		{"tiny bytes", PresenceBatchingConfig{MaxBatchBytes: 100}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Error(t, presenceBatchingConfig(&tc.cfg).Validate())
		})
	}

	// Frame-budget gate: 2 × max_batch_bytes must fit max_message_size (the
	// design's conservative wire-inflation bound).
	t.Run("batch bytes exceed max_message_size", func(t *testing.T) {
		cfg := presenceBatchingConfig(&PresenceBatchingConfig{MaxBatchBytes: 40 * 1024}) // 2×40KiB > 64KiB
		err := cfg.Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "max_message_size")
	})

	// The gate measures the explicit max_message_size, not the default.
	t.Run("fits explicit max_message_size", func(t *testing.T) {
		cfg := presenceBatchingConfig(&PresenceBatchingConfig{MaxBatchBytes: 40 * 1024})
		cfg.Server.Limits.MaxMessageSize = 128 * 1024
		assert.NoError(t, cfg.Validate())
	})

	// Unlike server.broadcast there is no nested enabled key: the block's
	// presence is the switch, so a present block always validates its keys.
	t.Run("block presence is the switch", func(t *testing.T) {
		assert.Error(t, presenceBatchingConfig(&PresenceBatchingConfig{MaxDelay: "bogus"}).Validate())
	})
}

func TestValidate_ChannelPolicySpecPresenceBatching(t *testing.T) {
	// An authorizer rule carrying only the presence_batching override must
	// count as a set spec (it matters for rejecting the removed
	// server.channels block) and must validate cleanly in the authorizer
	// table.
	on := true
	cfg := &Config{
		Transport: validTransport(),
		Server:    validServer(),
	}
	cfg.Server.Authorizer.Rules = []AuthorizerRule{
		{Pattern: "room.big.*", ChannelPolicySpec: ChannelPolicySpec{PresenceBatching: &on}},
	}
	assert.NoError(t, cfg.Validate())
	assert.True(t, channelPolicySpecSet(ChannelPolicySpec{PresenceBatching: &on}))
	assert.False(t, channelPolicySpecSet(ChannelPolicySpec{}))
}
