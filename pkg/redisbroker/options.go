package redisbroker

import (
	"time"

	"github.com/deeplooplabs/messageloop/internal/config"
)

// Every MessageLoop key lives under the ml: prefix (S1M-09, maintainer
// ruling 2026-12-26: the protocol generation stays out of key names — design
// §4). The retired ml2: generation is never read or written by this code.
//
// Upgrade / rollback window (design §5.3, ruling kept verbatim): keys are NOT
// migrated automatically. ml2:* keys with a TTL expire on their own; new
// code never probes for the old keys. The one exception is the TTL-less
// broker epoch key: an upgrade MUST run the single command
//
//	RENAME ml2:broker:epoch ml:broker:epoch
//
// (and a rollback the reverse) — otherwise the first connection after the
// cutover sees a fresh epoch and every recover subscription replays from the
// history start (a self-inflicted replay storm). The TTL-less
// session_epoch counters of the old generation are harmless orphans; clean
// them up afterwards.
const (
	defaultStreamPrefix                   = "ml:stream:"
	defaultPubSubPrefix                   = "ml:pubsub:"
	defaultPresencePrefix                 = "ml:presence:"
	defaultIdempotencyPrefix              = "ml:idem:"
	defaultClusterPrefix                  = "ml:cluster:"
	defaultClusterNodePrefix              = "ml:cluster:node:"
	defaultClusterSessionLeasePrefix      = "ml:cluster:session:lease:"
	defaultClusterSessionSnapshotPrefix   = "ml:cluster:session:snapshot:"
	defaultClusterChannelPrefix           = "ml:cluster:channel:"
	defaultEpochKey                       = "ml:broker:epoch"
	clusterKeyTag                         = "{messageloop}"
	clusterModeStreamPrefix               = "ml:" + clusterKeyTag + ":stream:"
	clusterModePubSubPrefix               = "ml:" + clusterKeyTag + ":pubsub:"
	clusterModePresencePrefix             = "ml:" + clusterKeyTag + ":presence:"
	clusterModeIdempotencyPrefix          = "ml:" + clusterKeyTag + ":idem:"
	clusterModePrefix                     = "ml:" + clusterKeyTag + ":cluster:"
	clusterModeNodePrefix                 = "ml:" + clusterKeyTag + ":cluster:node:"
	clusterModeSessionLeasePrefix         = "ml:" + clusterKeyTag + ":cluster:session:lease:"
	clusterModeSessionSnapshotPrefix      = "ml:" + clusterKeyTag + ":cluster:session:snapshot:"
	clusterModeChannelPrefix              = "ml:" + clusterKeyTag + ":cluster:channel:"
	clusterModeEpochKey                   = "ml:" + clusterKeyTag + ":broker:epoch"
	clusterModeCommandStreamDefaultPrefix = "ml:" + clusterKeyTag + ":cluster:cmd:stream:"
	clusterModeCommandReplyDefaultPrefix  = "ml:" + clusterKeyTag + ":cluster:cmd:reply:"
	clusterModeCommandStateDefaultPrefix  = "ml:" + clusterKeyTag + ":cluster:cmd:state:"
	defaultStreamMaxLength                = 10000
	defaultHistoryTTL                     = 24 * time.Hour
	defaultPoolSize                       = 32
	defaultLiveConnections                = 4
	maxLiveConnections                    = 64
	defaultMinIdleConns                   = 5
	defaultMaxRetries                     = 3
	defaultDialTimeout                    = 5 * time.Second
	defaultReadTimeout                    = 3 * time.Second
	defaultWriteTimeout                   = 3 * time.Second
)

// Options contains the configuration for the Redis broker.
type Options struct {
	// Cluster selects redis.ClusterClient and the hash-tagged key namespace.
	// Every MessageLoop key in cluster mode shares one hash tag so multi-key
	// Lua scripts and TxPipelines retain the same atomicity as standalone.
	// This is a single-slot compatibility mode, not shard scaling: preserving
	// atomic lease+stream fencing requires those keys to stay in one slot.
	Cluster bool
	Addrs   []string
	Addr    string
	// Password is the Redis auth password.
	Password string
	DB       int
	// PoolSize is the general-purpose connection pool size (default 32,
	// design §3.4: the live bus, history reads, publishes, and cluster
	// commands share this pool).
	PoolSize int
	// LiveConnections is the number of parallel live-bus pub/sub
	// connections (S1M-16, design §3.4: default 4, valid range 1-64).
	// Channels are assigned to connections by a stable fnv1a hash, fixed at
	// construction so reconnects never re-route interest. One connection
	// degrades to the pre-S1M-16 single-connection behavior.
	LiveConnections   int
	MinIdleConns      int
	MaxRetries        int
	DialTimeout       time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	StreamMaxLength   int64
	StreamApproximate bool
	HistoryTTL        time.Duration
	StreamPrefix      string
	PubSubPrefix      string
	PresencePrefix    string
	// IdempotencyKeyPrefix is the key namespace of the PRR-13 publish
	// idempotency window entries: <prefix><p|t>:<channel>:<sha256(key)>. The
	// p/t kind segment keeps transient and persistent publications of one
	// key in separate windows. In cluster mode the shared {messageloop} hash
	// tag is part of the prefix so the dedup check stays atomic with the
	// publish script it guards.
	IdempotencyKeyPrefix         string
	ClusterPrefix                string
	ClusterNodePrefix            string
	ClusterSessionLeasePrefix    string
	ClusterSessionSnapshotPrefix string
	ClusterChannelPrefix         string
	ClusterCommandStreamPrefix   string
	ClusterCommandReplyPrefix    string
	ClusterCommandStatePrefix    string
	// EpochKey is the Redis key holding the cluster-wide broker epoch.
	EpochKey string
}

// NewOptions creates Options from config.RedisConfig.
func NewOptions(cfg config.RedisConfig) *Options {
	clusterMode := cfg.ClusterMode()
	opts := &Options{
		Cluster:                      clusterMode,
		Addrs:                        cfg.EffectiveAddrs(),
		Addr:                         cfg.Addr,
		Password:                     cfg.Password,
		DB:                           cfg.DB,
		PoolSize:                     defaultPoolSize,
		LiveConnections:              defaultLiveConnections,
		MinIdleConns:                 defaultMinIdleConns,
		MaxRetries:                   defaultMaxRetries,
		DialTimeout:                  defaultDialTimeout,
		ReadTimeout:                  defaultReadTimeout,
		WriteTimeout:                 defaultWriteTimeout,
		StreamMaxLength:              defaultStreamMaxLength,
		StreamApproximate:            true,
		HistoryTTL:                   defaultHistoryTTL,
		StreamPrefix:                 defaultStreamPrefix,
		PubSubPrefix:                 defaultPubSubPrefix,
		PresencePrefix:               defaultPresencePrefix,
		IdempotencyKeyPrefix:         defaultIdempotencyPrefix,
		ClusterPrefix:                defaultClusterPrefix,
		ClusterNodePrefix:            defaultClusterNodePrefix,
		ClusterSessionLeasePrefix:    defaultClusterSessionLeasePrefix,
		ClusterSessionSnapshotPrefix: defaultClusterSessionSnapshotPrefix,
		ClusterChannelPrefix:         defaultClusterChannelPrefix,
		ClusterCommandStreamPrefix:   clusterCommandStreamPrefix,
		ClusterCommandReplyPrefix:    clusterCommandReplyPrefix,
		ClusterCommandStatePrefix:    clusterCommandStatePrefix,
		EpochKey:                     defaultEpochKey,
	}
	if clusterMode {
		opts.StreamPrefix = clusterModeStreamPrefix
		opts.PubSubPrefix = clusterModePubSubPrefix
		opts.PresencePrefix = clusterModePresencePrefix
		opts.IdempotencyKeyPrefix = clusterModeIdempotencyPrefix
		opts.ClusterPrefix = clusterModePrefix
		opts.ClusterNodePrefix = clusterModeNodePrefix
		opts.ClusterSessionLeasePrefix = clusterModeSessionLeasePrefix
		opts.ClusterSessionSnapshotPrefix = clusterModeSessionSnapshotPrefix
		opts.ClusterChannelPrefix = clusterModeChannelPrefix
		opts.ClusterCommandStreamPrefix = clusterModeCommandStreamDefaultPrefix
		opts.ClusterCommandReplyPrefix = clusterModeCommandReplyDefaultPrefix
		opts.ClusterCommandStatePrefix = clusterModeCommandStateDefaultPrefix
		opts.EpochKey = clusterModeEpochKey
	}

	if cfg.PoolSize > 0 {
		opts.PoolSize = cfg.PoolSize
	}
	if cfg.LiveConnections > 0 {
		opts.LiveConnections = cfg.LiveConnections
	}
	if opts.LiveConnections < 1 || opts.LiveConnections > maxLiveConnections {
		// The config layer rejects out-of-range values; defensively clamp
		// here so a programmatically-built Options can never produce a
		// zero-length connection table.
		opts.LiveConnections = defaultLiveConnections
	}
	if cfg.MinIdleConns > 0 {
		opts.MinIdleConns = cfg.MinIdleConns
	}
	if cfg.MaxRetries > 0 {
		opts.MaxRetries = cfg.MaxRetries
	}
	if cfg.DialTimeout != "" {
		if d, err := time.ParseDuration(cfg.DialTimeout); err == nil {
			opts.DialTimeout = d
		}
	}
	if cfg.ReadTimeout != "" {
		if d, err := time.ParseDuration(cfg.ReadTimeout); err == nil {
			opts.ReadTimeout = d
		}
	}
	if cfg.WriteTimeout != "" {
		if d, err := time.ParseDuration(cfg.WriteTimeout); err == nil {
			opts.WriteTimeout = d
		}
	}
	if cfg.StreamMaxLength > 0 {
		opts.StreamMaxLength = cfg.StreamMaxLength
	}
	if cfg.StreamApproximate {
		opts.StreamApproximate = cfg.StreamApproximate
	}
	if cfg.HistoryTTL != "" {
		if d, err := time.ParseDuration(cfg.HistoryTTL); err == nil {
			opts.HistoryTTL = d
		}
	}

	return opts
}
