package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// cellFixture is a valid two-cell cluster.cells table (S1M-19): this cell is
// cell-a, cell-b is the foreign routing target.
func cellFixture() []CellConfig {
	return []CellConfig{
		{
			CellID:     "cell-a",
			Namespaces: []string{"alpha", "shared-*"},
			Endpoints:  CellEndpointsConfig{WebSocket: "cell-a-ws:8080", GRPC: "cell-a-grpc:8081"},
		},
		{
			CellID:     "cell-b",
			Namespaces: []string{"beta"},
			Endpoints:  CellEndpointsConfig{WebSocket: "cell-b-ws:9080"},
		},
	}
}

func validCellConfig() *Config {
	cfg := &Config{
		Transport: validTransport(),
		Server:    validServer(),
	}
	cfg.Cluster.CellID = "cell-a"
	cfg.Cluster.Cells = cellFixture()
	return cfg
}

// TestValidate_ClusterCellsValid pins the acceptance form: a well-shaped
// two-cell table with distinct endpoint families validates.
func TestValidate_ClusterCellsValid(t *testing.T) {
	assert.NoError(t, validCellConfig().Validate())
}

// TestValidate_ClusterCellsAbsentIsValid pins the rollback form: no cells
// table (the default) validates and disables routing entirely.
func TestValidate_ClusterCellsAbsentIsValid(t *testing.T) {
	cfg := &Config{Transport: validTransport(), Server: validServer()}
	assert.NoError(t, cfg.Validate())
}

// TestResolveCellID pins the cluster.cell_id default: omitted or blank →
// DefaultCellID ("default"), any non-blank value passes through verbatim.
func TestResolveCellID(t *testing.T) {
	assert.Equal(t, DefaultCellID, ClusterConfig{}.ResolveCellID())
	assert.Equal(t, DefaultCellID, ClusterConfig{CellID: "  "}.ResolveCellID())
	assert.Equal(t, "cell-a", ClusterConfig{CellID: "cell-a"}.ResolveCellID())
}

// TestValidate_ClusterCellsEntryShape pins the per-entry rejections:
// cell_id required, unique; namespaces non-empty.
func TestValidate_ClusterCellsEntryShape(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(cfg *Config)
		wantErr string
	}{
		{
			name: "empty cell_id",
			mutate: func(cfg *Config) {
				cfg.Cluster.Cells[0].CellID = ""
			},
			wantErr: "cluster.cells[0].cell_id is required",
		},
		{
			name: "blank cell_id",
			mutate: func(cfg *Config) {
				cfg.Cluster.Cells[0].CellID = "   "
			},
			wantErr: "cluster.cells[0].cell_id is required",
		},
		{
			name: "duplicate cell_id",
			mutate: func(cfg *Config) {
				cfg.Cluster.Cells[1].CellID = "cell-a"
			},
			wantErr: `duplicate cell_id "cell-a"`,
		},
		{
			name: "empty namespaces list",
			mutate: func(cfg *Config) {
				cfg.Cluster.Cells[0].Namespaces = nil
			},
			wantErr: "cluster.cells[0].namespaces must list at least one glob",
		},
		{
			name: "empty glob string",
			mutate: func(cfg *Config) {
				cfg.Cluster.Cells[0].Namespaces = []string{""}
			},
			wantErr: "cluster.cells[0].namespaces[0]",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validCellConfig()
			tc.mutate(cfg)
			assert.ErrorContains(t, cfg.Validate(), tc.wantErr)
		})
	}
}

// TestValidate_ClusterCellsGlobDialect pins the glob dialect rejections: only
// "*", a valid namespace identifier, or a [a-z0-9-] prefix with one trailing
// "*" are accepted — everything that could never match a valid namespace
// identifier is refused at startup.
func TestValidate_ClusterCellsGlobDialect(t *testing.T) {
	tests := []struct {
		glob    string
		wantErr bool
	}{
		{glob: "*", wantErr: false},
		{glob: "alpha", wantErr: false},
		{glob: "shared-*", wantErr: false},
		{glob: "team-*", wantErr: false}, // prefix may end with '-'
		{glob: "0lifecycle-*", wantErr: false},
		{glob: "", wantErr: true},
		{glob: "**", wantErr: true},
		{glob: "a*b", wantErr: true},   // embedded star → literal, never matches
		{glob: "ABC-*", wantErr: true}, // uppercase outside the namespace grammar
		{glob: "-abc", wantErr: true},  // leading '-' invalid for an identifier
		{glob: "-abc-*", wantErr: true},
		{glob: "alpha.", wantErr: true}, // not an identifier (dots are topic syntax)
		{glob: "-*", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.glob, func(t *testing.T) {
			cfg := validCellConfig()
			cfg.Cluster.Cells[0].Namespaces = []string{tc.glob}
			// Single-entry table: the "*" test glob would overlap any foreign
			// entry's namespaces, and this test pins the dialect rule alone.
			cfg.Cluster.Cells = cfg.Cluster.Cells[:1]
			err := cfg.Validate()
			if tc.wantErr {
				assert.ErrorContains(t, err, "cluster.cells[0].namespaces[0]")
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// TestValidate_ClusterCellsEndpointShape pins the endpoint parseability rule:
// present addresses must be host:port; omitted sub-keys are fine (a Redirect
// for that transport then carries no endpoint).
func TestValidate_ClusterCellsEndpointShape(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(cfg *Config)
		wantErr string
	}{
		{
			name: "websocket without port",
			mutate: func(cfg *Config) {
				cfg.Cluster.Cells[0].Endpoints.WebSocket = "cell-a-ws"
			},
			wantErr: "cluster.cells[0].endpoints.websocket",
		},
		{
			name: "grpc without port",
			mutate: func(cfg *Config) {
				cfg.Cluster.Cells[0].Endpoints.GRPC = "cell-a-grpc"
			},
			wantErr: "cluster.cells[0].endpoints.grpc",
		},
		{
			name: "empty endpoints are fine",
			mutate: func(cfg *Config) {
				cfg.Cluster.Cells[0].Endpoints = CellEndpointsConfig{}
			},
		},
		{
			name: "port-only form parses",
			mutate: func(cfg *Config) {
				cfg.Cluster.Cells[0].Endpoints.QUIC = ":9092"
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validCellConfig()
			tc.mutate(cfg)
			err := cfg.Validate()
			if tc.wantErr == "" {
				assert.NoError(t, err)
			} else {
				assert.ErrorContains(t, err, tc.wantErr)
			}
		})
	}
}

// TestValidate_ClusterCellsOverlap pins the invariant (design §3.6:399):
// globs whose matched sets intersect across two DIFFERENT cell_ids are
// rejected; same-entry redundancy and disjoint tables pass.
func TestValidate_ClusterCellsOverlap(t *testing.T) {
	tests := []struct {
		name    string
		nsA     []string
		nsB     []string
		wantErr string
	}{
		{
			name:    "exact overlap",
			nsA:     []string{"alpha"},
			nsB:     []string{"alpha"},
			wantErr: `cell "cell-a" (glob "alpha") and cell "cell-b" (glob "alpha") overlap`,
		},
		{
			name:    "match-all overlaps anything",
			nsA:     []string{"*"},
			nsB:     []string{"anything"},
			wantErr: "overlap",
		},
		{
			name:    "exact inside prefix",
			nsA:     []string{"alpha"},
			nsB:     []string{"alp*"},
			wantErr: "overlap",
		},
		{
			name:    "nested prefixes",
			nsA:     []string{"shared-alp*"},
			nsB:     []string{"shared-*"},
			wantErr: "overlap",
		},
		{
			name: "disjoint exacts",
			nsA:  []string{"alpha"},
			nsB:  []string{"beta"},
		},
		{
			name: "prefix not containing the exact",
			nsA:  []string{"alpha"},
			nsB:  []string{"beta-*"},
		},
		{
			name: "disjoint prefixes",
			nsA:  []string{"shared-a*"},
			nsB:  []string{"shared-b*"},
		},
		{
			name: "same entry redundant globs are allowed",
			nsA:  []string{"alpha", "alpha"},
			nsB:  []string{"beta"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validCellConfig()
			cfg.Cluster.Cells[0].Namespaces = tc.nsA
			cfg.Cluster.Cells[1].Namespaces = tc.nsB
			err := cfg.Validate()
			if tc.wantErr == "" {
				assert.NoError(t, err)
			} else {
				assert.ErrorContains(t, err, tc.wantErr)
			}
		})
	}
}

// TestMatchNamespaceGlob pins the ns-glob dialect over flat namespace
// identifiers: "*" matches everything, a trailing "*" is a literal prefix,
// anything else is exact. This is deliberately NOT the pkg/topics segment
// matcher — a namespace is a single segment, so "team-*" must work as a
// prefix form the segment matcher cannot express.
func TestMatchNamespaceGlob(t *testing.T) {
	tests := []struct {
		glob string
		ns   string
		want bool
	}{
		{glob: "*", ns: "anything", want: true},
		{glob: "*", ns: "", want: true},
		{glob: "alpha", ns: "alpha", want: true},
		{glob: "alpha", ns: "alphab", want: false},
		{glob: "alpha", ns: "beta", want: false},
		{glob: "shared-*", ns: "shared-team1", want: true},
		{glob: "shared-*", ns: "shared-", want: true},  // empty suffix allowed
		{glob: "shared-*", ns: "sharedx", want: false}, // '-' is part of the prefix
		{glob: "shared-*", ns: "other", want: false},
		{glob: "0lifecycle-*", ns: "0lifecycle-x", want: true},
	}
	for _, tc := range tests {
		assert.Equal(t, tc.want, MatchNamespaceGlob(tc.glob, tc.ns), "glob %q vs ns %q", tc.glob, tc.ns)
	}
}

// TestNamespaceGlobsOverlap pins the pairwise set-intersection test behind
// Validate's invariant.
func TestNamespaceGlobsOverlap(t *testing.T) {
	tests := []struct {
		a, b string
		want bool
	}{
		{a: "*", b: "anything", want: true},
		{a: "*", b: "*", want: true},
		{a: "alpha", b: "alpha", want: true},
		{a: "alpha", b: "beta", want: false},
		{a: "alpha", b: "alp*", want: true},
		{a: "alpha", b: "bet*", want: false},
		{a: "shared-alp*", b: "shared-*", want: true},
		{a: "shared-a*", b: "shared-b*", want: false},
		{a: "team-a*", b: "team-ab*", want: true},
	}
	for _, tc := range tests {
		assert.Equal(t, tc.want, NamespaceGlobsOverlap(tc.a, tc.b), "globs %q vs %q", tc.a, tc.b)
	}
}

// TestEndpointForProtocol pins the transport-label mapping: the session
// plane's labels ("ws"/"grpc"/"quic"/"kcp") map onto the entry's sub-keys;
// unknown labels fall back to WebSocket (mirroring
// metrics.MetricsTransportLabel).
func TestEndpointForProtocol(t *testing.T) {
	e := CellEndpointsConfig{WebSocket: "ws:1", GRPC: "g:2", QUIC: "q:3", KCP: "k:4"}
	assert.Equal(t, "ws:1", e.EndpointForProtocol("ws"))
	assert.Equal(t, "ws:1", e.EndpointForProtocol("unknown-label"))
	assert.Equal(t, "g:2", e.EndpointForProtocol("grpc"))
	assert.Equal(t, "q:3", e.EndpointForProtocol("quic"))
	assert.Equal(t, "k:4", e.EndpointForProtocol("kcp"))
}

// TestClusterCellsYAMLKeyParses pins the cluster.cell_id / cluster.cells YAML
// shapes (design §3.6:436): the entry keys and the endpoints sub-keys parse
// into the config struct.
func TestClusterCellsYAMLKeyParses(t *testing.T) {
	raw := `
cluster:
  cell_id: cell-a
  cells:
    - cell_id: cell-a
      namespaces:
        - alpha
        - shared-*
      endpoints:
        websocket: "cell-a-ws:8080"
        grpc: "cell-a-grpc:8081"
    - cell_id: cell-b
      namespaces: ["beta"]
      endpoints:
        websocket: "cell-b-ws:9080"
`
	var cfg Config
	require.NoError(t, yaml.Unmarshal([]byte(raw), &cfg))
	assert.Equal(t, "cell-a", cfg.Cluster.CellID)
	require.Len(t, cfg.Cluster.Cells, 2)
	assert.Equal(t, "cell-a", cfg.Cluster.Cells[0].CellID)
	assert.Equal(t, []string{"alpha", "shared-*"}, cfg.Cluster.Cells[0].Namespaces)
	assert.Equal(t, "cell-a-ws:8080", cfg.Cluster.Cells[0].Endpoints.WebSocket)
	assert.Equal(t, "cell-a-grpc:8081", cfg.Cluster.Cells[0].Endpoints.GRPC)
	assert.Equal(t, "cell-b", cfg.Cluster.Cells[1].CellID)
	assert.Equal(t, []string{"beta"}, cfg.Cluster.Cells[1].Namespaces)
	assert.Equal(t, "cell-b-ws:9080", cfg.Cluster.Cells[1].Endpoints.WebSocket)
}
