// Package buildinfo carries the build-time identity of the server binary.
// The three package-level variables are the only injection targets of
// -ldflags -X (the Dockerfile writes them at image build time):
//
//	go build -ldflags "\
//	  -X github.com/deeplooplabs/messageloop/internal/buildinfo.Version=v1.0.0 \
//	  -X github.com/deeplooplabs/messageloop/internal/buildinfo.Commit=$(git rev-parse --short HEAD) \
//	  -X github.com/deeplooplabs/messageloop/internal/buildinfo.Date=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
//
// Uninjected variables keep their zero values ("no build information").
// Nothing in the server reads them today (parity: the former lynx buildinfo
// was only injected, never exposed over an endpoint).
package buildinfo

// Build information injected at link time (the package name already carries
// the context, so the variables do not repeat a Build prefix).
var (
	// Version is the build version (e.g. the git tag).
	Version string
	// Commit is the commit the binary was built from (e.g. the git short sha).
	Commit string
	// Date is the build time (UTC, RFC3339 recommended).
	Date string
)
