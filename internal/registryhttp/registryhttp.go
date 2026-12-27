// Package registryhttp serves the service-directory HTTP API on the admin
// listener under /registry/v1/. It is the registrant-facing half of the
// registry: proxy backends (Go ones via protocol/registrant, everything
// else via the same four calls) register, heartbeat, deregister and list
// here, and every write goes through the same Backend implementation whose
// directory the Resolver consumes — so a register or deregister is visible
// to routing immediately via the backend's Pub/Sub events.
//
// The handler is mounted only when registry.enabled is true. It inherits
// the admin listener's guard: with server.http.auth_token set every call
// needs the Bearer token, and a non-loopback admin bind without a token is
// rejected at config validation (G5), so the mutation endpoints are never
// silently exposed.
package registryhttp

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"

	"github.com/deeplooplabs/igniti/contrib/registry"
)

// maxBodyBytes bounds a register request body. Instances carry small
// attributes; 64KB is generous.
const maxBodyBytes = 64 << 10

// New returns a handler serving the /registry/v1 API. reg and disc are
// normally the same backend (the registry-redis client implements both the
// igniti Backend and Discovery contracts); they are two parameters so tests
// can fake the read and write sides separately.
func New(reg registry.Backend, disc registry.Discovery) http.Handler {
	h := &handler{reg: reg, disc: disc}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /registry/v1/services/{service}/instances", h.register)
	mux.HandleFunc("PUT /registry/v1/services/{service}/instances/{id}/heartbeat", h.heartbeat)
	mux.HandleFunc("DELETE /registry/v1/services/{service}/instances/{id}", h.deregister)
	mux.HandleFunc("GET /registry/v1/services/{service}", h.list)
	return mux
}

type handler struct {
	reg  registry.Backend
	disc registry.Discovery
}

// registerRequest is the wire shape of POST .../instances. protocol/registrant
// mirrors it; the closed-loop test in this package pins both sides to the
// same JSON. version and tags stay accepted wire fields (protocol/registrant
// still sends them) but the igniti registry.Instance model has no such
// attributes, so they are parsed and dropped; meta lands in Instance.Metadata.
type registerRequest struct {
	ID      string            `json:"id"`
	Address string            `json:"address"`
	Version string            `json:"version,omitempty"`
	Tags    []string          `json:"tags,omitempty"`
	Meta    map[string]string `json:"meta,omitempty"`
}

// instanceView is one entry of the service listing. address is the grpc
// endpoint address (empty when the filtered instance carries none); endpoints
// mirrors the stored protocol-tagged endpoint list; meta is Instance.Metadata.
// The pre-igniti version/tags fields are gone — the igniti Instance carries
// neither.
type instanceView struct {
	ID        string            `json:"id"`
	Address   string            `json:"address"`
	Status    registry.Status   `json:"status"`
	Endpoints []endpointView    `json:"endpoints,omitempty"`
	Meta      map[string]string `json:"meta,omitempty"`
}

// endpointView is one entry of instanceView.endpoints, the wire projection of
// registry.Endpoint (whose own encoding uses Go field names, unfit for the
// public API).
type endpointView struct {
	Protocol string `json:"protocol"`
	Addr     string `json:"addr"`
}

func (h *handler) register(w http.ResponseWriter, r *http.Request) {
	var req registerRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if req.ID == "" {
		writeError(w, http.StatusBadRequest, "id is required")
		return
	}
	if err := validateAddress(req.Address); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	inst := registry.Instance{
		Name:      r.PathValue("service"),
		ID:        req.ID,
		Status:    registry.StatusPassing,
		Endpoints: []registry.Endpoint{{Protocol: registry.ProtocolGRPC, Addr: req.Address}},
		Metadata:  req.Meta,
	}
	if err := h.reg.Register(r.Context(), inst); err != nil {
		writeRegistryError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) heartbeat(w http.ResponseWriter, r *http.Request) {
	// The igniti Backend contract carries the whole Instance; the directory
	// only addresses (service, id) on the wire, so the rest of the record
	// stays empty on purpose.
	err := h.reg.Heartbeat(r.Context(), registry.Instance{Name: r.PathValue("service"), ID: r.PathValue("id")})
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, registry.ErrNotRegistered):
		// The entry expired between heartbeats; registrants re-register
		// on this signal.
		writeError(w, http.StatusNotFound, "instance not registered")
	default:
		writeRegistryError(w, err)
	}
}

func (h *handler) deregister(w http.ResponseWriter, r *http.Request) {
	inst := registry.Instance{Name: r.PathValue("service"), ID: r.PathValue("id")}
	if err := h.reg.Deregister(r.Context(), inst); err != nil {
		writeRegistryError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) list(w http.ResponseWriter, r *http.Request) {
	// Discovery.List has no filter parameter under the igniti contract, so
	// the grpc filtering the directory advertises happens here with the same
	// MatchFilter semantics the Resolver read path applies.
	instances, err := h.disc.List(r.Context(), r.PathValue("service"))
	if err != nil && !errors.Is(err, registry.ErrNoInstance) {
		writeRegistryError(w, err)
		return
	}
	filter := registry.Filter{Protocol: registry.ProtocolGRPC}
	views := make([]instanceView, 0, len(instances))
	for _, inst := range instances {
		if !registry.MatchFilter(filter, inst) {
			continue
		}
		// EndpointOf never falls back to Instance.Addr (igniti ruling A), but
		// MatchFilter just guaranteed a grpc endpoint, so the error path is
		// unreachable for a passing instance.
		address := ""
		if ep, err := registry.EndpointOf(inst, registry.ProtocolGRPC); err == nil {
			address = ep.Addr
		}
		views = append(views, instanceView{
			ID:        inst.ID,
			Address:   address,
			Status:    inst.Status,
			Endpoints: endpointViews(inst.Endpoints),
			Meta:      inst.Metadata,
		})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string][]instanceView{"instances": views})
}

// endpointViews projects the stored endpoint list onto its wire shape.
func endpointViews(eps []registry.Endpoint) []endpointView {
	if len(eps) == 0 {
		return nil
	}
	out := make([]endpointView, 0, len(eps))
	for _, ep := range eps {
		out = append(out, endpointView{Protocol: ep.Protocol, Addr: ep.Addr})
	}
	return out
}

// writeRegistryError maps backend errors: a bad name is the caller's fault,
// everything else is a directory failure.
func writeRegistryError(w http.ResponseWriter, err error) {
	if errors.Is(err, registry.ErrBadName) {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeError(w, http.StatusInternalServerError, err.Error())
}

func writeError(w http.ResponseWriter, code int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": message})
}

// validateAddress enforces the directory's endpoint contract: dialable
// host:port, never a bare ":port".
func validateAddress(addr string) error {
	if addr == "" {
		return errors.New("address is required")
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("address must be host:port: %w", err)
	}
	if host == "" {
		return fmt.Errorf("address must include a host, got %q", addr)
	}
	return nil
}
