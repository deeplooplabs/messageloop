package ws

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/deeplooplabs/messageloop/internal/log"
	"github.com/deeplooplabs/messageloop/internal/runtime"
)

type Server struct {
	mux  *http.ServeMux
	opts *Options
	s    *http.Server
}

type Options struct {
	Addr         string
	WsPath       string
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	CheckOrigin  func(r *http.Request) bool
	TLSCertFile  string
	TLSKeyFile   string
	Compression  bool
}

// DefaultWSWriteTimeout bounds each WebSocket write so a slow consumer
// cannot block a broadcast indefinitely (aligned with the gRPC transport's
// default write timeout). Set WriteTimeout to 0 to disable explicitly.
const DefaultWSWriteTimeout = 10 * time.Second

func DefaultOptions() Options {
	return Options{
		Addr:         ":9080",
		WsPath:       "/ws",
		WriteTimeout: DefaultWSWriteTimeout,
	}
}

func NewServer(
	opts Options,
	node *runtime.Node,
) *Server {
	mux := http.NewServeMux()
	handler := NewHandler(node, opts)
	mux.HandleFunc(opts.WsPath, handler.ServeHTTP)

	return &Server{
		mux:  mux,
		opts: &opts,
		s: &http.Server{
			Addr:    opts.Addr,
			Handler: mux,
			// ReadHeaderTimeout mitigates slowloris-style header attacks.
			// IdleTimeout is intentionally not set: WebSocket connections are
			// long-lived and the timeout does not apply after upgrade anyway,
			// but keeping it unset avoids any surprise on pre-upgrade keep-alive
			// connections.
			ReadHeaderTimeout: 10 * time.Second,
		},
	}
}

// Run serves the WebSocket listener until Shutdown is called.
// Up/Down expose igniti's current Unit contract without a framework import.
// The http.ErrServerClosed exit of a graceful shutdown is normalized to nil.
func (s *Server) Run(ctx context.Context) error {
	var err error
	if s.opts.TLSCertFile != "" && s.opts.TLSKeyFile != "" {
		log.InfoContext(ctx, "starting websocket server with TLS", "addr", s.opts.Addr)
		err = s.s.ListenAndServeTLS(s.opts.TLSCertFile, s.opts.TLSKeyFile)
	} else {
		log.InfoContext(ctx, "starting websocket server", "addr", s.opts.Addr)
		err = s.s.ListenAndServe()
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Up adapts the server to igniti's current Unit contract.
func (s *Server) Up(ctx context.Context) error { return s.Run(ctx) }

// Down adapts the server to igniti's current Unit contract.
func (s *Server) Down(ctx context.Context) error { return s.Shutdown(ctx) }

// Shutdown closes the listener and drains the in-flight HTTP requests. It is
// idempotent: the drain sequence calls it once and the lifecycle shutdown
// runs it a second time (http.Server.Shutdown on an already-shutdown server
// is a no-op that returns nil; hijacked WebSocket connections are unaffected
// by it either way).
func (s *Server) Shutdown(ctx context.Context) error {
	log.InfoContext(ctx, "stopping websocket server", "addr", s.opts.Addr)
	if err := s.s.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.ErrorContext(ctx, "shutting down websocket server failed", err)
		return err
	}
	return nil
}
