package health

import (
	"encoding/json"
	"net/http"
	"time"

	"go.uber.org/zap"
)

// StatusProvider is implemented by the controller to expose runtime state.
type StatusProvider interface {
	Status() map[string]string
}

// Server serves /healthz (liveness) and /status (JSON state) endpoints.
type Server struct {
	provider StatusProvider
	log      *zap.Logger
}

func NewServer(p StatusProvider, log *zap.Logger) *Server {
	return &Server{provider: p, log: log}
}

func (s *Server) Start(addr string) {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	mux.HandleFunc("/status", func(w http.ResponseWriter, _ *http.Request) {
		status := s.provider.Status()
		status["time"] = time.Now().UTC().Format(time.RFC3339)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(status)
	})

	srv := &http.Server{Addr: addr, Handler: mux, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second}
	s.log.Info("health server listening", zap.String("addr", addr))
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		s.log.Error("health server error", zap.Error(err))
	}
}
