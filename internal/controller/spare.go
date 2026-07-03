package controller

import (
	"context"
	"time"

	"go.uber.org/zap"

	"github.com/coredge/ha-controller/internal/config"
)

// SpareMode — idle loop. Returns when ctx is cancelled or the outer loop
// detects a role change on next iteration.
type SpareMode struct {
	cfg *config.Config
	log *zap.Logger
}

func newSpare(cfg *config.Config, log *zap.Logger) *SpareMode {
	return &SpareMode{cfg: cfg, log: log}
}

func (s *SpareMode) run(ctx context.Context) {
	s.log.Info("SPARE — idle, waiting to be provisioned")
	select {
	case <-ctx.Done():
	case <-time.After(time.Duration(s.cfg.CheckInterval) * time.Second):
	}
}
