package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/coredge/ha-controller/internal/config"
	"github.com/coredge/ha-controller/internal/controller"
	"github.com/coredge/ha-controller/internal/health"
	"github.com/coredge/ha-controller/internal/k8s"
)

func main() {
	logCfg := zap.NewProductionConfig()
	logCfg.EncoderConfig.TimeKey = "time"
	logCfg.EncoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	log, _ := logCfg.Build()
	defer log.Sync()

	cfg, err := config.Load()
	if err != nil {
		log.Fatal("config load failed", zap.Error(err))
	}

	log.Info("ha-controller starting",
		zap.String("cluster", cfg.MyClusterName),
		zap.String("namespace", cfg.Namespace),
		zap.String("pg_cluster", cfg.PGClusterName),
		zap.Int("check_interval_s", cfg.CheckInterval),
		zap.Int("fail_threshold", cfg.FailThreshold),
	)

	factory, err := k8s.NewClientFactory(cfg.KubeconfigPath)
	if err != nil {
		log.Fatal("k8s client factory init failed", zap.Error(err))
	}

	ctrl := controller.New(cfg, factory, log)

	// One-shot manual command mode — run and exit.
	// Set MANUAL_CMD=<cmd> to invoke. Supported commands: see RunManualCommand.
	if cfg.ManualCmd != "" {
		log.Info("manual command mode", zap.String("cmd", cfg.ManualCmd))
		if err := ctrl.RunManualCommand(context.Background(), cfg.ManualCmd); err != nil {
			log.Fatal("manual command failed",
				zap.String("cmd", cfg.ManualCmd),
				zap.Error(err),
			)
		}
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Health + status HTTP server on :8080
	go health.NewServer(ctrl, log).Start(":8080")

	// Graceful shutdown on SIGTERM / SIGINT
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		sig := <-sigCh
		log.Info("shutdown signal received", zap.String("signal", sig.String()))
		cancel()
	}()

	ctrl.Run(ctx)
	log.Info("controller stopped")
}
