package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/pavandhadge/ai_brain/internal/config"
	"github.com/pavandhadge/ai_brain/internal/dispatcher"
	"github.com/pavandhadge/ai_brain/internal/executor"
	"github.com/pavandhadge/ai_brain/internal/logger"
	"github.com/pavandhadge/ai_brain/internal/store"
	"github.com/pavandhadge/ai_brain/internal/types"
	"github.com/pavandhadge/ai_brain/internal/worker"
)

func main() {
	logger.Configure(logger.INFO, "", true)
	logger.Info("starting worker process")

	cfg := loadConfigForWorker()
	logger.Info("config loaded", "db", cfg.SQLitePath, "priority", cfg.WorkerPriority)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s, err := store.New(&types.Config{
		SQLitePath:    cfg.SQLitePath,
		LeaseDuration: cfg.LeaseDuration,
	})
	if err != nil {
		logger.Fatal("failed to create store: %v", err)
	}
	defer s.Close()
	logger.Info("store connected", "path", cfg.SQLitePath)

	disp := dispatcher.New(s, cfg.LeaseDuration, cfg.RetryBaseDelay, cfg.RetryMaxDelay)
	logger.Info("dispatcher initialized")

	exec := executor.New(cfg.SandboxBin)
	logger.Info("executor initialized", "sandbox", cfg.SandboxBin)

	workerID := os.Getenv("WORKER_ID")
	if workerID == "" {
		workerID = "standalone-workspace"
	}
	logger.Info("worker starting", "id", workerID, "priority", cfg.WorkerPriority)

	var priority types.JobPriority
	if cfg.WorkerPriority == 1 {
		priority = types.PriorityHigh
	} else {
		priority = types.PriorityLow
	}

	wp := worker.NewWorkerWithConfig(
		s,
		disp,
		exec,
		cfg.LeaseDuration,
		cfg.RetryMaxDelay,
		priority,
		1,
	)
	wp.SetWorkerID(workerID)

	if err := wp.Start(ctx); err != nil {
		logger.Fatal("failed to start worker: %v", err)
	}
	logger.Info("worker started", "id", workerID)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	logger.Info("shutdown initiated")
	wp.Stop()
	logger.Info("worker stopped")
}

func loadConfigForWorker() *types.Config {
	cfg := config.Load()

	workerPriority := os.Getenv("WORKER_PRIORITY")
	if workerPriority == "high" {
		cfg.WorkerPriority = 1
	} else {
		cfg.WorkerPriority = 0
	}

	if wp := os.Getenv("WORKER_POOL_SIZE"); wp != "" {
		var count int
		fmt.Sscanf(wp, "%d", &count)
		if count > 0 {
			cfg.HighPriorityWorkers = count
		}
	}

	return cfg
}