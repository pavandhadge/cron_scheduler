package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/pavandhadge/ai_brain/internal/api"
	"github.com/pavandhadge/ai_brain/internal/config"
	"github.com/pavandhadge/ai_brain/internal/dispatcher"
	"github.com/pavandhadge/ai_brain/internal/executor"
	"github.com/pavandhadge/ai_brain/internal/logger"
	"github.com/pavandhadge/ai_brain/internal/scheduler"
	"github.com/pavandhadge/ai_brain/internal/store"
	"github.com/pavandhadge/ai_brain/internal/worker"
)

func main() {
	logger.Configure(logger.INFO, "", true)
	logger.Info("starting cron scheduler system")

	cfg := config.Load()
	logger.Info("configuration loaded", "port", cfg.Port, "high_workers", cfg.HighPriorityWorkers, "low_workers", cfg.LowPriorityWorkers, "lease_duration", cfg.LeaseDuration, "sandbox", cfg.SandboxBin)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store, err := store.New(cfg)
	if err != nil {
		logger.Fatal("failed to create store: %v", err)
	}
	defer store.Close()
	logger.Info("store initialized", "path", cfg.SQLitePath)

	disp := dispatcher.New(store, cfg.LeaseDuration, cfg.RetryBaseDelay, cfg.RetryMaxDelay)
	logger.Info("dispatcher initialized")

	exec := executor.New(cfg.SandboxBin)
	logger.Info("executor initialized", "sandbox", cfg.SandboxBin)

	sched := scheduler.New(store, disp, cfg.LeaseDuration)
	logger.Info("scheduler initialized")

	workerPool := worker.NewWorkerPool(store, disp, exec, cfg.LeaseDuration, cfg.RetryMaxDelay, cfg.HighPriorityWorkers, cfg.LowPriorityWorkers)
	logger.Info("worker pool initialized", "high_workers", cfg.HighPriorityWorkers, "low_workers", cfg.LowPriorityWorkers)

	apiServer := api.New(sched, store, cfg.Port)
	logger.Info("API server initialized", "port", cfg.Port)

	fmt.Println("Starting scheduler with:")
	fmt.Printf("  - High priority workers: %d\n", cfg.HighPriorityWorkers)
	fmt.Printf("  - Low priority workers: %d\n", cfg.LowPriorityWorkers)
	fmt.Printf("  - Lease duration: %v\n", cfg.LeaseDuration)
	fmt.Printf("  - Sandbox: %s\n", cfg.SandboxBin)
	fmt.Printf("  - API port: %s\n", cfg.Port)

	if err := sched.Start(ctx); err != nil {
		logger.Fatal("failed to start scheduler: %v", err)
	}
	defer sched.Stop()
	logger.Info("scheduler started")

	if err := workerPool.Start(ctx); err != nil {
		logger.Fatal("failed to start worker pool: %v", err)
	}
	defer workerPool.Stop()
	logger.Info("worker pool started")

	if err := apiServer.Start(ctx); err != nil {
		logger.Fatal("failed to start API server: %v", err)
	}
	defer apiServer.Stop()
	logger.Info("API server started", "port", cfg.Port)

	logger.Info("scheduler started successfully")

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	logger.Info("shutdown initiated")
	logger.Close()
}