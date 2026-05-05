package config

import (
	"flag"
	"os"
	"time"

	"github.com/pavandhadge/ai_brain/internal/types"
)

func Load() *types.Config {
	cfg := &types.Config{
		SQLitePath:        "./scheduler.db",
		LeaseDuration:    5 * time.Minute,
		HighPriorityWorkers: 2,
		LowPriorityWorkers:  1,
		RetryBaseDelay:      5 * time.Second,
		RetryMaxDelay:      1 * time.Hour,
		SandboxBin:        "nsjail",
		Port:              "8080",
	}

	flag.StringVar(&cfg.SQLitePath, "db", cfg.SQLitePath, "SQLite database path")
	flag.DurationVar(&cfg.LeaseDuration, "lease", cfg.LeaseDuration, "Job lease duration")
	flag.IntVar(&cfg.HighPriorityWorkers, "high-workers", cfg.HighPriorityWorkers, "High priority workers")
	flag.IntVar(&cfg.LowPriorityWorkers, "low-workers", cfg.LowPriorityWorkers, "Low priority workers")
	flag.DurationVar(&cfg.RetryBaseDelay, "retry-base", cfg.RetryBaseDelay, "Base retry delay")
	flag.DurationVar(&cfg.RetryMaxDelay, "retry-max", cfg.RetryMaxDelay, "Max retry delay")
	flag.StringVar(&cfg.SandboxBin, "sandbox", cfg.SandboxBin, "Sandbox binary (nsjail|firejail|none)")
	flag.StringVar(&cfg.Port, "port", cfg.Port, "HTTP server port")
	flag.Parse()

	if envDB := os.Getenv("SQLITE_PATH"); envDB != "" {
		cfg.SQLitePath = envDB
	}
	if envLease := os.Getenv("LEASE_DURATION"); envLease != "" {
		if d, err := time.ParseDuration(envLease); err == nil {
			cfg.LeaseDuration = d
		}
	}
	if envPort := os.Getenv("PORT"); envPort != "" {
		cfg.Port = envPort
	}

	return cfg
}