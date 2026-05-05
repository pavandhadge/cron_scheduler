package main

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

func main() {
	dbPath := filepath.Join("/tmp", "debug5.db")
	
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}
	defer db.Close()
	
	// Create table with 15 columns
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS jobs (
		id TEXT PRIMARY KEY,
		cron_expr TEXT NOT NULL,
		command TEXT NOT NULL,
		priority INTEGER NOT NULL DEFAULT 0,
		max_retries INTEGER NOT NULL DEFAULT 3,
		retry_count INTEGER NOT NULL DEFAULT 0,
		status TEXT NOT NULL DEFAULT 'PENDING',
		next_run_time TEXT NOT NULL,
		last_run_time TEXT,
		lease_expiry TEXT,
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL,
		working_dir TEXT DEFAULT '',
		env_vars TEXT DEFAULT '',
		sandbox_config TEXT DEFAULT ''
	)`)
	if err != nil {
		fmt.Printf("Create error: %v\n", err)
		return
	}
	
	now := time.Now().Format(time.RFC3339)
	
	// 15 columns, 15 values
	_, err = db.ExecContext(context.Background(), 
		"INSERT INTO jobs (id, cron_expr, command, priority, max_retries, retry_count, status, next_run_time, last_run_time, lease_expiry, created_at, updated_at, working_dir, env_vars, sandbox_config) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
		"test-id",
		"@every 1m",
		"echo test",
		0, 3, 0, "PENDING",
		now, "", "",
		now, now,
		"", "", "",
	)
	if err != nil {
		fmt.Printf("Insert ERROR: %v\n", err)
		return
	}
	
	fmt.Println("SUCCESS!")
}
