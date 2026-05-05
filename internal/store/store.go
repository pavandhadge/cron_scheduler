package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/pavandhadge/ai_brain/internal/types"
)

type Job = types.Job

type SQLiteStore struct {
	db *sql.DB
	cfg *types.Config
}

var _ types.StoreInterface = (*SQLiteStore)(nil)

func New(cfg *types.Config) (*SQLiteStore, error) {
	db, err := sql.Open("sqlite", cfg.SQLitePath)
	if err != nil {
		return nil, fmt.Errorf("opening database: %w", err)
	}
	store := &SQLiteStore{db: db, cfg: cfg}
	if err := store.migrate(); err != nil {
		db.Close()
		return nil, fmt.Errorf("migration failed: %w", err)
	}
	return store, nil
}

func (s *SQLiteStore) migrate() error {
	schema := []string{
		`CREATE TABLE IF NOT EXISTS jobs (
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
		)`,
		`CREATE TABLE IF NOT EXISTS executions (
			id TEXT PRIMARY KEY,
			job_id TEXT NOT NULL,
			execution_id TEXT NOT NULL,
			status TEXT NOT NULL,
			start_time TEXT NOT NULL,
			end_time TEXT,
			exit_code INTEGER DEFAULT -1,
			output TEXT DEFAULT '',
			error TEXT DEFAULT '',
			retry_attempt INTEGER DEFAULT 0,
			created_at TEXT DEFAULT (datetime('now'))
		)`,
	}
	for _, sql := range schema {
		if _, err := s.db.Exec(sql); err != nil {
			return fmt.Errorf("migration error: %w", err)
		}
	}
	return nil
}

func parseTime(s string) *time.Time {
	if s == "" || s == "NULL" {
		return nil
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return nil
	}
	return &t
}

func (s *SQLiteStore) CreateJob(ctx context.Context, job *Job) error {
	query := `INSERT INTO jobs (id, cron_expr, command, priority, max_retries, retry_count, status, next_run_time, last_run_time, lease_expiry, created_at, updated_at, working_dir, env_vars, sandbox_config) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	envVars := joinEnvVars(job.EnvVars)
	sandboxCfg := marshalSandboxConfig(job.SandboxConfig)
	_, err := s.db.ExecContext(ctx, query,
		job.ID,
		job.CronExpr,
		job.Command,
		job.Priority,
		job.MaxRetries,
		job.RetryCount,
		job.Status,
		job.NextRunTime.Format(time.RFC3339),
		timeToString(job.LastRunTime),
		timeToString(job.LeaseExpiry),
		job.CreatedAt.Format(time.RFC3339),
		job.UpdatedAt.Format(time.RFC3339),
		job.WorkingDir,
		envVars,
		sandboxCfg,
	)
	return err
}

func timeToString(t *time.Time) interface{} {
	if t == nil {
		return nil
	}
	return t.Format(time.RFC3339)
}

func joinEnvVars(vars []string) string {
	if len(vars) == 0 {
		return ""
	}
	return strings.Join(vars, ",")
}

func (s *SQLiteStore) GetJob(ctx context.Context, id string) (*Job, error) {
	query := `SELECT id, cron_expr, command, priority, max_retries, retry_count, status, next_run_time, last_run_time, lease_expiry, created_at, updated_at, working_dir, env_vars, sandbox_config FROM jobs WHERE id = ?`
	job := &Job{}
	var nextRun, created, updated, workingDir, envVars, sandboxCfg sql.NullString
	var lastRun, lease sql.NullString
	err := s.db.QueryRowContext(ctx, query, id).Scan(
		&job.ID, &job.CronExpr, &job.Command, &job.Priority, &job.MaxRetries,
		&job.RetryCount, &job.Status, &nextRun, &lastRun, &lease,
		&created, &updated, &workingDir, &envVars, &sandboxCfg,
	)
	if err != nil {
		return nil, err
	}
	job.NextRunTime = *parseTime(nextRun.String)
	if lastRun.Valid {
		job.LastRunTime = parseTime(lastRun.String)
	}
	if lease.Valid {
		job.LeaseExpiry = parseTime(lease.String)
	}
	job.CreatedAt = *parseTime(created.String)
	job.UpdatedAt = *parseTime(updated.String)
	job.WorkingDir = workingDir.String
	if envVars.Valid {
		job.EnvVars = strings.Split(envVars.String, ",")
	}
	if sandboxCfg.Valid {
		job.SandboxConfig = unmarshalSandboxConfig(sandboxCfg.String)
	}
	return job, nil
}

func (s *SQLiteStore) UpdateJob(ctx context.Context, job *Job) error {
	query := `UPDATE jobs SET cron_expr=?, command=?, priority=?, max_retries=?, retry_count=?, status=?, next_run_time=?, last_run_time=?, lease_expiry=?, updated_at=?, working_dir=?, env_vars=?, sandbox_config=? WHERE id=?`
	envVars := joinEnvVars(job.EnvVars)
	sandboxCfg := marshalSandboxConfig(job.SandboxConfig)
	_, err := s.db.ExecContext(ctx, query,
		job.CronExpr, job.Command, job.Priority, job.MaxRetries,
		job.RetryCount, job.Status, job.NextRunTime.Format(time.RFC3339),
		timeToString(job.LastRunTime), timeToString(job.LeaseExpiry),
		job.UpdatedAt.Format(time.RFC3339), job.WorkingDir, envVars, sandboxCfg,
		job.ID,
	)
	return err
}

func (s *SQLiteStore) DeleteJob(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM jobs WHERE id = ?", id)
	return err
}

func (s *SQLiteStore) ListJobs(ctx context.Context) ([]*Job, error) {
	query := `SELECT id, cron_expr, command, priority, max_retries, retry_count, status, next_run_time, last_run_time, lease_expiry, created_at, updated_at, working_dir, env_vars, sandbox_config FROM jobs ORDER BY created_at DESC`
	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanJobs(ctx, rows)
}

func (s *SQLiteStore) GetDueJobs(ctx context.Context) ([]*Job, error) {
	query := `SELECT id, cron_expr, command, priority, max_retries, retry_count, status, next_run_time, last_run_time, lease_expiry, created_at, updated_at, working_dir, env_vars, sandbox_config FROM jobs WHERE status IN ('PENDING','RETRYING') AND next_run_time <= ? ORDER BY priority DESC, next_run_time ASC`
	rows, err := s.db.QueryContext(ctx, query, time.Now().Format(time.RFC3339))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanJobs(ctx, rows)
}

func (s *SQLiteStore) GetExpiredLeaseJobs(ctx context.Context) ([]*Job, error) {
	query := `SELECT id, cron_expr, command, priority, max_retries, retry_count, status, next_run_time, last_run_time, lease_expiry, created_at, updated_at, working_dir, env_vars, sandbox_config FROM jobs WHERE status='RUNNING' AND lease_expiry <= ? ORDER BY priority DESC, lease_expiry ASC`
	rows, err := s.db.QueryContext(ctx, query, time.Now().Format(time.RFC3339))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanJobs(ctx, rows)
}

func scanJobs(ctx context.Context, rows *sql.Rows) ([]*Job, error) {
	var jobs []*Job
	for rows.Next() {
		job := &Job{}
		var nextRun, created, updated, workingDir, envVars, sandboxCfg sql.NullString
		var lastRun, lease sql.NullString
		err := rows.Scan(
			&job.ID, &job.CronExpr, &job.Command, &job.Priority, &job.MaxRetries,
			&job.RetryCount, &job.Status, &nextRun, &lastRun, &lease,
			&created, &updated, &workingDir, &envVars, &sandboxCfg,
		)
		if err != nil {
			return nil, err
		}
		job.NextRunTime = *parseTime(nextRun.String)
		if lastRun.Valid {
			job.LastRunTime = parseTime(lastRun.String)
		}
		if lease.Valid {
			job.LeaseExpiry = parseTime(lease.String)
		}
		job.CreatedAt = *parseTime(created.String)
		job.UpdatedAt = *parseTime(updated.String)
		job.WorkingDir = workingDir.String
		if envVars.Valid {
			job.EnvVars = strings.Split(envVars.String, ",")
		}
		if sandboxCfg.Valid {
			job.SandboxConfig = unmarshalSandboxConfig(sandboxCfg.String)
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}

func (s *SQLiteStore) AddExecution(ctx context.Context, exec *types.Execution) error {
	query := `INSERT INTO executions (id, job_id, execution_id, status, start_time, end_time, exit_code, output, error, retry_attempt) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	var endTime interface{}
	if exec.EndTime != nil {
		endTime = exec.EndTime.Format(time.RFC3339)
	}
	_, err := s.db.ExecContext(ctx, query,
		exec.ID, exec.JobID, exec.ExecutionID, exec.Status,
		exec.StartTime.Format(time.RFC3339), endTime,
		exec.ExitCode, exec.Output, exec.Error, exec.RetryAttempt,
	)
	return err
}

func (s *SQLiteStore) GetExecutions(ctx context.Context, jobID string) ([]*types.Execution, error) {
	query := `SELECT id, job_id, execution_id, status, start_time, end_time, exit_code, output, error, retry_attempt FROM executions WHERE job_id = ? ORDER BY start_time DESC LIMIT 100`
	rows, err := s.db.QueryContext(ctx, query, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var execs []*types.Execution
	for rows.Next() {
		exec := &types.Execution{}
		var startTime, endTime string
		err := rows.Scan(&exec.ID, &exec.JobID, &exec.ExecutionID, &exec.Status, &startTime, &endTime, &exec.ExitCode, &exec.Output, &exec.Error, &exec.RetryAttempt)
		if err != nil {
			return nil, err
		}
		exec.StartTime = *parseTime(startTime)
		if endTime != "" {
			exec.EndTime = parseTime(endTime)
		}
		execs = append(execs, exec)
	}
	return execs, rows.Err()
}

func (s *SQLiteStore) GetDeadLetterJobs(ctx context.Context) ([]*Job, error) {
	query := `SELECT id, cron_expr, command, priority, max_retries, retry_count, status, next_run_time, last_run_time, lease_expiry, created_at, updated_at, working_dir, env_vars, sandbox_config FROM jobs WHERE status='DEAD' ORDER BY updated_at DESC`
	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanJobs(ctx, rows)
}

func (s *SQLiteStore) AddToDeadLetter(ctx context.Context, job *Job) error {
	return s.UpdateJob(ctx, job)
}

func (s *SQLiteStore) RemoveFromDeadLetter(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM jobs WHERE id = ?", id)
	return err
}

func (s *SQLiteStore) Close() error {
	return s.db.Close()
}

func (s *SQLiteStore) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func marshalSandboxConfig(sc *types.SandboxConfig) string {
	if sc == nil {
		return ""
	}
	return fmt.Sprintf("enable=%v,memory=%d,cpu=%d,net=%v,readonly=%v,max_duration=%d",
		sc.Enable, sc.MemoryLimitMB, sc.CPULimitPct, sc.NetworkDisable, sc.ReadOnlyFS, sc.MaxDuration)
}

func unmarshalSandboxConfig(s string) *types.SandboxConfig {
	if s == "" {
		return nil
	}
	sc := &types.SandboxConfig{}
	for _, p := range strings.Split(s, ",") {
		kv := strings.Split(p, "=")
		if len(kv) != 2 {
			continue
		}
		switch kv[0] {
		case "enable":
			sc.Enable = kv[1] == "true"
		case "memory":
			fmt.Sscanf(kv[1], "%d", &sc.MemoryLimitMB)
		case "cpu":
			fmt.Sscanf(kv[1], "%d", &sc.CPULimitPct)
		case "net":
			sc.NetworkDisable = kv[1] == "true"
		case "readonly":
			sc.ReadOnlyFS = kv[1] == "true"
		case "max_duration":
			fmt.Sscanf(kv[1], "%d", &sc.MaxDuration)
		}
	}
	return sc
}