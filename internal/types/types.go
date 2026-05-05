package types

import (
	"context"
	"time"
)

type JobStatus string

const (
	StatusPending   JobStatus = "PENDING"
	StatusRunning   JobStatus = "RUNNING"
	StatusSuccess   JobStatus = "SUCCESS"
	StatusFailed    JobStatus = "FAILED"
	StatusRetrying  JobStatus = "RETRYING"
	StatusDead      JobStatus = "DEAD"
	StatusPaused    JobStatus = "PAUSED"
)

type JobPriority int

const (
	PriorityLow  JobPriority = 0
	PriorityHigh JobPriority = 1
)

type Job struct {
	ID              string     `json:"id"`
	CronExpr        string    `json:"cron_expr"`
	Command        string    `json:"command"`
	Priority       JobPriority `json:"priority"`
	MaxRetries     int        `json:"max_retries"`
	RetryCount    int        `json:"retry_count"`
	Status        JobStatus   `json:"status"`
	NextRunTime    time.Time  `json:"next_run_time"`
	LastRunTime   *time.Time `json:"last_run_time,omitempty"`
	LeaseExpiry   *time.Time `json:"lease_expiry,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	UpdatedAt     time.Time  `json:"updated_at"`
	WorkingDir    string    `json:"working_dir,omitempty"`
	EnvVars       []string  `json:"env_vars,omitempty"`
	SandboxConfig *SandboxConfig `json:"sandbox_config,omitempty"`
}

type Execution struct {
	ID            string     `json:"id"`
	JobID         string     `json:"job_id"`
	ExecutionID   string     `json:"execution_id"`
	Status        JobStatus   `json:"status"`
	StartTime     time.Time  `json:"start_time"`
	EndTime       *time.Time `json:"end_time,omitempty"`
	ExitCode      int        `json:"exit_code"`
	Output        string    `json:"output,omitempty"`
	Error         string    `json:"error,omitempty"`
	RetryAttempt  int        `json:"retry_attempt"`
}

type ExecutionResult struct {
	ExitCode int
	Output   string
	Error    string
	Duration time.Duration
}

type SandboxConfig struct {
	Enable          bool     `json:"enable"`
	MemoryLimitMB   int      `json:"memory_limit_mb"`
	CPULimitPct     int      `json:"cpu_limit_pct"`
	NetworkDisable  bool     `json:"network_disable"`
	ReadOnlyFS      bool     `json:"read_only_fs"`
	AllowedDirs     []string `json:"allowed_dirs"`
	DropCaps        bool     `json:"drop_caps"`
	MaxDuration     int      `json:"max_duration_sec"`
}

type Config struct {
	SQLitePath        string
	LeaseDuration    time.Duration
	HighPriorityWorkers int
	LowPriorityWorkers  int
	RetryBaseDelay      time.Duration
	RetryMaxDelay       time.Duration
	SandboxBin         string
	Port              string
	WorkerPriority    int
	WorkerID          string
}

type CreateJobRequest struct {
	CronExpr    string   `json:"cron_expr"`
	Command    string   `json:"command"`
	Priority   JobPriority `json:"priority"`
	MaxRetries int      `json:"max_retries"`
	WorkingDir string   `json:"working_dir,omitempty"`
	EnvVars    []string `json:"env_vars,omitempty"`
	Sandbox   *SandboxConfig `json:"sandbox,omitempty"`
}

type UpdateJobRequest struct {
	CronExpr    string   `json:"cron_expr,omitempty"`
	Command    string   `json:"command,omitempty"`
	Status     string   `json:"status,omitempty"`
	MaxRetries int      `json:"max_retries,omitempty"`
}

type StoreInterface interface {
	CreateJob(ctx context.Context, job *Job) error
	GetJob(ctx context.Context, id string) (*Job, error)
	UpdateJob(ctx context.Context, job *Job) error
	DeleteJob(ctx context.Context, id string) error
	ListJobs(ctx context.Context) ([]*Job, error)
	GetDueJobs(ctx context.Context) ([]*Job, error)
	GetExpiredLeaseJobs(ctx context.Context) ([]*Job, error)
	AddExecution(ctx context.Context, exec *Execution) error
	GetExecutions(ctx context.Context, jobID string) ([]*Execution, error)
	GetDeadLetterJobs(ctx context.Context) ([]*Job, error)
	AddToDeadLetter(ctx context.Context, job *Job) error
	RemoveFromDeadLetter(ctx context.Context, id string) error
	Close() error
	Ping(ctx context.Context) error
}

type QueueInterface interface {
	Enqueue(ctx context.Context, job *Job) error
	Dequeue(ctx context.Context) (*Job, error)
	Len() int
	Close() error
}

type DispatcherInterface interface {
	Dispatch(ctx context.Context, job *Job) error
	EnqueueRetry(ctx context.Context, job *Job, delay time.Duration) error
	EnqueueHighPriority(ctx context.Context, job *Job) error
	EnqueueLowPriority(ctx context.Context, job *Job) error
	GetHighQueue() chan *Job
	GetLowQueue() chan *Job
}

type ExecutorInterface interface {
	Execute(ctx context.Context, job *Job, exec *Execution) (*ExecutionResult, error)
}

type SchedulerInterface interface {
	Start(ctx context.Context) error
	Stop() error
	AddJob(ctx context.Context, job *Job) error
	RemoveJob(ctx context.Context, jobID string) error
}

type WorkerPoolInterface interface {
	Start(ctx context.Context) error
	Stop() error
	Submit(ctx context.Context, job *Job) error
	EnqueueRetry(ctx context.Context, job *Job, delay time.Duration) error
}

type APIInterface interface {
	Start(ctx context.Context) error
	Stop() error
}