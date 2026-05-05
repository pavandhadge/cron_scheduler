package executor

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"time"

	"github.com/pavandhadge/ai_brain/internal/types"
)

type SandboxType string

const (
	SandboxNsjail  SandboxType = "nsjail"
	SandboxFirejail SandboxType = "firejail"
	SandboxNone   SandboxType = "none"
)

type Executor struct {
	sandboxBin     string
	maxMemoryMB   int
	maxCPUMHz    int
	enableMemory bool
}

func New(sandboxBin string) *Executor {
	return &Executor{
		sandboxBin:     sandboxBin,
		maxMemoryMB:   512,
		maxCPUMHz:     2000,
		enableMemory: runtime.GOOS == "linux",
	}
}

func (e *Executor) Execute(ctx context.Context, job *types.Job, execution *types.Execution) (*types.ExecutionResult, error) {
	startTime := time.Now()

	cfg := job.SandboxConfig
	if cfg == nil {
		cfg = &types.SandboxConfig{
			Enable:         false,
			MemoryLimitMB:  512,
			CPULimitPct:    100,
			NetworkDisable: false,
			ReadOnlyFS:     false,
			MaxDuration:    30,
		}
	}

	job = e.sanitizeJob(job)
	if job.Command == "" {
		return &types.ExecutionResult{}, fmt.Errorf("empty command")
	}

	cmd := e.buildCommand(ctx, job, cfg)
	if cmd == nil {
		return &types.ExecutionResult{}, fmt.Errorf("failed to build command")
	}

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		return &types.ExecutionResult{}, fmt.Errorf("starting command: %w", err)
	}

	if e.enableMemory {
		go e.monitorProcess(ctx, cmd, cfg.MemoryLimitMB)
	}

	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()

	timeout := time.Duration(cfg.MaxDuration) * time.Second
	if timeout > 5*time.Minute {
		timeout = 5 * time.Minute
	}

	select {
	case <-ctx.Done():
		cmd.Process.Kill()
		return &types.ExecutionResult{}, ctx.Err()
	case <-time.After(timeout):
		cmd.Process.Kill()
		return &types.ExecutionResult{
			ExitCode:  -1,
			Output:   stdout.String(),
			Error:    fmt.Sprintf("execution timed out after %v", timeout),
			Duration: time.Since(startTime),
		}, nil
	case err := <-done:
		duration := time.Since(startTime)

		output := stdout.String()
		if stderr.String() != "" {
			output += "\n[stderr] " + stderr.String()
		}

		exitCode := 0
		if err != nil {
			if exitErr, ok := err.(*exec.ExitError); ok {
				exitCode = exitErr.ExitCode()
			} else if ctx.Err() != nil {
				exitCode = -1
			}
		}

		return &types.ExecutionResult{
			ExitCode:  exitCode,
			Output:   output,
			Error:    "",
			Duration: duration,
		}, nil
	}
}

func (e *Executor) sanitizeJob(job *types.Job) *types.Job {
	sanitized := *job

	dangerousCmds := []string{"rm -rf", "mkfs", "dd if=", "> /dev/sd", "chmod -R 777 /"}
	for _, cmd := range dangerousCmds {
		if strings.Contains(sanitized.Command, cmd) {
			sanitized.Command = strings.ReplaceAll(sanitized.Command, cmd, "[BLOCKED]")
		}
	}

	if strings.Contains(sanitized.Command, "curl | sh") || strings.Contains(sanitized.Command, "wget | sh") {
		sanitized.Command = "[BLOCKED] download and execute"
	}

	return &sanitized
}

func (e *Executor) buildCommand(ctx context.Context, job *types.Job, cfg *types.SandboxConfig) *exec.Cmd {
	if cfg.Enable && e.sandboxBin != "" && e.sandboxBin != "none" {
		cmd, err := e.buildSandboxCommand(job, cfg)
		if err != nil {
			return nil
		}
		cmd.Stdin = nil
		return cmd
	}

	return e.buildPlainCommand(job)
}

func (e *Executor) buildPlainCommand(job *types.Job) *exec.Cmd {
	parts := strings.Fields(job.Command)
	if len(parts) == 0 {
		return &exec.Cmd{}
	}

	cmd := exec.CommandContext(context.Background(), parts[0], parts[1:]...)

	if job.WorkingDir != "" {
		cmd.Dir = job.WorkingDir
	}

	if len(job.EnvVars) > 0 {
		cmd.Env = job.EnvVars
	}

	return cmd
}

func (e *Executor) buildSandboxCommand(job *types.Job, cfg *types.SandboxConfig) (*exec.Cmd, error) {
	var args []string
	workingDir := job.WorkingDir

	switch SandboxType(e.sandboxBin) {
	case SandboxNsjail:
		args = e.buildNsjailArgs(job.Command, cfg, workingDir)
	case SandboxFirejail:
		args = e.buildFirejailArgs(job.Command, cfg, workingDir)
	default:
		return e.buildPlainCommand(job), nil
	}

	if len(args) == 0 {
		return nil, fmt.Errorf("empty command")
	}

	return exec.CommandContext(context.Background(), e.sandboxBin, args...), nil
}

func (e *Executor) buildNsjailArgs(cmd string, cfg *types.SandboxConfig, workingDir string) []string {
	var args []string

	args = append(args, "--quiet")
	args = append(args, "--proc_label=k8sPod/%s")
	args = append(args, "--user=1000")
	args = append(args, "--group=1000")

	if cfg.MemoryLimitMB > 0 {
		args = append(args, fmt.Sprintf("--mem_max=%d", cfg.MemoryLimitMB*1024*1024))
	}

	if cfg.CPULimitPct > 0 && cfg.CPULimitPct < 100 {
		args = append(args, fmt.Sprintf("--cpu_limit=%d", cfg.CPULimitPct))
	}

	if cfg.NetworkDisable {
		args = append(args, "--disable_net")
	}

	if cfg.MaxDuration > 0 {
		args = append(args, fmt.Sprintf("--max_exec_time_sec=%d", cfg.MaxDuration))
	}

	if cfg.ReadOnlyFS {
		args = append(args, "--readonly_fs")
	}

	if workingDir != "" {
		args = append(args, "--cwd", workingDir)
	}

	args = append(args, "--")
	args = append(args, strings.Fields(cmd)...)

	return args
}

func (e *Executor) buildFirejailArgs(cmd string, cfg *types.SandboxConfig, workingDir string) []string {
	var args []string

	args = append(args, "--quiet")
	args = append(args, "--noprofile")

	if cfg.MemoryLimitMB > 0 {
		args = append(args, fmt.Sprintf("--memory=%d", cfg.MemoryLimitMB))
	}

	if cfg.CPULimitPct > 0 && cfg.CPULimitPct < 100 {
		cpus := cfg.CPULimitPct / 100
		if cpus < 1 {
			cpus = 1
		}
		args = append(args, fmt.Sprintf("--cpus=%d", cpus))
	}

	if cfg.NetworkDisable {
		args = append(args, "--net=none")
	}

	if cfg.MaxDuration > 0 {
		args = append(args, fmt.Sprintf("--timeout=%d", cfg.MaxDuration))
	}

	if cfg.ReadOnlyFS {
		args = append(args, "--read-only")
	}

	if workingDir != "" {
		args = append(args, "--chroot="+workingDir)
	}

	args = append(args, "--")
	args = append(args, strings.Fields(cmd)...)

	return args
}

func (e *Executor) monitorProcess(ctx context.Context, cmd *exec.Cmd, maxMemoryMB int) {
	if runtime.GOOS != "linux" {
		return
	}

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if cmd == nil || cmd.Process == nil {
				return
			}

			p, err := os.FindProcess(cmd.Process.Pid)
			if err != nil || p == nil {
				return
			}

			memUsageMB := e.getProcessMemoryUsage(p.Pid)
			if memUsageMB > maxMemoryMB {
				cmd.Process.Kill()
				return
			}
		}
	}
}

func (e *Executor) getProcessMemoryUsage(pid int) int {
	procPath := fmt.Sprintf("/proc/%d/status", pid)
	data, err := os.ReadFile(procPath)
	if err != nil {
		return 0
	}

	lines := strings.Split(string(data), "\n")
	for _, line := range lines {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				var memKB int
				fmt.Sscanf(fields[1], "%d", &memKB)
				return memKB / 1024
			}
		}
	}

	return 0
}