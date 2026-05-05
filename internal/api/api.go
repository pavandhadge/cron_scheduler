package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"

	"github.com/pavandhadge/ai_brain/internal/scheduler"
	"github.com/pavandhadge/ai_brain/internal/types"
)

type Server struct {
	scheduler *scheduler.CronScheduler
	store      types.StoreInterface
	port       string
	server     *http.Server
	mu         sync.RWMutex
	stop       chan struct{}
}

func New(sched *scheduler.CronScheduler, store types.StoreInterface, port string) *Server {
	return &Server{
		scheduler: sched,
		store:     store,
		port:      port,
		stop:      make(chan struct{}),
	}
}

func (s *Server) Start(ctx context.Context) error {
	r := mux.NewRouter()

	r.HandleFunc("/health", s.handleHealth).Methods("GET")
	r.HandleFunc("/jobs", s.handleListJobs).Methods("GET")
	r.HandleFunc("/jobs", s.handleCreateJob).Methods("POST")
	r.HandleFunc("/jobs/{id}", s.handleGetJob).Methods("GET")
	r.HandleFunc("/jobs/{id}", s.handleUpdateJob).Methods("PUT")
	r.HandleFunc("/jobs/{id}", s.handleDeleteJob).Methods("DELETE")
	r.HandleFunc("/jobs/{id}/pause", s.handlePauseJob).Methods("POST")
	r.HandleFunc("/jobs/{id}/resume", s.handleResumeJob).Methods("POST")
	r.HandleFunc("/jobs/{id}/trigger", s.handleTriggerJob).Methods("POST")
	r.HandleFunc("/jobs/{id}/executions", s.handleListExecutions).Methods("GET")
	r.HandleFunc("/dead-letter", s.handleDeadLetter).Methods("GET")

	s.server = &http.Server{
		Addr:         ":" + s.port,
		Handler:      r,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	go func() {
		if err := s.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Printf("API server error: %v\n", err)
		}
	}()

	return nil
}

func (s *Server) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return s.server.Shutdown(ctx)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := s.store.Ping(r.Context()); err != nil {
		http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		return
	}
	jsonResp(w, map[string]string{"status": "healthy"}, http.StatusOK)
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	jobs, err := s.scheduler.ListJobs(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	jsonResp(w, jobs, http.StatusOK)
}

func (s *Server) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	var req types.CreateJobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	if req.Command == "" {
		http.Error(w, "command is required", http.StatusBadRequest)
		return
	}

	job := &types.Job{
		ID:           uuid.New().String(),
		CronExpr:     req.CronExpr,
		Command:     req.Command,
		Priority:    req.Priority,
		MaxRetries:  req.MaxRetries,
		RetryCount:  0,
		Status:      types.StatusPending,
		NextRunTime: time.Now(),
		CreatedAt:  time.Now(),
		UpdatedAt:  time.Now(),
		WorkingDir: req.WorkingDir,
		EnvVars:     req.EnvVars,
		SandboxConfig: req.Sandbox,
	}

	if job.MaxRetries == 0 {
		job.MaxRetries = 3
	}

	if err := s.scheduler.AddJob(r.Context(), job); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	jsonResp(w, job, http.StatusCreated)
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]

	job, err := s.scheduler.GetJob(r.Context(), id)
	if err != nil {
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}

	jsonResp(w, job, http.StatusOK)
}

func (s *Server) handleUpdateJob(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]

	job, err := s.scheduler.GetJob(r.Context(), id)
	if err != nil {
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}

	var req types.UpdateJobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	if req.CronExpr != "" {
		job.CronExpr = req.CronExpr
	}
	if req.Command != "" {
		job.Command = req.Command
	}
	if req.Status != "" {
		job.Status = types.JobStatus(req.Status)
	}
	if req.MaxRetries > 0 {
		job.MaxRetries = req.MaxRetries
	}

	job.UpdatedAt = time.Now()

	if err := s.store.UpdateJob(r.Context(), job); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	jsonResp(w, job, http.StatusOK)
}

func (s *Server) handleDeleteJob(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]

	if err := s.scheduler.RemoveJob(r.Context(), id); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handlePauseJob(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]

	if err := s.scheduler.PauseJob(r.Context(), id); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleResumeJob(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]

	if err := s.scheduler.ResumeJob(r.Context(), id); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleTriggerJob(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]

	if err := s.scheduler.TriggerNow(r.Context(), id); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusAccepted)
}

func (s *Server) handleListExecutions(w http.ResponseWriter, r *http.Request) {
	id := mux.Vars(r)["id"]

	execs, err := s.store.GetExecutions(r.Context(), id)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	jsonResp(w, execs, http.StatusOK)
}

func (s *Server) handleDeadLetter(w http.ResponseWriter, r *http.Request) {
	jobs, err := s.store.GetDeadLetterJobs(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	jsonResp(w, jobs, http.StatusOK)
}

func jsonResp(w http.ResponseWriter, data interface{}, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(data)
}

func sanitizePath(path string) string {
	clean := filepath.Clean(path)
	if strings.HasPrefix(clean, "..") {
		return ""
	}
	return clean
}