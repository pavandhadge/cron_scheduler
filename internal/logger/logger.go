package logger

import (
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"time"
)

type Level int

const (
	DEBUG Level = iota
	INFO
	WARN
	ERROR
	FATAL
)

var (
	logger       *Logger
	loggerOnce   sync.Once
	defaultLog  *log.Logger
	output      io.Writer
	mu          sync.Mutex
)

type Logger struct {
	logger    *log.Logger
	level     Level
	output    io.Writer
	caller    bool
	mu        sync.Mutex
}

func init() {
	output = os.Stderr
	defaultLog = log.New(output, "", 0)
}

func Configure(level Level, logFile string, caller bool) {
	loggerOnce.Do(func() {
		var w io.Writer = os.Stderr
		if logFile != "" {
			f, err := os.OpenFile(logFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
			if err == nil {
				w = f
			}
		}
		logger = &Logger{
			logger: log.New(w, "", log.LstdFlags),
			level: level,
			output: w,
			caller: caller,
		}
	})
}

func Debug(format string, args ...interface{}) {
	if len(args) > 0 && !strings.Contains(format, "%") {
		format = format + " | " + formatArgs(args...)
	}
	logg(DEBUG, format, args...)
}

func Warn(format string, args ...interface{}) {
	if len(args) > 0 && !strings.Contains(format, "%") {
		format = format + " | " + formatArgs(args...)
	}
	logg(WARN, format, args...)
}

func Error(format string, args ...interface{}) {
	if len(args) > 0 && !strings.Contains(format, "%") {
		format = format + " | " + formatArgs(args...)
	}
	logg(ERROR, format, args...)
}

func Fatal(format string, args ...interface{}) {
	if len(args) > 0 && !strings.Contains(format, "%") {
		format = format + " | " + formatArgs(args...)
	}
	logg(FATAL, format, args...)
	os.Exit(1)
}

func Info(format string, args ...interface{}) {
	if len(args) > 0 && !strings.Contains(format, "%") {
		format = format + " | " + formatArgs(args...)
	}
	logg(INFO, format, args...)
}

func formatArgs(args ...interface{}) string {
	var parts []string
	for i := 0; i < len(args); i += 2 {
		if i+1 < len(args) {
			parts = append(parts, fmt.Sprintf("%v=%v", args[i], args[i+1]))
		} else {
			parts = append(parts, fmt.Sprintf("%v", args[i]))
		}
	}
	return strings.Join(parts, ", ")
}

func logg(level Level, format string, args ...interface{}) {
	mu.Lock()
	defer mu.Unlock()

	timestamp := time.Now().Format("2006-01-02T15:04:05.000")
	levelStr := [...]string{"DEBUG", "INFO", "WARN", "ERROR", "FATAL"}[level]
	msg := fmt.Sprintf(format, args...)

	if logger != nil {
		if level >= logger.level {
			if logger.caller && level >= ERROR {
				stack := debug.Stack()
				fmt.Fprintf(logger.output, "[%s] [%s] %s\n%s\n", timestamp, levelStr, msg, stack)
			} else {
				logger.logger.Printf("[%s] [%s] %s", timestamp, levelStr, msg)
			}
		}
	} else {
		fmt.Fprintf(output, "[%s] [%s] %s\n", timestamp, levelStr, msg)
	}
}

func WithFields(fields map[string]interface{}) FieldLogger {
	return FieldLogger{fields: fields}
}

type FieldLogger struct {
	fields map[string]interface{}
}

func (f FieldLogger) Debug(format string, args ...interface{}) {
	Debug(format+" | fields=%v", append(args, f.fields)...)
}

func (f FieldLogger) Info(format string, args ...interface{}) {
	Info(format+" | fields=%v", append(args, f.fields)...)
}

func (f FieldLogger) Error(format string, args ...interface{}) {
	Error(format+" | fields=%v", append(args, f.fields)...)
}

func SetLevel(level Level) {
	if logger != nil {
		logger.level = level
	}
}

func GetLogFilename() string {
	if logger != nil && logger.output != nil {
		return filepath.Base(logger.output.(*os.File).Name())
	}
	return ""
}

func Close() {
	if logger != nil && logger.output != os.Stderr {
		if f, ok := logger.output.(*os.File); ok {
			f.Close()
		}
	}
}