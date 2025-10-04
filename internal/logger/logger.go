package logger

import (
	"io"
	"log"
	"os"
)

// Logger provides structured logging with different levels
type Logger struct {
	infoLogger  *log.Logger
	warnLogger  *log.Logger
	errorLogger *log.Logger
}

// NewLogger creates a new logger instance
func NewLogger() *Logger {
	return &Logger{
		infoLogger:  log.New(os.Stdout, "INFO: ", log.Ldate|log.Ltime|log.Lshortfile),
		warnLogger:  log.New(os.Stdout, "WARN: ", log.Ldate|log.Ltime|log.Lshortfile),
		errorLogger: log.New(os.Stderr, "ERROR: ", log.Ldate|log.Ltime|log.Lshortfile),
	}
}

// NewLoggerWithOutput creates a logger with custom output writers
func NewLoggerWithOutput(infoOut, warnOut, errorOut io.Writer) *Logger {
	return &Logger{
		infoLogger:  log.New(infoOut, "INFO: ", log.Ldate|log.Ltime|log.Lshortfile),
		warnLogger:  log.New(warnOut, "WARN: ", log.Ldate|log.Ltime|log.Lshortfile),
		errorLogger: log.New(errorOut, "ERROR: ", log.Ldate|log.Ltime|log.Lshortfile),
	}
}

// Info logs an informational message
func (l *Logger) Info(format string, args ...interface{}) {
	l.infoLogger.Printf(format, args...)
}

// Warn logs a warning message
func (l *Logger) Warn(format string, args ...interface{}) {
	l.warnLogger.Printf(format, args...)
}

// Error logs an error message
func (l *Logger) Error(format string, args ...interface{}) {
	l.errorLogger.Printf(format, args...)
}

// Infof is an alias for Info for convenience
func (l *Logger) Infof(format string, args ...interface{}) {
	l.Info(format, args...)
}

// Warnf is an alias for Warn for convenience
func (l *Logger) Warnf(format string, args ...interface{}) {
	l.Warn(format, args...)
}

// Errorf is an alias for Error for convenience
func (l *Logger) Errorf(format string, args ...interface{}) {
	l.Error(format, args...)
}

// Default logger instance
var defaultLogger = NewLogger()

// Info logs using the default logger
func Info(format string, args ...interface{}) {
	defaultLogger.Info(format, args...)
}

// Warn logs using the default logger
func Warn(format string, args ...interface{}) {
	defaultLogger.Warn(format, args...)
}

// Error logs using the default logger
func Error(format string, args ...interface{}) {
	defaultLogger.Error(format, args...)
}
