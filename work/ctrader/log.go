package ctrader

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"time"
)

var events chan string
var codePattern = regexp.MustCompile("^[A-Z][A-Z0-9_]{1,63}$")

// StartLog runs once at desktop startup. Never log payloads, URLs or error text.
func StartLog(dir string) {
	events = make(chan string, 256)
	go func() {
		if os.MkdirAll(dir, 0700) != nil {
			return
		}
		path := filepath.Join(dir, "ctrader.log")
		for line := range events {
			if st, err := os.Stat(path); err == nil && st.Size() >= 2<<20 {
				if os.Rename(path, path+".1") != nil {
					continue
				}
			}
			f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
			if err == nil {
				_, _ = f.WriteString(line)
				_ = f.Close()
			}
		}
	}()
}

func outcome(err error) string {
	var e *Error
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.As(err, &e) && codePattern.MatchString(e.Code):
		return e.Code
	default:
		return "failed"
	}
}
func diagnose(event string, k int, d time.Duration, err error) {
	if events == nil {
		return
	}
	line := fmt.Sprintf("%s %s type=%d ms=%d result=%s\n", time.Now().UTC().Format(time.RFC3339Nano), event, k, d.Milliseconds(), outcome(err))
	select {
	case events <- line:
	default:
	}
}
func LogRefresh(start time.Time, err error) { diagnose("refresh", 0, time.Since(start), err) }
func LogMark(start time.Time)               { diagnose("mark_dispatch", 0, time.Since(start), nil) }
