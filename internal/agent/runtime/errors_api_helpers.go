package clusteragent

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/shared/redact"
)

var apiMarshal = json.Marshal
var apiUnmarshal = json.Unmarshal
var apiRequest = http.NewRequestWithContext
var apiRemove = os.Remove

func runtimeError(operation string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", operation, err)
}

func closeRuntimeResource(c io.Closer, operation string) error {
	err := c.Close()
	if errors.Is(err, io.EOF) || errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrClosed) || errors.Is(err, net.ErrClosed) {
		return nil
	}
	return runtimeError(operation, err)
}

func runtimeErrorText(err error) string {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		parts := make([]string, 0, len(joined.Unwrap()))
		for _, cause := range joined.Unwrap() {
			parts = append(parts, runtimeErrorText(cause))
		}
		return strings.Join(parts, "; ")
	}
	if u, ok := err.(*url.Error); ok {
		return u.Op + ": " + runtimeErrorText(u.Err)
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		cause := wrapped.Unwrap()
		if cause != nil && strings.HasSuffix(err.Error(), cause.Error()) {
			return strings.TrimSuffix(err.Error(), cause.Error()) + runtimeErrorText(cause)
		}
	}
	return redactLog(redact.Text(err.Error()))
}

func logRuntimeError(logf func(string, ...any), operation string, err error) {
	if err == nil {
		return
	}
	if logf == nil {
		logf = log.Printf
	}
	message := redactLog(operation + ": " + runtimeErrorText(err))
	if len(message) > 2048 {
		message = message[:2048]
	}
	logf("cluster: %s", message)
}

func (a *Agent) logFailure(operation string, err error) { logRuntimeError(a.Logf, operation, err) }
func (a *Agent) closeResource(c io.Closer, operation string) {
	a.logFailure(operation, closeRuntimeResource(c, operation))
}
