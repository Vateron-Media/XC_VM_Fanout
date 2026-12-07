package clusteragent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"
)

// The local socket (plan, section 7, "Local socket and data plane"): the
// node's PHP asks MAIN something that needs an answer before it can go on,
// through the agent, which holds the node's token:
//
//	POST /v1/main/{op}   body: the op's JSON payload; reply: MAIN's opened reply
//	/v1/conn/...         the connection registry (registry.go)
//	POST /v1/nonce       a parent's one-shot nonce window (dataplane.go)
//	POST /v1/file_digest an owner's signature over what it served (dataplane.go)
//	GET  /xfile          the owner side of a cross-node file read (xfile.go)
//	GET  /v1/status      the agent's own standing with MAIN (status.go)
//
// Only the ops in SocketOps pass. The socket is xc_vm's alone (0660, in the
// agent's state directory); everything that is only a report goes through
// the event spool instead (events.go).

// SocketOps are the MAIN ops the node's PHP may call through the socket.
var SocketOps = map[string]bool{
	"recording_complete": true,
	// The encoding queue is MAIN's table, so a node in mode 2 claims its own
	// rows and reports what it started here (the panel's QueueSink).
	"queue_enqueue": true,
	"queue_claim":   true,
	"queue_update":  true,
	// An RTMP viewer's line, which a load balancer is not shipped the lookup
	// for: MAIN checks it at each connect (the panel's rtmp.php, nginx-rtmp's
	// on_play), so a line disabled on MAIN is refused at once.
	"rtmp_auth": true,
}

// MaxSocketBody caps a request from PHP.
const MaxSocketBody = 1 << 20

// SocketDeadline is how long after a request's arrival the agent answers
// the socket: the node's PHP waits 15 s (ADR 0004, ingest permits).
var SocketDeadline = 12 * time.Second

// callForSocket calls MAIN for the node's PHP. A refusal of MAIN's bulk
// ingest lane (503 RATE_LIMITED with lane) is sent again after the busy wait
// only while that wait and a whole try (the MAIN client's timeout) still end
// by SocketDeadline after the request arrived; otherwise the refusal goes
// back at once, as a 409, and the PHP caller asks again on its own.
func (a *Agent) callForSocket(ctx context.Context, arrived time.Time, op string, body json.RawMessage, out *json.RawMessage) error {
	ctx, cancel := context.WithDeadline(ctx, arrived.Add(SocketDeadline))
	defer cancel()
	try := 10 * time.Second
	if a.Client.HTTP != nil && a.Client.HTTP.Timeout > 0 {
		try = a.Client.HTTP.Timeout
	}
	for {
		err := a.Client.Call(ctx, op, body, out, false)
		if laneRefusal(err) == nil {
			return err
		}
		a.busyRefusals.Add(1)
		w, _ := busyWait(err)
		if time.Now().Add(w + try).After(arrived.Add(SocketDeadline)) {
			return err
		}
		if !sleep(ctx, w) {
			return err
		}
	}
}

var socketListen = net.Listen
var socketChmod = os.Chmod

// ServeSocket listens on path until ctx ends.

func (a *Agent) ServeSocket(ctx context.Context, path string) error {
	if err := apiRemove(path); err != nil && !os.IsNotExist(err) {
		return runtimeError("remove stale local socket", err)
	}
	l, err := socketListen("unix", path)
	if err != nil {
		return runtimeError("listen on local socket", err)
	}
	if err := socketChmod(path, 0o660); err != nil {
		return errors.Join(runtimeError("chmod local socket", err), closeRuntimeResource(l, "close unconfigured local listener"))
	}
	srv := &http.Server{Handler: a.socketHandler(), ReadHeaderTimeout: 5 * time.Second}
	served := make(chan struct{})
	closed := make(chan error, 1)
	go func() {
		select {
		case <-ctx.Done():
			closed <- closeRuntimeResource(srv, "close local socket server")
		case <-served:
			closed <- nil
		}
	}()
	err = srv.Serve(l)
	close(served)
	closeErr := <-closed
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	removeErr := apiRemove(path)
	if os.IsNotExist(removeErr) {
		removeErr = nil
	}
	return errors.Join(runtimeError("serve local socket", err), closeErr, runtimeError("remove local socket", removeErr))
}

func (a *Agent) socketHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived := time.Now()
		if r.URL.Path == "/v1/status" {
			a.serveStatus(w, r)
			return
		}
		if r.URL.Path == "/v1/streams_sync" && r.Method == http.MethodPost {
			a.serveStreamsSync(w, r)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/v1/conn/") {
			if a.Registry == nil {
				http.Error(w, "no registry", http.StatusServiceUnavailable)
				return
			}
			a.Registry.connHandler(w, r)
			return
		}
		// The data plane's own helpers (dataplane.go): the node's PHP asking for
		// a nonce window or a signature with the node key, neither of which it
		// has. Nothing here reaches MAIN.
		if a.dataPlaneHandler(w, r) {
			return
		}
		op, ok := strings.CutPrefix(r.URL.Path, "/v1/main/")
		if r.Method != http.MethodPost || !ok || !SocketOps[op] {
			http.Error(w, "not allowed", http.StatusForbidden)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, MaxSocketBody+1))
		if err != nil || len(body) > MaxSocketBody || !json.Valid(body) {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		var out json.RawMessage
		if err := a.callForSocket(r.Context(), arrived, op, json.RawMessage(body), &out); err != nil {
			status := http.StatusBadGateway
			var d *Denial
			if errors.As(err, &d) {
				status = http.StatusConflict
			}
			if laneRefusal(err) == nil { // MAIN busy is not an error
				a.logf("cluster: socket %s: %v", op, err)
			}
			http.Error(w, err.Error(), status)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		n, err := w.Write(out)
		if err == nil && n != len(out) {
			err = io.ErrShortWrite
		}
		a.logFailure("write local socket response for "+op, err)
	})
}
