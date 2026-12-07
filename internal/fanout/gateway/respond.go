package gateway

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
)

func writeResponse(w http.ResponseWriter, operation string, body []byte) {
	n, err := w.Write(body)
	if err == nil && n != len(body) {
		err = io.ErrShortWrite
	}
	if err != nil {
		dlog.WriteError("gateway", operation, err)
	}
}

func writeStats(w http.ResponseWriter, value any) {
	body, err := json.Marshal(value)
	if err != nil {
		dlog.Errorf("gateway", "encode stats response: %v", err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	writeResponse(w, "stats response", append(body, '\n'))
}
