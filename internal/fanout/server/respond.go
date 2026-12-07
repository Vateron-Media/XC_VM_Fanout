package server

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/Vateron-Media/XC_VM_Fanout/internal/fanout/dlog"
)

var marshalResponse = json.Marshal

func writeJSON(w http.ResponseWriter, operation string, value any) {
	body, err := marshalResponse(value)
	if err != nil {
		dlog.Errorf("http", "encode %s: %v", operation, err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	writeResponse(w, operation, append(body, '\n'))
}

func writeResponse(w http.ResponseWriter, operation string, body []byte) {
	n, err := w.Write(body)
	if err == nil && n != len(body) {
		err = io.ErrShortWrite
	}
	if err != nil {
		dlog.WriteError("http", operation, err)
	}
}
