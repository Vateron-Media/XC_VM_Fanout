package tsmerge

import (
	"bytes"
	"errors"
	"io"
	"log"
	"strings"
	"testing"
)

type errorMergeInput struct {
	io.Reader
	err error
}

func (r errorMergeInput) Close() error { return r.err }

func TestMergeCleanupErrorsAreLogged(t *testing.T) {
	writer, old := log.Writer(), closeMergePipe
	t.Cleanup(func() { log.SetOutput(writer); closeMergePipe = old })
	var logs bytes.Buffer
	log.SetOutput(&logs)
	failure := errors.New("input close failed")
	m := &Merger{done: make(chan struct{}), video: &input{r: errorMergeInput{err: failure}}, audio: []*input{{r: errorMergeInput{err: failure}}}}
	m.stop()
	m.stop()
	closeMergePipe = func(*io.PipeWriter, error) error { return errors.New("output close failed") }
	m.closeOutput(io.EOF)
	for _, part := range []string{"video input", "audio input 0", "output close failed"} {
		if !strings.Contains(logs.String(), part) {
			t.Fatalf("missing failure %q: %s", part, &logs)
		}
	}
}
