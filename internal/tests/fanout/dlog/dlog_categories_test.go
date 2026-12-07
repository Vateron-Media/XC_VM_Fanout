package dlog

import (
	"reflect"
	"strings"
	"testing"
)

func TestCategorySelectionControlsLogging(t *testing.T) {
	buf := captureLog(t)
	EnableCats(" Viewer, ,PULLER,viewer ")
	if !On() || !OnCat("VIEWER") || OnCat("monitor") || !reflect.DeepEqual(Cats(), []string{"puller", "viewer"}) {
		t.Fatalf("selection: %v", Cats())
	}
	Logf("monitor", "hidden")
	Logf("VIEWER", "visible %d", 7)
	if strings.Contains(buf.String(), "hidden") || !strings.Contains(buf.String(), "visible 7") {
		t.Fatalf("log: %q", buf.String())
	}
	for _, spec := range []string{"all", "1", "true", "yes", "on"} {
		EnableCats(spec)
		if !OnCat("anything") || Cats() != nil {
			t.Fatalf("all alias %q", spec)
		}
	}
	EnableCats(" , ")
	if On() || OnCat("viewer") || Cats() != nil {
		t.Fatal("empty selection did not disable logging")
	}
}
