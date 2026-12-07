package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestCoverageGate(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, profile, want string
		pass                bool
	}{
		{"duplicate dependency counters", "module/internal/shared/x.go:1.1,2.2 1 0\nmodule/internal/shared/x.go:1.1,2.2 1 1\nmodule/cmd/main.go:1.1,2.2 2 1\n", "100% (3 statements)", true},
		{"uncovered CLI despite rounding", "module/internal/fanout/x.go:1.1,2.2 100000 1\nmodule/cmd/main.go:1.1,2.2 1 0\n", "Uncovered Go statements: 1", false},
		{"empty profile", "", "No Go coverage found", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			profile := filepath.Join(t.TempDir(), "coverage.out")
			if err := os.WriteFile(profile, []byte("mode: set\n"+tc.profile), 0600); err != nil {
				t.Fatal(err)
			}
			cmd := exec.Command("make", "--no-print-directory", "check-coverage", "COVERAGE_FILE="+profile)
			cmd.Dir = root
			output, err := cmd.CombinedOutput()
			if (err == nil) != tc.pass || !strings.Contains(string(output), tc.want) {
				t.Fatalf("coverage gate: %v\n%s", err, output)
			}
		})
	}
}
