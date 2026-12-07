package main

import (
	"flag"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestNodeOutputFailureChild(t *testing.T) {
	mode := os.Getenv("XC_NODE_OUTPUT_FAILURE")
	if mode == "" {
		return
	}
	os.Args = []string{"xc_node"}
	if mode == "stdout" {
		os.Args = append(os.Args, "version")
		if err := os.Stdout.Close(); err != nil {
			t.Fatal(err)
		}
	} else {
		if err := os.Stderr.Close(); err != nil {
			t.Fatal(err)
		}
	}
	main()
}

func TestNodeOutputFailuresExitUnsuccessfully(t *testing.T) {
	for _, mode := range []string{"stdout", "stderr"} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestNodeOutputFailureChild$", "-test.paniconexit0=false")
		cmd.Env = append(os.Environ(), "XC_NODE_OUTPUT_FAILURE="+mode)
		if cover := flag.Lookup("test.gocoverdir"); cover != nil && cover.Value.String() != "" {
			cmd.Args = append(cmd.Args, "-test.gocoverdir="+cover.Value.String())
			cmd.Env = append(cmd.Env, "GOCOVERDIR="+cover.Value.String())
		}
		output, err := cmd.CombinedOutput()
		exit, ok := err.(*exec.ExitError)
		want := 1
		if mode == "stderr" {
			want = 2
		}
		if !ok || exit.ExitCode() != want {
			t.Fatalf("%s: %v %s", mode, err, output)
		}
		if mode == "stdout" && !strings.Contains(string(output), "write version") {
			t.Fatal(string(output))
		}
	}
}
