package main

import (
	"encoding/json"
	"flag"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestNodeChild(t *testing.T) {
	encoded := os.Getenv("XC_NODE_CHILD")
	if encoded == "" {
		return
	}
	if err := json.Unmarshal([]byte(encoded), &os.Args); err != nil {
		t.Fatal(err)
	}
	flag.CommandLine = flag.NewFlagSet("xc_node", flag.ExitOnError)
	main()
}
func TestMainDispatch(t *testing.T) {
	for _, args := range [][]string{{"xc_node", "version"}, {"xc_node", "-version"}, {"xc_node", "--version"}, {".xc_fanout.new", "-version"}, {".xc_agent.new", "version"}, {"xc_node", "fanout", "-version"}, {"xc_node", "agent", "version"}, {"xc_node"}, {"xc_node", "unknown"}} {
		t.Run(strings.Join(args, "_"), func(t *testing.T) {
			b, _ := json.Marshal(args)
			cmd := exec.Command(os.Args[0], "-test.run=^TestNodeChild$", "-test.paniconexit0=false")
			cmd.Env = append(os.Environ(), "XC_NODE_CHILD="+string(b))
			if c := flag.Lookup("test.gocoverdir"); c != nil && c.Value.String() != "" {
				cmd.Args = append(cmd.Args, "-test.gocoverdir="+c.Value.String())
				cmd.Env = append(cmd.Env, "GOCOVERDIR="+c.Value.String())
			}
			out, err := cmd.CombinedOutput()
			usage := len(args) == 1 || args[1] == "unknown"
			if usage {
				if e, ok := err.(*exec.ExitError); !ok || e.ExitCode() != 2 || !strings.Contains(string(out), "usage:") {
					t.Fatalf("usage: %v %s", err, out)
				}
			} else if err != nil || !strings.Contains(string(out), version) {
				t.Fatalf("dispatch: %v %s", err, out)
			}
		})
	}
}
