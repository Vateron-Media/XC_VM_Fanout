package main

import (
	"flag"
	"os"
	"testing"
)

func TestMainVersion(t *testing.T) {
	previous, flags := os.Args, flag.CommandLine
	defer func() { os.Args = previous; flag.CommandLine = flags }()
	flag.CommandLine = flag.NewFlagSet("xc_fanout", flag.ContinueOnError)
	os.Args = []string{"xc_fanout", "-version"}
	main()
}
