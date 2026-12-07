package main

import (
	"os"
	"testing"
)

func TestMainVersion(t *testing.T) {
	previous := os.Args
	defer func() { os.Args = previous }()
	os.Args = []string{"xc_agent", "version"}
	main()
}
