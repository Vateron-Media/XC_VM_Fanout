// Command tests runs the relocated Go tests in their original packages.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
)

type overlay struct {
	Replace map[string]string
}

var (
	toolExec         = syscall.Exec
	runnerExecutable = os.Executable
	runnerWriteFile  = os.WriteFile
	runnerExit       = os.Exit
	runnerMarshal    = json.Marshal
	runnerRemoveAll  = os.RemoveAll
	runnerKill       = syscall.Kill
)

func testOverlay(root string) (overlay, error) {
	result := overlay{Replace: make(map[string]string)}
	tests := filepath.Join(root, "internal", "tests")
	err := filepath.WalkDir(tests, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() || !strings.HasSuffix(path, "_test.go") || filepath.Dir(path) == tests {
			return nil
		}
		relative := strings.TrimPrefix(path, tests+string(filepath.Separator))
		base := filepath.Join(root, "internal")
		if strings.HasPrefix(relative, "cmd"+string(filepath.Separator)) {
			base = root
		}
		source := filepath.Join(base, relative)
		if _, err := os.Stat(source); err == nil {
			return fmt.Errorf("test exists in both locations: %s and %s", source, path)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		result.Replace[source] = path
		// Hide the storage copy so ./... only tests each original package once.
		result.Replace[path] = ""
		return nil
	})
	if err != nil {
		return result, err
	}
	if len(result.Replace) == 0 {
		return result, fmt.Errorf("no Go tests found in %s", tests)
	}
	return result, nil
}

func goCommand(root string, args []string, overlayPath, executable string) *exec.Cmd {
	goBinary := os.Getenv("GO")
	if goBinary == "" {
		goBinary = "go"
	}
	command := []string{args[0], "-overlay", overlayPath, "-toolexec", strconv.Quote(executable) + " --tool"}
	command = append(command, args[1:]...)
	cmd := exec.Command(goBinary, command...)
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GOWORK=off", "FANOUT_TEST_OVERLAY="+overlayPath)
	return cmd
}

func runTool(args []string) error {
	if len(args) == 0 {
		return errors.New("missing Go tool command")
	}
	tool, err := exec.LookPath(args[0])
	if err != nil {
		return err
	}
	// Go 1.23's vet reads files directly without applying -overlay.
	if filepath.Base(tool) == "vet" && strings.HasSuffix(args[len(args)-1], ".cfg") {
		configPath := args[len(args)-1]
		data, err := os.ReadFile(configPath)
		if err != nil {
			return err
		}
		var config map[string]json.RawMessage
		if err := json.Unmarshal(data, &config); err != nil {
			return err
		}
		data, err = os.ReadFile(os.Getenv("FANOUT_TEST_OVERLAY"))
		if err != nil {
			return err
		}
		var mapping overlay
		if err := json.Unmarshal(data, &mapping); err != nil {
			return err
		}
		for _, key := range []string{"GoFiles", "NonGoFiles", "IgnoredFiles"} {
			if raw, ok := config[key]; ok {
				var paths []string
				if err := json.Unmarshal(raw, &paths); err != nil {
					return err
				}
				for i, path := range paths {
					if replacement := mapping.Replace[path]; replacement != "" {
						paths[i] = replacement
					}
				}
				config[key], err = runnerMarshal(paths)
				if err != nil {
					return fmt.Errorf("encode vet config %s: %w", key, err)
				}
			}
		}
		data, err = runnerMarshal(config)
		if err != nil {
			return fmt.Errorf("encode vet configuration: %w", err)
		}
		if err := runnerWriteFile(configPath, data, 0600); err != nil {
			return err
		}
	}
	return toolExec(tool, append([]string{tool}, args[1:]...), os.Environ())
}

func run(args []string) (result error) {
	if len(args) > 0 && args[0] == "--tool" {
		return runTool(args[1:])
	}
	if len(args) == 0 {
		args = []string{"test", "./..."}
	}
	root, err := os.Getwd()
	if err != nil {
		return err
	}
	if args[0] == "--packagesdriver" {
		dir := root
		if configured := os.Getenv("FANOUT_TEST_ROOT"); configured != "" {
			root = configured
		}
		if configured := os.Getenv("FANOUT_DRIVER_DIR"); configured != "" {
			dir = configured
		}
		return editorDriver(root, dir, args[1:], os.Stdin, os.Stdout)
	}
	mapping, err := testOverlay(root)
	if err != nil {
		return err
	}
	temporary, err := os.MkdirTemp("", "fanout-test-overlay-")
	if err != nil {
		return err
	}
	defer func() {
		if err := runnerRemoveAll(temporary); err != nil {
			result = errors.Join(result, fmt.Errorf("remove test overlay directory %s: %w", temporary, err))
		}
	}()
	data, err := runnerMarshal(mapping)
	if err != nil {
		return fmt.Errorf("encode test overlay: %w", err)
	}
	overlayPath := filepath.Join(temporary, "overlay.json")
	if err := runnerWriteFile(overlayPath, data, 0600); err != nil {
		return err
	}
	executable, err := runnerExecutable()
	if err != nil {
		return err
	}
	cmd := goCommand(root, args, overlayPath, executable)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	interrupt := make(chan os.Signal, 1)
	signal.Notify(interrupt, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(interrupt)
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan struct{})
	forwarded := make(chan struct{})
	var forwardErr error
	go func() {
		defer close(forwarded)
		for {
			select {
			case sig := <-interrupt:
				if err := runnerKill(-cmd.Process.Pid, sig.(syscall.Signal)); err != nil && !errors.Is(err, syscall.ESRCH) {
					forwardErr = errors.Join(forwardErr, fmt.Errorf("forward %s to Go process group: %w", sig, err))
				}
			case <-done:
				return
			}
		}
	}()
	err = cmd.Wait()
	close(done)
	<-forwarded
	// Go may exit before a test or compiler does; leave none using the overlay.
	if killErr := runnerKill(-cmd.Process.Pid, syscall.SIGKILL); killErr != nil && !errors.Is(killErr, syscall.ESRCH) {
		err = errors.Join(err, fmt.Errorf("stop remaining Go process group: %w", killErr))
	}
	return errors.Join(err, forwardErr)
}

func runExitCode(err error) int {
	if err != nil {
		log.Printf("test runner: %v", err)
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
				return 128 + int(status.Signal())
			}
			return exit.ExitCode()
		}
		return 1
	}
	return 0
}

func main() { runnerExit(runExitCode(run(os.Args[1:]))) }
