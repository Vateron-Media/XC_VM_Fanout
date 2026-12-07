package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestEditorDriverKeepsUnsavedTestBuffersSeparate(t *testing.T) {
	root := runnerFixture(t)
	if err := os.MkdirAll(filepath.Join(root, "internal/example"), 0700); err != nil {
		t.Fatal(err)
	}
	for path, content := range map[string]string{
		filepath.Join(root, "go.mod"):                                "module editorfixture\n\ngo 1.23\n",
		filepath.Join(root, "internal/example/value.go"):             "package example\nfunc value() int { return 7 }\n",
		filepath.Join(root, "internal/tests/example/second_test.go"): "package example\n",
	} {
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	first := filepath.Join(root, "internal/tests/example/example_test.go")
	second := filepath.Join(root, "internal/tests/example/second_test.go")
	third := filepath.Join(root, "internal/tests/example/unsaved_test.go")
	request := map[string]any{
		"tests": true,
		"overlay": map[string][]byte{
			"internal/tests/example/example_test.go": []byte("package example\nimport \"strings\"\nfunc draftOne() string { return strings.Repeat(\"x\", value()) }\n"),
			second:                                   []byte("package example\nfunc draftTwo() string { return draftOne() + draftThree() }\n"),
			third:                                    []byte("package example\nfunc draftThree() string { return \"new\" }\n"),
		},
	}
	data, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := editorDriver(root, root, []string{"file=internal/tests/example/unsaved_test.go"}, bytes.NewReader(data), &output); err != nil {
		t.Fatal(err)
	}
	var response editorResponse
	if err := json.Unmarshal(output.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, pkg := range response.Packages {
		if len(pkg.Errors) > 0 {
			t.Fatalf("unsaved buffers cannot be compiled: %v", pkg.Errors)
		}
		if pkg.PkgPath == "editorfixture/internal/example" && pkg.Imports["strings"] == "strings" {
			found = true
			for _, path := range []string{first, second, third} {
				if !strings.Contains(strings.Join(pkg.CompiledGoFiles, "\n"), path) {
					t.Fatalf("missing unsaved buffer %s", path)
				}
			}
		}
	}
	if !found {
		t.Fatal("unsaved test imports were ignored")
	}
	if got, err := os.ReadFile(first); err != nil || string(got) != "package example" {
		t.Fatalf("editor buffer changed the file on disk: %q %v", got, err)
	}
}

func TestEditorDriverLoadsRelocatedTestsInTheirSourcePackage(t *testing.T) {
	root := runnerFixture(t)
	runnerChdir(t, root)
	t.Setenv("FANOUT_TEST_ROOT", root)
	t.Setenv("FANOUT_DRIVER_DIR", root)
	if err := os.MkdirAll(filepath.Join(root, "internal/example"), 0700); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(root, "internal/example/value.go")
	test := filepath.Join(root, "internal/tests/example/example_test.go")
	for path, content := range map[string]string{
		filepath.Join(root, "go.mod"): "module editorfixture\n\ngo 1.23\n",
		source:                        "package example\nfunc value() int { return 7 }\n",
		test:                          "package example\nimport \"testing\"\nfunc TestValue(t *testing.T) { if value() != 7 { t.Fatal(value()) } }\n",
	} {
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	input, err := os.CreateTemp(t.TempDir(), "request")
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	output, err := os.CreateTemp(t.TempDir(), "response")
	if err != nil {
		t.Fatal(err)
	}
	defer output.Close()
	request := map[string]any{"mode": 63, "tests": true, "env": os.Environ()}
	if err := json.NewEncoder(input).Encode(request); err != nil {
		t.Fatal(err)
	}
	if _, err := input.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	stdin, stdout := os.Stdin, os.Stdout
	os.Stdin, os.Stdout = input, output
	t.Cleanup(func() { os.Stdin, os.Stdout = stdin, stdout })
	if err := run([]string{"--packagesdriver", "./internal/example"}); err != nil {
		t.Fatalf("editor package loading failed: %v", err)
	}
	data, err := os.ReadFile(output.Name())
	if err != nil {
		t.Fatal(err)
	}
	var response struct {
		Roots    []string
		Packages []struct {
			PkgPath                  string
			GoFiles, CompiledGoFiles []string
			Errors                   []json.RawMessage
		}
	}
	if err := json.Unmarshal(data, &response); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, pkg := range response.Packages {
		if len(pkg.Errors) > 0 {
			t.Fatalf("package errors: %s", pkg.Errors)
		}
		if pkg.PkgPath == "editorfixture/internal/example" && strings.Contains(strings.Join(pkg.CompiledGoFiles, "\n"), test) {
			found = true
			if !strings.Contains(strings.Join(pkg.GoFiles, "\n"), source) {
				t.Fatal("source and relocated test were not associated")
			}
		}
	}
	if !found || len(response.Roots) == 0 {
		t.Fatalf("missing source package with relocated test: %s", data)
	}
	if _, err := os.Stat(filepath.Join(root, "internal/example/example_test.go")); !os.IsNotExist(err) {
		t.Fatalf("test was copied into the production directory: %v", err)
	}
}

func TestEditorDriverReportsLoadAndProtocolFailures(t *testing.T) {
	sentinel := errors.New("editor I/O failure")
	for _, name := range []string{"request", "test tree", "temporary directory", "buffer write", "overlay encode", "overlay write", "environment command", "environment JSON", "version format", "version number", "list command", "list JSON", "response write", "cleanup"} {
		t.Run(name, func(t *testing.T) {
			root := runnerFixture(t)
			oldGo, oldWrite, oldMarshal, oldRemove := editorGo, runnerWriteFile, runnerMarshal, runnerRemoveAll
			t.Cleanup(func() {
				editorGo, runnerWriteFile, runnerMarshal, runnerRemoveAll = oldGo, oldWrite, oldMarshal, oldRemove
			})
			editorGo = func(_ string, _ []string, args ...string) ([]byte, error) {
				if args[0] == "env" {
					return []byte(`{"GOARCH":"amd64","GOVERSION":"go1.23.12"}`), nil
				}
				return []byte(`{"ImportPath":"fixture","Name":"fixture"}`), nil
			}
			request := `{}`
			var output io.Writer = io.Discard
			switch name {
			case "request":
				request = "{"
			case "test tree":
				root = filepath.Join(root, "missing")
			case "temporary directory":
				t.Setenv("TMPDIR", filepath.Join(root, "missing"))
			case "buffer write":
				request = `{"overlay":{"internal/tests/example/example_test.go":"cGFja2FnZSBleGFtcGxl"}}`
				runnerWriteFile = func(string, []byte, os.FileMode) error { return sentinel }
			case "overlay encode":
				runnerMarshal = func(any) ([]byte, error) { return nil, sentinel }
			case "overlay write":
				runnerWriteFile = func(string, []byte, os.FileMode) error { return sentinel }
			case "environment command":
				editorGo = func(string, []string, ...string) ([]byte, error) { return nil, sentinel }
			case "environment JSON":
				editorGo = func(string, []string, ...string) ([]byte, error) { return []byte("{"), nil }
			case "version format":
				editorGo = func(string, []string, ...string) ([]byte, error) { return []byte(`{"GOVERSION":"unknown"}`), nil }
			case "version number":
				editorGo = func(string, []string, ...string) ([]byte, error) { return []byte(`{"GOVERSION":"go1.invalid"}`), nil }
			case "list command", "list JSON":
				good := editorGo
				editorGo = func(dir string, env []string, args ...string) ([]byte, error) {
					if args[0] == "env" {
						return good(dir, env, args...)
					}
					if name == "list command" {
						return nil, sentinel
					}
					return []byte("{"), nil
				}
			case "response write":
				output = editorFailedWriter{sentinel}
			case "cleanup":
				runnerRemoveAll = func(path string) error {
					if err := os.RemoveAll(path); err != nil {
						t.Error(err)
					}
					return sentinel
				}
			}
			if err := editorDriver(root, root, []string{"pattern=./..."}, strings.NewReader(request), output); err == nil {
				t.Fatal("editor failure was ignored")
			}
		})
	}
}

type editorFailedWriter struct{ err error }

func (w editorFailedWriter) Write([]byte) (int, error) { return 0, w.err }

func TestEditorDriverReturnsPackageErrorsAndImportVariants(t *testing.T) {
	root := runnerFixture(t)
	old := editorGo
	t.Cleanup(func() { editorGo = old })
	editorGo = func(_ string, _ []string, args ...string) ([]byte, error) {
		if args[0] == "env" {
			return []byte(`{"GOARCH":"arm64","GOVERSION":"go1.23.12"}`), nil
		}
		if strings.Join(args, " ") == "" {
			t.Fatal("empty go list arguments")
		}
		return []byte(`{"Dir":` + strconv.Quote(root) + `,"ImportPath":"fixture [fixture.test]","Name":"fixture","GoFiles":["source.go"],"Imports":["fmt","C","dep [fixture.test]"],"ImportMap":{"dep":"dep [fixture.test]"},"Error":{"Pos":"source.go:1","Err":"syntax error"}}
{"ImportPath":"unsafe","Name":"unsafe","CompiledGoFiles":["unsafe.go"],"DepOnly":true}`), nil
	}
	var output bytes.Buffer
	if err := editorDriver(root, root, []string{"pattern=./...", "file=internal/normal.go"}, strings.NewReader(`{"build_flags":["-tags=editor"]}`), &output); err != nil {
		t.Fatal(err)
	}
	var response editorResponse
	if err := json.Unmarshal(output.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.Arch != "arm64" || response.GoVersion != 23 || len(response.Roots) != 1 || response.Roots[0] != "fixture [fixture.test]" {
		t.Fatalf("incorrect compiler/root metadata: %+v", response)
	}
	pkg := response.Packages[0]
	if pkg.PkgPath != "fixture" || pkg.Imports["dep"] != "dep [fixture.test]" || pkg.Imports["fmt"] != "fmt" || pkg.Imports["C"] != "" || len(pkg.Errors) != 1 || pkg.Errors[0].Msg != "syntax error" || pkg.Errors[0].Kind != 1 {
		t.Fatalf("lost package error/import metadata: %+v", pkg)
	}
	if len(response.Packages[1].CompiledGoFiles) != 0 {
		t.Fatal("unsafe pseudo source must not be type-checked")
	}
}

func TestEditorPathsIncludeCLIAndRunnerTests(t *testing.T) {
	root := t.TempDir()
	for path, want := range map[string]string{
		"internal/tests/cmd/xc_node/main_test.go":  "cmd/xc_node/main_test.go",
		"internal/tests/run_test.go":               "internal/tests/run_test.go",
		"internal/tests/shared/redact/new_test.go": "internal/shared/redact/new_test.go",
		"internal/shared/redact/redact.go":         "internal/shared/redact/redact.go",
	} {
		if got := editorSourcePath(root, filepath.Join(root, path)); got != filepath.Join(root, want) {
			t.Fatalf("source path for %s: %s", path, got)
		}
	}
}

func TestEditorGoCommandFailureIsVisible(t *testing.T) {
	t.Setenv("GO", filepath.Join(t.TempDir(), "missing-go"))
	if _, err := editorGo(t.TempDir(), os.Environ(), "env"); err == nil || !strings.Contains(err.Error(), "go env") {
		t.Fatalf("missing Go command was hidden: %v", err)
	}
}

func TestEditorGoCommandUsesPathWithoutGOOverride(t *testing.T) {
	t.Setenv("GO", "")
	data, err := editorGo(t.TempDir(), os.Environ(), "env", "GOARCH")
	if err != nil || strings.TrimSpace(string(data)) == "" {
		t.Fatalf("Go from PATH was not used: %s %v", data, err)
	}
}
