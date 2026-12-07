package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

// These fields follow golang.org/x/tools/go/packages' external driver protocol.
type editorRequest struct {
	Env        []string          `json:"env"`
	BuildFlags []string          `json:"build_flags"`
	Tests      bool              `json:"tests"`
	Overlay    map[string][]byte `json:"overlay"`
}

type editorError struct {
	Pos, Msg string
	Kind     int
}

type editorPackage struct {
	ID, Name, PkgPath, ExportFile                      string
	GoFiles, CompiledGoFiles, OtherFiles, IgnoredFiles []string
	EmbedFiles, EmbedPatterns                          []string
	Imports                                            map[string]string
	Errors                                             []editorError `json:",omitempty"`
}

type editorResponse struct {
	Compiler, Arch string
	GoVersion      int
	Roots          []string
	Packages       []editorPackage
}

type editorGoPackage struct {
	Dir, ImportPath, Name, Export                               string
	GoFiles, CgoFiles, CompiledGoFiles, IgnoredGoFiles          []string
	CFiles, CXXFiles, MFiles, HFiles, FFiles, SFiles, SwigFiles []string
	SwigCXXFiles, SysoFiles, IgnoredOtherFiles                  []string
	EmbedFiles, EmbedPatterns, Imports                          []string
	ImportMap                                                   map[string]string
	DepOnly                                                     bool
	Error                                                       *struct{ Pos, Err string }
}

var editorGo = func(dir string, env []string, args ...string) ([]byte, error) {
	bin := os.Getenv("GO")
	if bin == "" {
		bin = "go"
	}
	cmd := exec.Command(bin, args...)
	cmd.Dir, cmd.Env = dir, env
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	data, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go %s: %w: %s", args[0], err, &stderr)
	}
	return data, nil
}

func editorDriver(root, dir string, patterns []string, input io.Reader, output io.Writer) (result error) {
	var req editorRequest
	if err := json.NewDecoder(input).Decode(&req); err != nil {
		return fmt.Errorf("decode editor request: %w", err)
	}
	mapping, err := testOverlay(root)
	if err != nil {
		return err
	}
	temporary, err := os.MkdirTemp("", "fanout-editor-")
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, runnerRemoveAll(temporary)) }()
	// Retain the physical filenames in metadata so gopls can use editor buffers.
	physical := make(map[string]string)
	for source, storage := range mapping.Replace {
		if storage != "" {
			physical[source] = storage
		}
	}
	bufferIndex := 0
	for path, content := range req.Overlay {
		if !filepath.IsAbs(path) {
			path = filepath.Join(dir, path)
		}
		source := editorSourcePath(root, path)
		if source != path {
			mapping.Replace[path] = ""
			physical[source] = path
		}
		file := filepath.Join(temporary, strconv.Itoa(bufferIndex)+".go")
		bufferIndex++
		if err := runnerWriteFile(file, content, 0600); err != nil {
			return fmt.Errorf("write editor buffer: %w", err)
		}
		mapping.Replace[source] = file
	}
	data, err := runnerMarshal(mapping)
	if err != nil {
		return fmt.Errorf("encode editor overlay: %w", err)
	}
	overlayPath := filepath.Join(temporary, "overlay.json")
	if err := runnerWriteFile(overlayPath, data, 0600); err != nil {
		return err
	}
	env := req.Env
	if len(env) == 0 {
		env = os.Environ()
	}
	env = append(env, "GOWORK=off")
	info, err := editorGo(dir, env, "env", "-json", "GOARCH", "GOVERSION")
	if err != nil {
		return err
	}
	var goenv struct{ GOARCH, GOVERSION string }
	if err := json.Unmarshal(info, &goenv); err != nil {
		return fmt.Errorf("decode Go environment: %w", err)
	}
	version := strings.Split(goenv.GOVERSION, ".")
	if len(version) < 2 {
		return fmt.Errorf("invalid Go version %q", goenv.GOVERSION)
	}
	minor, err := strconv.Atoi(version[1])
	if err != nil {
		return fmt.Errorf("parse Go version: %w", err)
	}
	args := []string{"list", "-e", "-json", "-deps", "-compiled", "-export"}
	args = append(args, req.BuildFlags...)
	args = append(args, "-overlay", overlayPath)
	if req.Tests {
		args = append(args, "-test")
	}
	for _, pattern := range patterns {
		if file, ok := strings.CutPrefix(pattern, "file="); ok {
			if !filepath.IsAbs(file) {
				file = filepath.Join(dir, file)
			}
			file = editorSourcePath(root, file)
			pattern = filepath.Dir(file)
		} else {
			pattern = strings.TrimPrefix(pattern, "pattern=")
		}
		args = append(args, pattern)
	}
	data, err = editorGo(dir, env, args...)
	if err != nil {
		return err
	}
	response := editorResponse{Compiler: "gc", Arch: goenv.GOARCH, GoVersion: minor}
	decoder := json.NewDecoder(bytes.NewReader(data))
	for {
		var listed editorGoPackage
		if err := decoder.Decode(&listed); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return fmt.Errorf("decode editor packages: %w", err)
		}
		pkg := editorPackage{
			ID: listed.ImportPath, Name: listed.Name, ExportFile: listed.Export,
			GoFiles:         editorFiles(listed.Dir, physical, listed.GoFiles, listed.CgoFiles),
			CompiledGoFiles: editorFiles(listed.Dir, physical, listed.CompiledGoFiles),
			OtherFiles:      editorFiles(listed.Dir, physical, listed.CFiles, listed.CXXFiles, listed.MFiles, listed.HFiles, listed.FFiles, listed.SFiles, listed.SwigFiles, listed.SwigCXXFiles, listed.SysoFiles),
			IgnoredFiles:    editorFiles(listed.Dir, physical, listed.IgnoredGoFiles, listed.IgnoredOtherFiles),
			EmbedFiles:      editorFiles(listed.Dir, physical, listed.EmbedFiles),
			EmbedPatterns:   editorFiles(listed.Dir, physical, listed.EmbedPatterns),
			Imports:         make(map[string]string),
		}
		pkg.PkgPath, _, _ = strings.Cut(pkg.ID, " [")
		if pkg.PkgPath == "unsafe" {
			pkg.CompiledGoFiles = nil
		}
		for _, id := range listed.Imports {
			if id != "C" {
				pkg.Imports[id] = id
			}
		}
		for path, id := range listed.ImportMap {
			delete(pkg.Imports, id)
			pkg.Imports[path] = id
		}
		if listed.Error != nil {
			pkg.Errors = append(pkg.Errors, editorError{Pos: listed.Error.Pos, Msg: listed.Error.Err, Kind: 1})
		}
		response.Packages = append(response.Packages, pkg)
		if !listed.DepOnly {
			response.Roots = append(response.Roots, pkg.ID)
		}
	}
	if err := json.NewEncoder(output).Encode(response); err != nil {
		return fmt.Errorf("write editor response: %w", err)
	}
	return nil
}

func editorSourcePath(root, path string) string {
	relative, ok := strings.CutPrefix(path, filepath.Join(root, "internal", "tests")+string(filepath.Separator))
	if !ok || !strings.ContainsRune(relative, filepath.Separator) {
		return path
	}
	base := filepath.Join(root, "internal")
	if strings.HasPrefix(relative, "cmd"+string(filepath.Separator)) {
		base = root
	}
	return filepath.Join(base, relative)
}

func editorFiles(dir string, physical map[string]string, groups ...[]string) []string {
	var out []string
	for _, group := range groups {
		for _, path := range group {
			if !filepath.IsAbs(path) {
				path = filepath.Join(dir, path)
			}
			if stored := physical[path]; stored != "" {
				path = stored
			}
			out = append(out, path)
		}
	}
	return out
}
