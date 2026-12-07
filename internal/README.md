# Internal packages

The source tree is grouped by runtime responsibility:

- `agent/` — the XC_VM cluster agent, its protocol and node-side runtime.
- `fanout/` — the live fan-out daemon, HTTP front, gateway and stream lifecycle.
- `media/` — transport-stream, HLS, fMP4, source and remux primitives.
- `shared/` — small packages used by more than one runtime.
- `testkit/` — fixtures and adapters used only by tests.
- `tests/` — Go test files, mirroring the source paths (`tests/fanout/front/`
  tests `fanout/front/`; `tests/cmd/` tests the top-level `cmd/` packages).

Dependencies should point down this list: applications may compose domain packages;
domain packages may use `media` and `shared`; production packages must not import
`testkit`. The agent and fan-out runtimes communicate through their socket protocols,
not by importing one another.

`agent/runtime` is the remaining migration seam. New unrelated behaviour should not
be added directly to its `Agent` type: prefer a focused package with state owned by
that package, then let the runtime compose it.

Run `make test`, `make test TEST_FLAGS="-race -cover"`, or `make vet` from the
repository root. For a single package or test, use
`GOWORK=off go run ./internal/tests test -v ./internal/fanout/front -run TestName`.
The runner uses Go's `-overlay` to compile the relocated tests in their original
packages, preserving private access, working directories and fixture paths. It
does not copy files into the source tree. Add new `*_test.go` files under
`internal/tests/`, following the same layout; `testdata` stays with the source.

Plain `go test` and `go vet` do not load this overlay; use the commands above.
Coverage still refers to the production source paths.

VS Code's workspace settings configure `internal/tests/gopackagesdriver.sh` for
`gopls`. It uses Go's package-driver protocol to associate the physical test files
with their source packages, including unsaved editor buffers. Private symbols,
diagnostics and navigation work without copying tests into the source tree.
After updating an already open workspace, run **Go: Restart Language Server** if
old diagnostics remain. Other editors can set `GOPACKAGESDRIVER` to the absolute
path of this script. Run tests with the runner commands above; native IDE test
actions also need the execution overlay.
