# 10. Agent and cluster roles

`xc_fanout` serves media. `xc_agent` is the node-side control and data-plane agent for XC_VM MAIN. `xc_node` packages both implementations and selects one role by executable name or an explicit `fanout` / `agent` subcommand; it is not a third cluster service. See [`cmd/xc_node/main.go`](../../cmd/xc_node/main.go).

The LB agent's `run` command loads an installed state file before starting. Its default path is `/home/xc_vm/config/cluster/agent.json`; the panel's install or enrolment flow supplies the identity, keys and MAIN URLs. The agent then starts telemetry, its local socket, and the protocol loops. See [`internal/agent/app/agentcmd.go`](../../internal/agent/app/agentcmd.go). A fresh binary alone cannot register a working LB node.

`xc_agent run -role main` is a different role: with `main_agent.json` and the adjacent `main.json` and replica files prepared by XC_VM MAIN, it runs MAIN's data-plane relay. Without the identity it only serves a relay endpoint that answers HTTP 503; that response is not cluster readiness. See [`internal/agent/runtime/mainrole.go`](../../internal/agent/runtime/mainrole.go) and [`internal/agent/app/agentcmd.go`](../../internal/agent/app/agentcmd.go).

Media clients reach the daemon through its client Unix socket or the optional public front. The panel configures streams through the control Unix socket. The agent and daemon communicate through local sockets; route and relay behavior also depends on the panel's signed state. A local `xc_fanout` media test verifies neither registration nor failover across LB nodes.

For code-level MAIN interoperability, run `GOWORK=off go run ./internal/tests test -count=1 ./internal/agent/runtime/` with `XCVM_PANEL_DIR` pointing at a prepared XC_VM checkout and its database/Redis prerequisites. For operational recovery claims, run enrolled agents and clients against a real test MAIN and record route state and fresh decoded frames. Those timings are not established by this document or by the local synthetic bench.
