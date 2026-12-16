# Fair-share verification and rollout

The node image passes `FAIR_SHARE_MBPS` to the server process as
`XRAY_FAIR_SHARE_MBPS`. Leave it unset for legacy mode. The value is **one
combined budget** for authenticated VLESS upload and download bytes, not a
per-user cap, a NIC speed measurement, or an adaptive WAN estimator. Use a
verified sustainable rate for a single external interface and single core.
Do not enable on a mixed-protocol deployment.

The scheduler groups pending buffer grants by numeric account ID and rotates
directions and pending requests within an account. Idle accounts retain no
bandwidth. The 64 MiB reservation limit covers queued grant bytes, not all
buffers or process RSS. `throughputMbps` measures granted bytes (including
framing), not remote goodput. `queueDelayMs` is the latest completed grant's
wait, not a latency percentile. `competingAccounts` is an instantaneous
snapshot; `bypassed` counts unidentified sessions since process start.

## Reproduce in a Linux lab

Use Go 1.27 with cached dependencies, isolated loopback networking and an
otherwise idle host. Avoid concurrent compilers or other benchmarks.

```sh
export GOFLAGS=-buildvcs=false
go test -race ./proxy/vless/inbound -run '^Test(AccountCap|FairShare)'
go test -count=1 -v ./testing/scenarios -run '^TestAccount(CapReality|FairReality)$'
go build -trimpath -o /tmp/fair-xray ./main
export XRAY_BENCH_BINARY=/tmp/fair-xray
XRAY_BENCH_COMPETITION=1 go test -count=1 -v ./testing/scenarios -run '^TestAccount(Competition|XUDPCompetition)$'
```

For `TestAccountPerformance`, run the same fixture sequentially against the
previous image binary (`XRAY_BENCH_MBPS=0`) and the candidate (positive
budget), setting `XRAY_BENCH_BINARY` for each. Compare CPU only at matched
throughput. A variable loopback baseline or a demand-limited run does not
certify a VPS. Check throughput, p95, CPU, RSS, retransmits and account shares
before approving any rollout.

For matched CPU tests, set `XRAY_BENCH_OFFERED_MBPS=800` on **both**
executions (400 Mbps in each direction). The fixture requires each direction
to stay within 2% of its target. Compare the three 60-second server CPU
samples and p95 probe times separately; the test does not automatically
approve those gates. Unset the variable for the independent saturation test
at `XRAY_BENCH_MBPS=1000` (at least 950 Mbps in every run).

For four paired 800 Mbps comparisons with reversed order on even pairs,
set `XRAY_BENCH_BASELINE` and `XRAY_BENCH_BINARY` to distinct absolute
paths and run `go test -timeout 15m -count=1 -v -run '^TestAccountMatchedPerformance$' ./testing/scenarios`.
Use an isolated Linux amd64 container. The test restarts the fixture for
each measurement. Review CPU and p95 deltas per pair, not just averages.

## Rollout boundary

Keep the previous image digest and Compose settings. First verify the new
image without automatic mode, preserving existing policy state. Follow
`backend/docs/node-account-cap.md` for target locking and confirmed retirement.
Missing policy acknowledgments are a stop condition, not permission to erase
records. Only after clearance and explicit deployment approval enable the
measured budget on the selected node. Check `mode=automatic`, expected
budget, fresh sample, zero bypasses and zero active manual policies.
Image replacement can disconnect sessions. On regression remove the budget,
restore the prior digest, retain the backend write lock and verify connectivity
and usage counters. Do not replay revoked manual limits.
