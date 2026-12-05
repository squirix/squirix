# Process chaos and register histories

The process chaos suite exercises RF=3 and RF=5 with persistence, replication, automatic failover and quorum reads enabled.
It is Jepsen-style fault testing, not a Jepsen certification or a proof of all cluster executions.

## Checker

`RegisterLinearizability` searches for a single legal order for each key, using a memoized backtracking search.
`RegisterHistory.Check(writes, reads)` remains the fast necessary-condition precheck; the recorded-history `Check` adds the complete search.
The model is a single-writer integer register with unique increasing write values, initially absent (represented by zero).
The public cache API currently has no CAS operation to include in this model.

Acknowledged writes must occur between invocation and response. A timed-out write can occur anywhere after invocation, including
after later acknowledgements, or be omitted. Successful reads must observe the current value. Failed reads are recorded but impose
no state constraint. Equal timestamps overlap. Calls on different keys are checked independently; cross-key transactions are not modeled.
Cancellation interrupts the search without returning a consistency verdict. Search cost can be exponential; a canceled or failed search
does not count as a pass.

Controls include the acknowledged-value resurrection anomaly that the pairwise checker misses, late ambiguous writes,
overlapping reads, exact timestamp boundaries and an independent permutation oracle over 128 small histories.
Artifact round-trip tests preserve both passing and failing verdicts.

`BrokenModeHistoryTests` projects deterministic client-bearing schedules for every non-`None` `BrokenMode` into the same register
history format and checker used by E2E. Every step is selected from `ExploreRunner.NextStates`; no node state is patched by the tests.
The schedules continue through actual client proposals, replication, commit/apply and completed reads rather than treating an internal
invariant violation itself as a register anomaly. The source of test cases enumerates the enum, so adding a mode requires a new schedule.

| Broken mode | Client-visible witness |
| --- | --- |
| `Vote` | A second vote permits two leaders in one term; one acknowledges the target write, the other later reads zero |
| `CurrentTermCommit` | An earlier-term client entry is acknowledged without a current-term majority entry; a later leader serves a read without it |
| `ReadIndex` | A deposed leader serves a stale read without confirming current authority; a separate case reads before recovery has applied an acknowledged entry |
| `RepairCeiling` | Repair without the majority term ceiling permits two leaders in the repaired term, followed by an acknowledged write and stale read |
| `LogOrder` | A longer older-term log wins against a newer-term log containing the acknowledged write, then serves a stale read |

The projection follows one explicit target-key proposal with value one. Election no-ops and filler proposals concern no target-key
write; other keys are omitted. Acknowledgement requires both commit and apply. A completed read requires `ReadReady` and derives the
value from the target entry's term/index and the reader's applied prefix. Logical ticks preserve invocation/response precedence.
The three-node schedules allow six terms, eight entries, 32 in-flight messages, disk repair and reads. Resends use the existing log-rules
catch-up transition with the same bounds; elections remain message-driven. These are deterministic model schedules, not production traces
or an exhaustive exploration of those combined bounds, and not a claim that every internal invariant violation is client-observable.

All five negative histories are rejected both directly and after JSON replay. Each has one well-formed acknowledged write followed by
a completed read returning zero. Paired `BrokenMode.None` executions stop at the protecting rule and leave legal history prefixes;
a non-vacuous normal write/read history passes. The additional recovery/apply pair covers the second `ReadIndex` bypass.

## Process configuration and faults

`tools/chaos/run.cs` starts the built host in separate Linux Docker containers. For disk and clock faults each node has a private 256 MiB ext4 filesystem,
backed by a loop-mounted image and retained across process/container restarts. Cluster mTLS and external HTTPS use a generated
test CA. Cache access uses an ephemeral cluster-specific JWT key. The runner never publishes ports. The client uses only the exported SDK.

The disk and clock scenarios require the output directory on local Linux storage, including when using Docker Desktop. Keep it inside the Linux controller or VM
and copy artifacts to the host after cleanup. Windows/macOS shared folders (`9p`, `drvfs`, `cifs`, `smb2`, `virtiofs`) are rejected before
cluster allocation. Loop-backed disk I/O and uncached `libfaketime` clock-file reads otherwise cross the host file-sharing boundary,
which can stall startup and make a healthy persisted RF=5 cluster miss the 90-second recovery deadline.

The complete schedule exercises the following faults in scheduled and manual runs.

| Fault | Mechanism |
| --- | --- |
| Graceful stop and recovery | Send the observed leader SIGTERM, require a clean exit, observe authority in a higher term, then restart it |
| Abrupt stop and recovery | Kill the observed leader with `SIGKILL`, verify a higher-term replacement, then restart on the same data filesystem |
| Process pause | Pause the observed leader, verify a higher-term replacement through survivors' public metrics, then resume the deposed leader |
| Majority/minority partition | Drop internal TCP traffic in both directions across the split |
| Bridge partition | A bridge node remains connected to both otherwise separated sides |
| One-way partition | Drop only one direction across the split |
| Latency, jitter and bandwidth | `tc netem`: 80 ms delay, 20 ms jitter, 1 Mbit/s on one node |
| Wall-clock step | Per-process libfaketime offset to +300 s and back; monotonic time is preserved |
| Disk full | Fill only the victim's bounded filesystem until actual ENOSPC, then free space and restart |

Each fault lasts at least ten seconds (default fifteen). A paced register workload starts before the fault and continues through
recovery. Every step uses fresh keys, one per replica group, selected with the existing pure key-routing helper.
After the last heal, the client finishes the register workload and saves its histories before the controller restarts the cluster on
its existing disks. The client reads every workload key through every node and checks the histories for lost acknowledgements.
It then verifies that new writes succeed using fresh keys, one per replica group.
After each heal, the runner waits up to 90 seconds for live endpoints, and after the cluster restart it waits up to 90 seconds for readiness.
The final SDK reads retry transient RPC failures for up to one minute per key. Controller failure signals the client to cancel
outstanding calls and save the current history before cleanup.
The runner records the actual fault order and victims, and fails if the client exits early or its report does not contain exactly
one successful chaos test. Node logs and histories are retained on failure.

Process kill does **not** simulate a host power loss or discard the kernel page cache. Torn sectors and lying fsync are not injected.
Leader selection and replacement evidence use `/health/ready` to refresh `/metrics`, without accessing server internals. A recovering
follower's unavailable diagnostics are recorded; a replacement still requires an observed authoritative leader in a higher term.
This exercises a deposed leader
resuming under load, but does not prescribe the exact instruction or lease-boundary instant at which the process pauses.

## Running and reproducing

Use a disposable Linux runner with Docker, the .NET SDK pinned in [global.json](../../global.json), OpenSSL, e2fsprogs and passwordless `sudo`
for mounting the test filesystems.
The node containers need `NET_ADMIN` only for their own network namespaces. The normal CI runner does not use nested Docker.

```sh
bundle="$PWD/.git/chaos-bundle"
dotnet build tests/squirix.e2e.tests/Squirix.E2ETests.csproj -c Release -r linux-x64
mkdir -p "$bundle/client"
cp -a tests/squirix.e2e.tests/bin/Release/net10.0/linux-x64/. "$bundle/client/"
dotnet publish src/squirix.server.host/Squirix.Server.Host.csproj -c Release -r linux-x64 --self-contained false -o "$bundle/server"
cp tools/chaos/start.sh "$bundle/start.sh"
docker build -f tools/chaos/Dockerfile -t squirix-chaos:local "$bundle"
SQUIRIX_FAULT_SEED=1478 dotnet run --file tools/chaos/run.cs -- --replicas 3 --output /tmp/chaos-rf3-1478 --commit "$(git rev-parse HEAD)"
```

The output directory must not already exist. Repeat with `--replicas 5` and a new output directory.
The seed fixes fault order and planned victims. Kill/pause target the observed leader of group `n0`, so their actual victims depend
on elections and are recorded separately. OS scheduling, elections, request timing and network jitter remain nondeterministic.
A rerun with the same seed is a reproduction recipe, not a guarantee of an identical execution.

To reproduce the checker verdict exactly, use the saved history without a cluster:

```sh
SQUIRIX_CHAOS_HISTORY=/absolute/path/0.history.json dotnet test \
  --project tests/squirix.e2e.tests/Squirix.E2ETests.csproj \
  --treenode-filter '/*/*/ProcessChaosTests/SavedHistoryHasLegalOrder'
```

`run.json` records the seed, source revision, replica count, fault schedule and elapsed event times. Each
`control/*.history.json` contains write outcomes and invocation/response timestamps, successful read observations,
and failed read intervals. The workflow uploads logs and TRX for passing and failing runs. CA private keys and disk images
are not uploaded. Cleanup attempts to collect all logs, remove the containers and network, and unmount the filesystems even when one action fails.
`run.json` records cleanup failures separately from scenario failures. Disk image files remain available after cleanup.

## Dynamic cluster correctness runs

Pull request smoke runs launch separate dynamic host processes with private volumes and peer mTLS. They identify serving leaders from the native topology,
stop the observed process abruptly and verify the SDK can continue using the cluster. The RF3 and RF5 handoff scenarios keep separate clients reading and writing
a moving and a stationary key. They record acknowledgements, save the history before stopping all members and restart from the same disks without seeds.
The same clients read both keys and successfully write new values after restart.

The nightly `dynamic-cluster-correctness` job also exercises hosted catalog snapshot installation, slot handoff and native and RESP routing. It checks out
the same tested revision as the checker controls. The `dynamic-cluster-correctness-attempt-*` artifact contains `revision.json`, the test logs and TRX reports.
The `dynamic-histories/` directory in the artifact contains the histories before and after the full restart for each replication width. The matching
`*.fault.json` records the source and target group IDs, ownership epochs, voter set, victim and promoted terms, and fault timestamps. The nightly runs
the same checker again on each saved history without starting any servers. The history scenario stops the currently advertised target leader.
The fault record states whether the victim was the joining node. The disk and clock cases require the joining node to lead its new group.
Use the saved-history command above with the RF3 or RF5 artifact to repeat its verdict locally.

The matching `*.batches.json` groups the source freeze, sealed image and catalog activation or abort by slot, claim and attempt.
The sealed image records the number of stored keys and encoded bytes, including retained outcomes. The stall measures the interval
from the observed applied freeze to the committed catalog activation on processes sharing one monotonic clock. The report lists
the p99 and the slowest completed batch. Attempts with missing boundaries remain in the report with an empty stall value.

The nightly also repeats the RF5 metadata-quorum-loss scenario with a recorded seed. Supply the same workflow dispatch seed to choose the same victim pair.
Compare `quorumLossSeed` in `revision.json` and the actual victim list in `dynamic-quorum-loss-rotation.trx`.

The RF3 large-transfer case moves 66 MiB of acknowledged payloads in one slot. It verifies all values and their remaining TTL
before and after physically stopping the destination leader. The Windows job publishes `dynamic-large-transfer.trx`, and the Linux job publishes
`dynamic-linux-large-transfer.trx`. Both record the ownership epoch, victim, replacement and recovery time in `rf3-large-transfer.json`.

The Windows and Linux dynamic jobs also replace an RF3 metadata voter and confirm new admissions before and after the surviving quorum's
seedless restart. The `rf3-metadata-replacement.json` artifact records the committed operation ID, replaced voter, replacement and the observed
leader at each admission.
The hosted suite also checks the joint configuration before finalization. Separate old and new majorities cannot elect a leader or advance the WAL.
Restoring the link between the two common voters lets the cluster finish the replacement. A second case repeats those checks after every host restarts seedless
with the joint configuration preserved in the WALs and a compacted metadata snapshot.
A separate hosted outage test disables metadata ballots and appends while a data leader stops. Another data leader commits a new value at a higher term,
and the handoff interval stays fenced until metadata recovers.

The Windows hosted checks partition the TCP peer links of live RF3 and RF5 voters. They verify that the isolated former leader and voters without quorum
refuse direct Native and RESP reads and writes. The majority acknowledges a conflicting write in a higher term, and both protocols return the majority's
value after the links reconnect.
The same hosted job rebuilds a destination voter on fresh storage after a handoff, election and WAL compaction. It verifies 66 MiB of active entries,
exact expiries and a retained conditional-write outcome after the group snapshot and bounded entry transfer finish.
An independently admitted learner also installs 66 MiB from a compacted group, then verifies the same entries after its promotion and seedless restart.
A staged 66 MiB handoff also resumes after the first target chunk commits and the target leader stops. The test withdraws the former leader's volume,
verifies the surviving staged prefix before activation, and returns the former voter with empty storage.
Two whole-cluster restart cases retain the frozen interval and its catalog claim across seedless recovery. One restarts before the decision and one after
it. Both resume the same transfer, advance the epoch once and preserve the acknowledged value.
Another hosted case delays two successful peer replies until the source and target groups have elected new leaders and completed the transfer.
The old host still refuses writes when the replies arrive, and the destination retains its acknowledged data.
Two additional hosted cases stage the exact target image before a metadata election and race its decision against an abort.
Each run gives one command priority and delivers the delayed command after the winner commits. The single decision survives a seedless restart.
The commit promotes the target, while the abort releases the source and leaves a resized attempt immune to the original proof.
A separate hosted case holds a client operation at an uncommitted source index. The next leader fills that same index with its current-term no-op,
and the handoff freezes and moves the slot. The displaced client receives no success, the target initially reports its key absent and a new create succeeds.

The separate `dynamic-cluster-balance` matrix runs the RF3 and RF5 expansions to completion. It checks all 16,384 slots and reads values
acknowledged before the join. The four RF3 groups each receive 4,096 slots. The six RF5 groups receive 2,730 or 2,731 slots each.
Each `dynamic-cluster-balance-rf*-attempt-*` artifact includes the tested revision, TRX with progress observations and the final `rf*-whole-balance.json`.

The dynamic correctness job also collects RF3 and RF5 TLS RESP3 samples in `*-replicas-resp-handoff.json`. The same Redis client reads and
writes a moving and a stationary key with zero workload delay while the extra node joins. After handoff it observes automatic recovery following
the abrupt loss of the moving key's elected leader. The performance workflow repeats these cases and uploads them with the native
histories in `slot-handoff-performance-attempt-*`. Each result includes
steady GET/SET latency and throughput, the join samples, physical point requests, redirects, ASK replies, cache commands consuming ASKING, forwards and
the time to the first successful read
after the leader exits. The `native-handoff.trx` and matching `*.timing.json` reports use independent client history timestamps to measure
successful reads and writes before join, during join, after cutover and after recovery. They report per-key p50, p95 and p99 alongside acknowledged
write throughput. The Native and RESP recovery reports measure the first externally observed higher-term route and the first successful client read
from the SIGKILL request.

The Linux process-chaos image also runs the RF3 and RF5 dynamic handoff and election cases with separate server processes and private volumes.
Its `dynamic-handoff/` evidence contains Native histories before and after a disk-preserving seedless restart, RESP measurements
after the target leader exits and one offline replay result per Native history. The rotating partition and disk scenarios use
their listed static layouts.
The election evidence records the joining node elected in its new group and the acknowledged value retained after the joining node is killed.
It also records the joining node elected in an existing group after the incumbent is killed and the surviving original peers restart with older logs.
For each width, `rf*-clock-expiry.json` records a four-minute wall-clock step limited to the joined leader after slot activation.
The original deadline is still in the future on the unadjusted clock when the client observes the miss. After that leader receives SIGKILL,
the higher-term successor retains the expiration and serves a same-slot control value and a newly acknowledged create.
The `rf*-active-disk-loss.json` schedules stop the joined leader, remove its active group directory from the configured storage path and record
the newer leader. That leader reads the old confirmed value and acknowledges an overwrite with the old WAL out of reach. The original node
restarts from its remaining state without a seed and restores the local group from the live quorum.
The conflicting-genesis process case verifies refusal of a changed peer address on an existing volume. It checks that the durable genesis bytes
stay identical and a seedless restart restores the voter set, slot epoch and previously acknowledged value.

The explicit Linux `DynamicPartitionProcessTests` case requires a disposable container already configured with its own network administration
capability. It first isolates the joined primary's peer sockets while the old process and its client endpoints stay reachable. An original voter
wins a higher term and acknowledges a new value. A second loopback fault separates all peers. Direct Native and RESP reads and writes fail at each
voter. Healing preserves both confirmed values and the original epoch. Both protocols still report the attempted fresh key absent.
The Linux nightly uses the same probes with unprivileged TCP relays on the private peer addresses. It resets existing connections and rejects new
ones at each fault boundary. The relay passes the original mTLS streams through and leaves Native and RESP client listeners reachable.
The `rf*-admitted-peer-partition.json` summaries record the fault mechanism, both terms, the number of voters probed and the recovered authority.

## Nightly graceful-stop measurements

The performance workflow runs 30 graceful stops per configuration on the same runner with the product election timing.
It measures RF=3 and RF=5 under a register workload in four modes. The timer control uses ordinary elections.
The successor mode sets `SQUIRIX_EXPERIMENTAL_LEADERSHIP_TRANSFER=1` on all nodes. Production defaults to timer-based elections.
The test gateway can also deliver to all survivors or discard the hint. Both controls use the same server implementation.
Older peers refuse the new peer operations. A failed transfer leaves the ordinary timers armed.

Each JSON sample contains election RPC start times, observed authority, convergence, stop phases and the first successful client write/read probe after shutdown.
The job summary reports pre-vote rounds, the winning campaign type and p50/p95 recovery. Diagnostic polling and SDK retry intervals affect these measurements.
Absolute latency limits apply only on a configured controlled machine.

## Results and acceptance status

Scheduled and manual runs execute the checker controls, the complete fault schedule on RF=3 and RF=5, and a dedicated disk-full
write refusal and recovery test on RF=3. Scheduled runs resolve `develop` once. Manual runs use the selected ref's event SHA. Both triggers run `leader-exit`, where a separate
container holds each node's network namespace across stops. Both triggers run `leader-dns-loss`, which withdraws the stopped
leader's Docker network endpoint and DNS registration and verifies that every survivor remains attached.
These two leader-exit scenarios keep each node's data on a private Docker volume and require the controller to observe a higher-term leader
before 30 seconds have elapsed from the start of the stop or kill command. A poll that finishes at or after the deadline fails the check.
In `leader-dns-loss`, after a `SIGKILL` the runner also waits for a client write and read through the SDK before restarting the killed leader.
It records the elapsed time to that client check in `run.json`.
The reported latency includes the stop command and diagnostic polling. Survivor logs identify transfer attempts in the retiring term.
After the process image builds, a failed scenario leaves the remaining scenarios eligible to run. Both triggers upload register histories,
checker results and node logs.
The checker job also exercises premature transfer emission, stale hints and source identity. Regular CI runs the full model suite.

The checker uses the commit recorded by GitHub for the run, and both matrix jobs check out that same commit.
Filtered control runs fail if no test executes, including when all selected tests are skipped.
The workflow derives each replica factor's seed from the run ID and replica count unless the dispatch supplies a seed.
A rerun keeps the original commit and seed for each replica factor. Artifact names include the attempt number so reports from each attempt
can be compared. Artifact paths remain bounded to their specific temporary directories even if setup fails.

The checker/workload/artifact validation passed 39 tests, including both permutation-oracle cases and a 20,000-operation history.
The ordinary failover suite passed all 70 tests with the complete checker; the protocol-model suite passed all 61 tests,
including 14 client-history controls (five negative modes, five safe counterparts, the recovery/apply pair, a healthy history and enum coverage).
The scheduler, metric-parser, diagnostic and failure-cleanup controls passed fourteen local implementation checks.

Local Linux-container validation on 2026-11-02 used seed `1478`, the working tree based on develop
`2710f51fa0751acdbdf68d34889a681bf596aea7`, .NET 10.0.14, and image
`sha256:6b4ecabb3c74aaa970fbc93e8001e0b2c51f3737e7885cd783342e6fae6d5bb8`.
Docker Desktop hosted a disposable Linux controller with a nested Docker daemon using the `vfs` storage driver;
this local environment differs from the native Linux nightly runner.

| Configuration | Result | Duration | Evidence |
| --- | --- | --- | --- |
| RF=3, all eight faults, full-cluster restart | Passed | 373 s | One executed/passing process test, eight histories, reads through every node |
| RF=5, all eight faults, full-cluster restart | Passed | 497 s | One executed/passing process test, eight histories, reads through every node |

Early integration runs exposed harness setup and synchronization defects: missing client native runtime assets, missing JWT setup,
unrefreshed diagnostic gauges, and reconnecting before restarted endpoints were ready. The final runner fixes those defects.
Local artifacts are retained under `.git/chaos-local/`; successful runs are `rf3-run6` and `rf5-run5`.
No production consistency anomaly was demonstrated or fixed in these runs.

A follow-up RF=5 run with the stronger per-key post-recovery acknowledgement check timed out after the final restart when its
output directory was a Windows bind mount. Startup threads blocked in `p9_client_rpc`. Reopening copies of the same persisted disks
on local Linux storage made all five endpoints live within 26 seconds including setup. The complete seed `1478` RF=5 schedule then
passed in 255 seconds with output on the Linux controller's own filesystem; the final restart took 10.5 seconds to reach live endpoints.
Its single process test passed, saved eight histories, required new acknowledgements for every key and read prior data through all five nodes.
Artifacts are retained under `.git/chaos-local/rf5-native/`. The image was
`sha256:2491294d69ac2640ccb7dd8760a087015f4543af3086415cef6efaa11f5a3827`; the controller includes the host-filesystem guard.
The 90-second endpoint deadline and all consistency assertions remain in effect. Scheduler controls now pass fourteen tests.

Seven consecutive green nightly runs have **not** been established. No cluster anomaly is claimed fixed by this change.
Keep the cluster-wide proof non-goal in `consistency.md`; publish run links and configuration-specific results here only after
actual process runs and the seven-run observation period. The BrokenMode client-history acceptance gap is covered by the controls above;
the seven-run observation period remains outstanding.
