# External Go service consensus fixture

`GoServiceConsensusDriver.java` runs three real Java 1.52.3 ConsensusModules,
Archives and MediaDrivers, plus a client driver. It launches no Java service.
The Go test binary starts three persistent `ClusteredServiceAgent` helpers.
The coordinator lives in `package cluster_test` to avoid the cluster/client
import cycle; the helper lives in `package cluster` to observe actual handles.

Required runtime: Java 21 and the qualified Aeron 1.52.3 all-JAR with SHA-256
`1d1b9714edbbb72fa59b4c129a664d05c0024198ba634d5795381259ce66720b`.
Missing inputs fail explicitly. Local UDP binding must be allowed.

```sh
export JAVA_HOME=/opt/homebrew/opt/openjdk@21
export PATH="$JAVA_HOME/bin:$PATH"
export AERON_JAR=/private/tmp/aeron-all-1.52.3.jar
go test -tags=aeron ./cluster -run '^TestClusteredServiceAgentGoServiceThreeMemberHASmoke$' -count=1 -v -timeout=90s
go test -tags=aeron ./cluster -run '^TestClusteredServiceAgentGoServiceThreeMemberHAPublicationOwnership$' -count=1 -v -timeout=5m
# Run the same commands with -race to instrument coordinator and helper processes.
```

Each member owner creates, launches, invokes, samples and closes its own CM.
Transport/Archive setup publishes `PRE_CM_CONFIG_READY` before any CM launch.
The complete atomic `manifest.json` exports IPC service and Archive streams,
cluster and Aeron directories, and snapshot/replay configuration. All helpers
must publish `HELPER_CONSTRUCTED` before the coordinator writes `START_CM`.
`CM_STARTED` and real recovery/log join/catchup precede client connection.

The atomic `command` file contains a monotonic sequence, action, member and
expected term. Actions are `START_CM`, `PAUSE`, `PAUSEF`, `RESUME`, `SERVICES_STOPPING` and
`STOP`.
Owners validate the current leader/term for `PAUSE` at a duty boundary; `PAUSEF`
pauses any member without that check (used to pause both followers). `PAUSED` is acknowledged
after invoking only the CM's Aeron conductor; `RESUMED` follows a normal CM
invoke. The control thread never reads or invokes a live CM. Java invocations
are not preemptible; external phase deadlines supervise the whole subprocess.
Driver timer/liveness/unblock are explicitly 10ms/10s/15s; linger is 100ms.
After an accepted pause fault, only five source-verified ClusterEvent WARN
message families are allowed: leader heartbeat timeout, inactive follower quorum,
the exact `log recording stopped: eos=true` (followers after the old leader's
service closed its log, `ConsensusModuleAgent.java:2072-2079`),
quorum-position backtracking with numeric positions, and followerLogAwait join
position advancement with numeric positions. Only inside the service stopping
phase, at most once per member each: the exact
`WARN - Aeron client in service closed unexpectedly: serviceId=0` and a following
`ClusterTerminationException` "unexpected termination" (design O1), the
termination only after that WARN. This allowance is currently dormant: owners
quiesce before the helpers stop, so neither event appears in the fixture; the O1
consensus-module behaviour rests only on the Docker run. Exact matching rejects appended
error detail. Unknown WARN, schema/replay/catchup/Archive/service-client errors,
all ERROR/FATAL events, closed invokers and failed barriers fail qualification.

The helper duty hook only samples agent-owned data and publishes immutable
snapshots to an atomic pointer. A test-only writer writes those snapshots.
The coordinator sends one client's tagged barriers through the actual cluster,
checks the same session and service identities, and receives real leader egress.
Followers must return mocked offer results and retain no response handle.
Retired Go handles must be closed. The whole unique response stream is scanned
for all six UDP counter types (1/12/2/9/13/19), including CM-only redirects.
Identity is driver + original registration + Aeron session + stream; channel,
current counter registration, owner and values are recorded. Counter owner is
not required to be the Go client because Java CM can share the original stream.
Settled leaders have exactly one group/six counters and followers have zero.

Smoke performs one actual election and old-leader recovery. Repeated qualification
allows at most 12 leader changes and requires an observed unchanged Go instance
to complete three Leader→Follower→Leader cycles. Every settled barrier and old
counter reclamation must complete before the next fault. Both tests finish with
a real sequenced session close and zero response counters while drivers are alive.
The fixture retains its temporary directory and prints its path for diagnosis;
logs and settled JSON checkpoints can be removed after review.

Deadlines: 20s startup/election/catchup, 5s owner acknowledgments and counter
reclamation, a 5m outer cap (also bounded by the Go test deadline), and 5s
cooperative cleanup before killing stalled subprocesses. The normal test path
first enters the service stopping phase (`SERVICES_STOPPING`: every owner stops
invoking its CM and acknowledges `QUIESCED`, so no CM runs, terminates or has its
counters read after a helper's Aeron client closes), then stops and reaps all Go
helpers (`RequestStop`, result `ErrStopRequested`), then stops and reaps Java, requiring each
owner's OWNER_STOPPED acknowledgment. Every process has exactly one saved Wait
result; nonzero exits, race/FAIL/panic logs and forced kills fail the parent even
after resource assertions succeeded. Helpers accept only the dedicated stop
sentinel when a stop was requested; real errors remain fatal. Forced teardown is
never resource-release evidence. This fixture qualifies response publications;
it does not establish whole-container cleanup, OS crash recovery, snapshots,
arbitrary partitions or absence of the previously reported conductor-close race.

The supervision/classification regressions use subprocess probes after a
resource-success checkpoint. Run the real data-race probe only with `-race`:

```sh
AERON_HA_REAL_RACE_PROBE=1 go test -race -tags=aeron ./cluster \
  -run '^TestGoServiceHA(StopPreservesUnexpectedError|RejectsLateProcessFailures|JavaWarningClassification)$' \
  -count=1 -v -timeout=45s
```

The probe log intentionally contains rejected child FAIL/race diagnostics; the
outer test must pass only after observing their propagation to the coordinator.
