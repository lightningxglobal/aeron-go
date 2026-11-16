# PD131 resource ownership hardening (design v3)

Base: `6a54bcd3d02d5402e39c0169c92d592e4cfcbf21`.
Worktree: `/Users/alphawu/work/go/src/matching/.codex/worktrees/aeron-resource-hardening`.
Branch: `codex/resource-lifecycle`. Shared source and matching dependency pins remain untouched.

## Requirements and causes

1. `NewClusteredServiceAgent` must release resources acquired before a failed construction exactly once, preserving the construction error and cleanup error identities. Current publication, subscription and mark-file errors abandon the connected client. It also maps CnC a second time, discards the mapping handle and ignores its error.
2. `Aeron.Close` must retain CnC while conductor cleanup is unconfirmed. Current code unmaps after the conductor's five-second stop timeout. Successful explicit later Close must safely finish release.
3. `memmap.File.Close` must remove successful ownership from its registry and be idempotent and safe under concurrent calls. Current lookup uses a reusable virtual address and retains stale entries, allowing a stale File to unmap a successor.

No general resource framework, timeout increases, arbitrary retries, shared-checkout changes, dependency adoption, performance qualification, HA/DR qualification or public borrower-lifetime API are included.

## Ownership

| Resource | During construction | On success | On failure |
| --- | --- | --- | --- |
| Aeron conductor/CnC/publications/subscriptions | Connected client, temporarily owned by constructor | Agent owns client | Constructor calls client Close once |
| CounterReader | Borrowed from connected client | Agent borrows client reader | No separate mapping to release |
| Mark mapping | Constructor once acquired | Agent owns mark mapping | Constructor closes mapping before client |
| File mapping | Exact File owner in registry | Same owner until release | Failed Unmap retains owner for explicit retry |
| Timed-out conductor CnC | Aeron retains mapping | Later successful Close releases | Timeout/closeFailed returns error, mapping retained |

Successful agent mark-file release is a preexisting separate omission: existing `onClose` only updates the mark timestamp. This constructor slice transfers that resource as today; it does not claim leak-free successful-agent lifetime.

## Constructor design

Use a private construction-steps helper patterned on existing `cluster/client` construction steps. Seams are precise Connect, AddPublication, AddSubscription, CounterReader, NewClusterMarkFile, closeAeron and closeMark operations; production uses real methods. Tests replace or wrap steps, rather than global functions.

After Connect succeeds, install deferred unwind immediately. On normal construction failure, close the client once. If cleanup succeeds, return the original operation error unchanged. If cleanup returns an error or panics, return exported `*ServiceConstructionCleanupError`, retaining that exact client and an immutable `errors.Join(operationError, cleanupError)`. Its Error and Unwrap methods preserve errors.Is identities; its Close method retries the retained client Close. Callers use `errors.As(err, &cleanupErr)` then `cleanupErr.Close()` to release a timed-out client once its conductor exits. Concurrent retry calls use Aeron.Close serialization. Repeated retries after successful release are idempotent. A permanently unconfirmed child close remains safely quarantined and returns its error; this is not zero-residue cleanup. No background worker or automatic retry is added. On success, ownership transfers and unwind does nothing. Publications/subscriptions are client-owned; do not close them separately. Borrow `client.CounterReader()` instead of a second `counters.MapFile`.

Install mark cleanup immediately after mark acquisition; there is currently no normal error return after that point. On a construction panic, preserve and re-panic the original value unchanged. Attempt all acquired cleanup operations even if a cleanup panics. Convert cleanup panics to cleanup errors; emit a single cold error diagnostic for cleanup errors because a panic cannot also return an error. Guard the diagnostic call against panic so it cannot mask the original panic. Normal failures return errors without new logs. A cleanup panic during normal failure is returned in ServiceConstructionCleanupError. An error-valued cleanup panic is wrapped with `%w` so errors.Is works. If both construction and cleanup panic/fail, preserving the original panic means there is no returned error to deliver a retry handle: retained mappings are quarantined and cleanup failure is reported, with no claim of guaranteed release or owner retrieval on that combined path.

Alternatives: separate pub/sub cleanup duplicates client ownership and risks double release. Keeping a second CnC mapping adds unnecessary ownership and an extra failure point. A general cleanup stack is unnecessary for two independently owned resources.

## Aeron.Close design

Add a cold CnC-release mutex and release flag. Each caller asks the already concurrency-safe conductor Close to finish outside this mutex, under its unchanged five-second wait; the mutex serializes only CnC gate/unmap/release state. Holding the outer mutex across conductor Close would queue multiple five-second waits, so concurrent callers must wait concurrently. This does not create an absolute deadline for all of Close: conductor adminLock acquisition, callbacks and unmapping can still take time. Only a closed `conductor.closeDone` authorizes CnC release for this stop-lifecycle fix. It confirms the finalizer ended without a recorded closeError, not a general borrower lifetime qualification: existing nonpanic child Close errors reach callbacks without populating closeError. `closeFailed` means a child's physical release remains unconfirmed, so retain CnC permanently and return its conductor error. Timeout also retains CnC, returns the existing timeout error, and requires explicit later Close. There is no background reaper.

After conductor success, attempt CnC Close if not already released. Success marks it released; failure retains ownership and error identity and permits an explicit later retry. Concurrent and repeated successful Close calls unmap once. Notify the existing error handler after releasing the lifecycle mutex. A cold `notifyingCloseErrors` flag, protected by that mutex, suppresses nested or concurrent notification while an outer notification is active. Claim it under the mutex before notifying; reset it in a deferred locked action even if the handler panics. A handler may synchronously reenter Close and obtain its own result without recursively notifying itself. Concurrent calls during notification likewise return their own errors without an additional notification. This bounds error-handler recursion without holding a mutex while invoking application code. Caller must continue to obey the existing prohibition on synchronous Close from conductor handlers.

Alternatives: increasing the stop timeout does not establish safety. An asynchronous reaper adds hidden ownership/error reporting. Releasing on closeFailed ignores unconfirmed child borrowers. sync.Once prevents retry after CnC unmap failure.

The existing both-fail test must be updated: a failed conductor now deliberately suppresses CnC release, so those two errors cannot occur in one Close attempt. Conductor errors retain their existing identities/representation; eligible CnC errors remain errors.Is-visible.

## File.Close design

Use a per-File cold Close mutex, with the private registry keyed by exact `*File` owner rather than virtual address. Store the real `mapper.MMap` there. Close locks that File, looks up its mapping, and invokes the real Unmap. After success, delete its own entry; later calls return nil. On failure, retain the entry and return the unmodified error, allowing explicit retry. A zero-value File.Close returns nil. Registry identity prevents an old File from finding a successor mapping even if the OS recycles the address.

Keep pointer and size descriptors immutable; this work does not authorize reads concurrent with unmapping. Existing borrowers must be joined before closing. Copying a mutex-bearing File is unsupported; factories return pointers.

Alternatives: address-keyed entries with owner tokens add checks without benefit. sync.Once makes transient unmap failures unreleasable. Removing registry before Unmap loses ownership on failure.

## File map and verification

Production: `cluster/clustered_service_agent.go`, `aeron/aeron.go`, `aeron/util/memmap/memmap.go`.
Tests: new constructor tests and tagged real-driver construction tests, new Aeron close lifecycle tests plus adjusted `aeron/aeron_test.go`, new memmap close tests. Existing `TestMmapBasics` must move its fixture to `t.TempDir` and pre-register cleanup before complete package testing; it currently leaves `mmap.bin` in the package directory.

TDD: failed construction at each acquisition boundary, exact error identities, errors.As retained-owner recovery after cleanup failure, success ownership transfer, early failure and panic cleanup; real mappings showing registry removal, repeated/concurrent close and unaffected successor; controlled conductor owner proving CnC remains mapped through exact five-second timeout and later release; persistent closeFailed error handler reentry returns its error without recursive notification; handler panic resets the notification guard. Use actual production close and real mapping operations; test wrappers inject only precise step failures. One exact five-second timeout test is intentional and classified as a production timeout witness; do not add a configurable timeout solely for tests.

Layer order: focused RED; minimal implementation; focused GREEN; independent development review; complete pure affected `./aeron ./cluster ./aeron/util/memmap`, race and CPU1; independent unit approval; real local Java driver cases; independent integration review; final one-time gofmt plus affected retests; final actual-diff review; commit only after root relays APPROVE. No Linux, Docker, aggregate or lint gates.

Each test pre-registers cleanup, joins exact-owned workers/processes and removes exact-owned files/mappings/listeners before another run. Capture per-case durations and inspect any case over three seconds. Reverse mutations must detect omitted constructor unwind, early CnC release, and broken registry/idempotence. Preserve owned raw evidence and a formal verification report; report qualification limits precisely.

## Availability and hot-path impact

Retaining an unconfirmed mapping favors memory safety over a false successful shutdown. It does not establish failover readiness, reader lifetime safety, or production availability. Changes occur only on construction and Close; no per-message lock, allocation or scheduling change is introduced.
