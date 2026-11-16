# PD131 resource ownership verification

Candidate base: `6a54bcd3d02d5402e39c0169c92d592e4cfcbf21`; branch `codex/resource-lifecycle`.
Evidence root: `/Users/alphawu/work/go/src/matching/.codex/evidence/pd131-resource-hardening`.
Local environment: Go1.27.1, Darwin/arm64. No Linux, Docker, aggregate or lint runs.

## Qualification boundaries

This package covers failed service construction, conductor stop-timeout CnC retention, explicit retry ownership, and exact File mapping release. Matching consumers and dependency pins are unchanged. Exported cleanup-owner recovery is callable by consumers but is not automatically integrated into them. Permanent closeFailed quarantines CnC. A construction panic plus cleanup failure preserves the original panic and reports cleanup failure, without returning a retry owner. The successful-agent mark mapping lifetime omission remains separate.

closeDone confirms the conductor finalizer ended without a recorded closeError; existing nonpanic child Close errors are notified without becoming closeError. This work does not establish general child/reader lifetime qualification. No production performance, HA, DR or failover claim follows.

## Focused evidence

- `memmap-red.json`: registry retention, concurrent repeated-close EINVAL, and stale owner releasing a successor all fail as expected. `memmap-green.json`: three pass, package0.320s, command0.77s.
- `aeron-close-red.json`: early CnC unmap after exact5s stop timeout,16 concurrent unmap attempts, and redundant unmap after successful retry. `aeron-close-green.json`: three pass, package5.435s, command5.96s.
- `aeron-notify-red.json`: synchronous handler reentry produces recursive notifications. `aeron-notify-green.json`: two pass, package0.413s, command0.94s.
- `constructor-red.json`: failed publication/subscription/mark leave actual client open; counter reader comes from an independent mapping; constructor panic fails to release mark/client. `constructor-green.json`: seven pass, command0.69s.
- `constructor-owner-red.json`: initial error loses cleanup cause and retry owner. Fixed owner is tested using errors.As and actual retained-client Close.
- `edge-focused.json`:26 cases pass, command5.97s. Only case exceeding3s is the exact production five-second conductor stop deadline witness; no timeout is raised. Worker cleanup releases and joins the blocked owner, then explicitly closes CnC.
- `cleanup-review-focused.json`: initial three-case regression pass; subsequent source review found one requested old-owner cleanup edit had not applied. `cleanup-review-v2-focused.json`: five cases pass after the actual old-owner registration correction and strengthened close-error assertions.

Each completed command has JSON and time evidence; all except the initial memmap RED also have explicit exit receipt. Initial memmap RED is directly evidenced by its three fail events and package fail. RED subprocess exit destroys otherwise inaccessible buggy mappings before another run. GREEN runs remove test-owned temporary files, mappings and join workers. No drivers were started in this stage.

Engineering corrections and prevention rules are recorded in [HA/DR Engineering Lessons](superpowers/HA_DR_ENGINEERING_LESSONS.md).

## Complete pure unit stage

- `unit-complete.json`:311 pass,0 fail,0 skip; package times aeron5.783s, cluster0.162s, memmap0.106s; command6.14s.
- `unit-race.json`:311 pass,0 fail,0 skip; package times aeron8.729s, cluster1.426s, memmap1.329s; command18.48s including race compilation and instrumented subprocess exit costs.
- `unit-cpu1.json`:311 pass,0 fail,0 skip; package times aeron5.780s, cluster0.356s, memmap0.126s; command6.18s.
- The only individual case above3s in all three runs is the intentional five-second conductor stop-deadline witness,5.00s. No case timed out or hid a failure. CPU1 uses a blocked channel-owned finalizer, not a spin loop.
- After strengthening the stale-owner assertion to pin successor registry ownership, the entire memmap package reran under race (`memmap-strengthened-race.json`,7 pass,1.64s command) and CPU1 (`memmap-strengthened-cpu1.json`,7 pass).
- `mutation-constructor.json`: disabling failure unwind fails all three acquisition-boundary cases. `mutation-early-cnc.json`: bypassing finalization gate fails the exact timeout case before any unmapped read. `mutation-registry-delete.json`: retaining a released entry fails registry removal. `mutation-address-owner.json`: replacing exact File lookup with virtual-address lookup fails successor-owner retention.
- Each mutation returned1 with the intended assertion failure, not a build error. `mutation-restoration.json` records exact SHA-256 restoration after every run; `run_mutations.py` preserves the reproducible mutation definitions. Mutation subprocess exit removes intentionally broken inaccessible entries; test fallback cleanup releases actual live mappings/workers.
- Between runs and at stage end, package .dat/.bin residue checks are empty, all exact-owned worker channels/WaitGroups joined, and no owned watchdog subprocess remains. No MediaDriver, listener or external service was started.

## Concurrent stop-wait correction

Independent design review approved narrowing the outer Close lock after source inspection found that holding it across the conductor stop wait queued callers. `concurrent-timeout-red.json`: two real Close callers took5.002s and10.003s, failing the bounded concurrent-wait assertion. Minimal correction moves the already concurrency-safe conductor Close outside the CnC release mutex. `concurrent-timeout-green.json` verifies both wait concurrently while the same resource-release gate remains serialized. This is not an absolute deadline for adminLock acquisition, application handlers or unmapping.



## Final lock-scope unit revision (v3)

After independent development approval of the narrowed CnC lock, the complete affected scope reran in `unit-v3-complete.json`, `unit-v3-race.json`, and `unit-v3-cpu1.json`:312 pass,0 fail,0 skip in each run. This supersedes the earlier311-case stage for the current production revision. Both retained-CnC timeout and16-caller CnC exactly-once tests pass, as do16-caller File release and successor ownership.

Only two leaves exceed3s: the original single-owner timeout and the new concurrent timeout, each5.00s. Their cause is the exact unchanged production five-second wait; the old10s sequential-wait defect is now caught. `unit-v3-cleanup.json` records every run's package durations, zero package fixture residue, and zero owned watchdog processes. No driver was started. `native-compile.log` is only successful tagged compilation with `[no tests to run]`, not integration evidence.

## Local real-driver integration stage

The reviewed two top-level tests and four scenario subtests passed in `native-v3.json`, package13.206s, command14.00s, no failures or skips. JDK21 and Aeron1.52.3 jar SHA-256 `1d1b9714edbbb72fa59b4c129a664d05c0024198ba634d5795381259ce66720b` were checked by the fixture. `native-v3-source-sha256.json` records the source files for this run before final formatting.

Each of publication rejection, subscription rejection, missing mark directory and successful construction executed10 times. Precise actual-operation boundary and original-error assertions passed. All four reported CnC mapped bytes0→0, goroutines4→4, descriptors7→7. A positive probe first required a visible actual CnC mapping to reject a blind-zero observer. Successful mark mappings were explicitly closed by the test to avoid falsely claiming the separate successful-agent lifetime issue was fixed.

The actual blocked-conductor constructor returned ServiceConstructionCleanupError after the unchanged five-second stop wait; errors.As exposed the actual retained owner. CnC mapped bytes were0 baseline,48,250,880 while retained,0 after explicit owner Close. Repeated owner Close succeeded.

Slow-case analysis: constructor resource top5.99s includes40 actual constructions, per-scenario vmmap observation and driver startup; its four leaves were1.25–1.27s. Timeout top6.88s includes the intentional5s production stop deadline plus actual driver startup and vmmap observation. Both are justified component-resource witnesses; no timeout was increased.

`native-v3-cleanup.json` binds exact driver PIDs68845/68878 to their owned directory paths: both PID queries returned absent, both driver directories and temporary roots were absent. The runner verified this before removing only its successfully acquired shared native lock. No UDP listener was configured. No unrelated process or directory was killed/deleted. Qualification remains local component functionality and resource accounting, not production latency, HA, DR or complete provider lifetime.

## After final formatting

A single final gofmt pass covered only the nine changed Go files. There were no subsequent executable-code changes. `unit-final-complete.json` and `unit-final-race-cpu1.json` then passed the complete affected three-package scope:312 pass,0 fail,0 skip each. The second run combines race detection and CPU1. Both exact-five-second witness leaves passed; all other individual cases were under3s. `unit-final-cleanup.json` records empty fixture residue and no owned watchdog processes after each run.

Real-driver execution predates final formatting; its test and production execution logic did not change afterward. The final format was rechecked with complete pure units, race and CPU1; native was not mechanically repeated. Source manifests distinguish the two revisions. Shared `matching-patches` and matching consumer dependency wiring remain unchanged; adoption requires separate coordination.
