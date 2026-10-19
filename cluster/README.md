# aeron-go/cluster

Implementation of [Aeron Cluster](https://github.com/real-logic/Aeron/tree/master/aeron-cluster) service container in Go.
Most structs and functions have near one-to-one parity with the Java classes and
methods on which they are based.

The [Java media driver, archive and consensus module](https://github.com/real-logic/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/ClusteredMediaDriver.java)
must be used to run a cluster.

The [Aeron Cluster
protocol](http://github.com/real-logic/aeron/blob/master/aeron-cluster/src/main/resources/cluster/aeron-cluster-codecs.xml)
is specified in xml using the [Simple Binary Encoding (SBE)](https://github.com/real-logic/simple-binary-encoding).

## Current State
The implementation is functional and mostly feature complete, including support
for snapshotting, timers, multiple services within the same cluster, sending messages
back to cluster sessions, and service mark files. The [Cluster](cluster.go) interface
lacks of the methods of its [Java equivalent](https://github.com/real-logic/aeron/blob/master/aeron-cluster/src/main/java/io/aeron/cluster/service/Cluster.java),
but these would be trivial additions.

## Examples

[echo_service.go](../examples/cluster/echo_service.go) implements a basic echo service and can be
used in place of its [Java equivalent](https://github.com/real-logic/aeron/blob/master/aeron-samples/src/main/java/io/aeron/samples/cluster/EchoService.java).

[throughput_test_client.go](../examples/cluster_client/throughput_test_client.go) implements an example
of using the cluster client. 

## Deviations from Java 1.52.3

* **Leader log end.** A Leader's service reads the log through a spy capped at
  the commit position. When the consensus module steps down it closes its log
  publication, but the driver keeps that publication draining until every spy
  reaches the producer position, which a commit-capped spy never does when the
  log has an uncommitted tail; the Java service would keep its Leader role. Here
  the top-level duty closes the log once the image's end-of-stream position is
  set (`EndOfStreamPosition() != MaxInt64`) and everything committed has been
  read, then becomes a Follower. Only the consensus module closing its own log
  publication sets that position, and replay joins use the Follower role, so it
  does not fire in steady state, during `LEADER_REPLAY` or on re-election.
  Re-check this when upgrading the Java version.
* **Termination.** `StartAndRun` returns `ErrStopRequested` after `RequestStop`,
  `ErrAeronClosed` when the Aeron client closed, and `*ClusterTermination` for a
  termination position (`Expected` only when the log position equals it), a
  reclaimed commit position counter (`Reclaimed`, checked by state and
  registration id on the slow tick rather than an unavailable-counter callback)
  or a fatal agent failure (`Err`). Checkpoints in the agent idler unwind through
  service callbacks with a private sentinel, as Java's `AgentTerminationException`;
  only `StartAndRun` and `DoWork` recover it. Termination acks are bounded to five
  attempts. Waits inside the Archive client use `ArchiveOptions.IdleStrategy`
  and are bounded only by their `Timeout`; they do not observe `RequestStop`.

# Backlog
 * godoc improvements
 * testing
 * cluster session close handling (avoid sending duplicate close requests to consensus module)
 * SBE encoding/decoding improvements
