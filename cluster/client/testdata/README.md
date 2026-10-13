# Java Aeron Cluster authentication fixture

`AuthenticatedClusterDriver.java` is a test-only Aeron 1.52.3 fixture for the
build-tagged Go interoperability tests. It starts one or three real Java
Cluster members, plus a separate Java Media Driver used by the Go client.

The authenticator accepts three deterministic credential paths:

- `direct-ok` produces `principal-direct`;
- `challenge` produces `challenge-session-<cluster-session-id>` and accepts
  only `response:<challenge>`, producing `principal-challenge`;
- `failover-ok` produces `principal-failover`.

All other direct credentials and challenge responses are rejected. The
clustered service reads `ClientSession.encodedPrincipal()` while processing a
committed ingress message and sends those exact bytes to the Go client. The
expected principal is never supplied by the test request.

Each service also keeps an irreversible, monotonically increasing session-open
count. Rejection cases assert that every live replica's count is still zero
before making the separate healthy follow-up connection; a transient erroneous
open followed by a close therefore cannot satisfy the rejection proof.

Run the fixture with Java 21 and the fixed Aeron JAR:

```sh
PATH=/opt/homebrew/opt/openjdk@21/bin:$PATH \
AERON_JAR=/absolute/path/to/aeron-all-1.52.3.jar \
GOCACHE=/tmp/aeron-go-auth-gocache \
go test -race -tags=aeron ./cluster/client -run '^TestJavaCluster' -count=1 -v -timeout=5m
```

The failover case proves continuity of the committed clustered-service
session: every service replica first observes the same session ID and
principal, the Leader is stopped, the Go client observes a new term and
Leader without another credentials callback, and a message committed under
the new Leader returns the same principal for the same session ID.

This does not claim that the Consensus Module restores a principal for its
own administration authorisation after replay. Aeron 1.52.3 places the
principal in `SessionOpenEvent` for clustered services, while the Consensus
Module's separate `ClusterSession` snapshot/replay path does not restore that
field. That distinct upstream behavior needs separate qualification if an
application depends on Consensus Module administration authorisation across
restart.
