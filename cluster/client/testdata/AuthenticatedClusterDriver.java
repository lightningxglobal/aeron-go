import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.cluster.ClusteredMediaDriver;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredService;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.logbuffer.Header;
import io.aeron.samples.cluster.ClusterConfig;
import io.aeron.security.Authenticator;
import io.aeron.security.SessionProxy;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public final class AuthenticatedClusterDriver
{
    private static final byte[] DIRECT_CREDENTIALS = ascii("direct-ok");
    private static final byte[] FAILOVER_CREDENTIALS = ascii("failover-ok");
    private static final byte[] CHALLENGE_CREDENTIALS = ascii("challenge");
    private static final byte[] DIRECT_PRINCIPAL = ascii("principal-direct");
    private static final byte[] FAILOVER_PRINCIPAL = ascii("principal-failover");
    private static final byte[] CHALLENGE_PRINCIPAL = ascii("principal-challenge");

    private static final class AuthenticationState
    {
        private final byte[] initialCredentials;
        private byte[] challenge;
        private byte[] challengeResponse;
        private boolean challengeSent;

        private AuthenticationState(final byte[] initialCredentials)
        {
            this.initialCredentials = initialCredentials;
        }
    }

    private static final class DeterministicAuthenticator implements Authenticator
    {
        private final Map<Long, AuthenticationState> stateBySession = new HashMap<>();

        public void onConnectRequest(final long sessionId, final byte[] encodedCredentials, final long nowMs)
        {
            stateBySession.put(sessionId, new AuthenticationState(encodedCredentials.clone()));
        }

        public void onChallengeResponse(
            final long sessionId, final byte[] encodedCredentials, final long nowMs)
        {
            final AuthenticationState state = stateBySession.get(sessionId);
            if (null != state)
            {
                state.challengeResponse = encodedCredentials.clone();
            }
        }

        public void onConnectedSession(final SessionProxy sessionProxy, final long nowMs)
        {
            final AuthenticationState state = stateBySession.get(sessionProxy.sessionId());
            if (null == state)
            {
                sessionProxy.reject();
            }
            else if (java.util.Arrays.equals(DIRECT_CREDENTIALS, state.initialCredentials))
            {
                sessionProxy.authenticate(DIRECT_PRINCIPAL.clone());
            }
            else if (java.util.Arrays.equals(FAILOVER_CREDENTIALS, state.initialCredentials))
            {
                sessionProxy.authenticate(FAILOVER_PRINCIPAL.clone());
            }
            else if (java.util.Arrays.equals(CHALLENGE_CREDENTIALS, state.initialCredentials))
            {
                if (!state.challengeSent)
                {
                    state.challenge = ascii("challenge-session-" + sessionProxy.sessionId());
                    if (sessionProxy.challenge(state.challenge))
                    {
                        state.challengeSent = true;
                    }
                }
            }
            else
            {
                sessionProxy.reject();
            }
        }

        public void onChallengedSession(final SessionProxy sessionProxy, final long nowMs)
        {
            final AuthenticationState state = stateBySession.get(sessionProxy.sessionId());
            if (null == state || null == state.challengeResponse)
            {
                return;
            }

            final byte[] expected = ascii("response:" + new String(state.challenge, StandardCharsets.US_ASCII));
            if (java.util.Arrays.equals(expected, state.challengeResponse))
            {
                sessionProxy.authenticate(CHALLENGE_PRINCIPAL.clone());
            }
            else
            {
                sessionProxy.reject();
            }
        }
    }

    private static final class PrincipalEchoService implements ClusteredService
    {
        private volatile Cluster cluster;
        private volatile long openSessionId = -1;
        private volatile byte[] openPrincipal;
        private volatile long openCount;

        public void onStart(final Cluster cluster, final Image snapshotImage)
        {
            this.cluster = cluster;
        }

        public void onSessionOpen(final ClientSession session, final long timestamp)
        {
            openPrincipal = session.encodedPrincipal().clone();
            openSessionId = session.id();
            openCount++;
        }

        public void onSessionClose(
            final ClientSession session, final long timestamp, final CloseReason closeReason)
        {
            if (openSessionId == session.id())
            {
                openSessionId = -1;
                openPrincipal = null;
            }
        }

        public void onSessionMessage(
            final ClientSession session,
            final long timestamp,
            final DirectBuffer buffer,
            final int offset,
            final int length,
            final Header header)
        {
            if (Cluster.Role.LEADER != cluster.role())
            {
                return;
            }

            final byte[] principal = session.encodedPrincipal();
            if (session.offer(new org.agrona.concurrent.UnsafeBuffer(principal), 0, principal.length) <= 0)
            {
                throw new IllegalStateException("failed to publish principal response without retry");
            }
        }

        public void onTimerEvent(final long correlationId, final long timestamp)
        {
        }

        public void onTakeSnapshot(final ExclusivePublication snapshotPublication)
        {
        }

        public void onRoleChange(final Cluster.Role newRole)
        {
        }

        public void onTerminate(final Cluster cluster)
        {
        }
    }

    private static final class Node implements AutoCloseable
    {
        private final PrincipalEchoService service;
        private final ClusteredMediaDriver driver;
        private final ClusteredServiceContainer container;
        private boolean consensusAndServiceClosed;

        private Node(
            final PrincipalEchoService service,
            final ClusteredMediaDriver driver,
            final ClusteredServiceContainer container)
        {
            this.service = service;
            this.driver = driver;
            this.container = container;
        }

        private Cluster.Role role()
        {
            final Cluster cluster = service.cluster;
            return null == cluster ? Cluster.Role.FOLLOWER : cluster.role();
        }

        private void closeConsensusAndService()
        {
            if (!consensusAndServiceClosed)
            {
                consensusAndServiceClosed = true;
                CloseHelper.closeAll(driver.consensusModule(), container);
            }
        }

        public void close()
        {
            closeConsensusAndService();
            CloseHelper.close(driver);
        }
    }

    public static void main(final String[] args) throws Exception
    {
        if (3 != args.length)
        {
            throw new IllegalArgumentException("usage: port-base member-count root-directory");
        }

        final int portBase = Integer.parseInt(args[0]);
        final int memberCount = Integer.parseInt(args[1]);
        final File rootDirectory = new File(args[2]);
        final List<String> hosts = new ArrayList<>(Collections.nCopies(memberCount, "127.0.0.1"));
        final List<Node> nodes = new ArrayList<>();
        MediaDriver clientDriver = null;

        try
        {
            final List<ClusterConfig> configs = new ArrayList<>();
            final List<PrincipalEchoService> services = new ArrayList<>();
            for (int memberId = 0; memberId < memberCount; memberId++)
            {
                final PrincipalEchoService service = new PrincipalEchoService();
                final ClusterConfig config = ClusterConfig.create(
                    0, memberId, hosts, hosts, portBase, rootDirectory, service);
                config.aeronDirectoryName(new File(rootDirectory, "aeron-" + memberId).getAbsolutePath());
                config.mediaDriverContext()
                    .threadingMode(ThreadingMode.SHARED)
                    .dirDeleteOnStart(true)
                    .dirDeleteOnShutdown(true);
                config.archiveContext()
                    .threadingMode(ArchiveThreadingMode.SHARED)
                    .deleteArchiveOnStart(true);
                config.consensusModuleContext()
                    .deleteDirOnStart(true)
                    .ingressChannel("aeron:udp?endpoint=127.0.0.1:" +
                        ClusterConfig.calculatePort(
                            memberId, portBase, ClusterConfig.CLIENT_FACING_PORT_OFFSET))
                    .authenticatorSupplier(DeterministicAuthenticator::new)
                    .leaderHeartbeatIntervalNs(TimeUnit.MILLISECONDS.toNanos(100))
                    .leaderHeartbeatTimeoutNs(TimeUnit.SECONDS.toNanos(2))
                    .electionTimeoutNs(TimeUnit.SECONDS.toNanos(2))
                    .startupCanvassTimeoutNs(TimeUnit.SECONDS.toNanos(4));
                configs.add(config);
                services.add(service);
            }

            final List<ClusteredMediaDriver> drivers = new ArrayList<>();
            for (final ClusterConfig config : configs)
            {
                drivers.add(ClusteredMediaDriver.launch(
                    config.mediaDriverContext(), config.archiveContext(), config.consensusModuleContext()));
            }
            for (int memberId = 0; memberId < memberCount; memberId++)
            {
                final ClusteredServiceContainer container =
                    ClusteredServiceContainer.launch(configs.get(memberId).clusteredServiceContext());
                nodes.add(new Node(services.get(memberId), drivers.get(memberId), container));
            }

            awaitLeader(nodes, 20_000);
            final String clientAeronDirectory = new File(rootDirectory, "aeron-client").getAbsolutePath();
            clientDriver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(clientAeronDirectory)
                .threadingMode(ThreadingMode.SHARED)
                .dirDeleteOnStart(true)
                .dirDeleteOnShutdown(true));

            final String ingressEndpoints = ClusterConfig.ingressEndpoints(
                hosts, portBase, ClusterConfig.CLIENT_FACING_PORT_OFFSET);
            System.out.println("READY " + ingressEndpoints + " " + clientAeronDirectory);
            System.out.flush();

            final BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            String command;
            while (null != (command = reader.readLine()))
            {
                if ("STOP_LEADER".equals(command))
                {
                    final Node leader = findLeader(nodes);
                    if (null == leader)
                    {
                        throw new IllegalStateException("leader not found");
                    }
                    awaitSameOpenSession(nodes, 20_000);
                    leader.closeConsensusAndService();
                    awaitLeader(nodes, 20_000);
                    System.out.println("LEADER_STOPPED " + findLeader(nodes).service.cluster.memberId());
                    System.out.flush();
                }
                else if ("STOP_CLUSTER".equals(command))
                {
                    awaitSameOpenSession(nodes, 20_000);
                    final Node leader = findLeader(nodes);
                    if (null == leader)
                    {
                        throw new IllegalStateException("leader not found");
                    }
                    for (final Node node : nodes)
                    {
                        if (node != leader)
                        {
                            node.closeConsensusAndService();
                        }
                    }
                    leader.closeConsensusAndService();
                    System.out.println("CLUSTER_STOPPED");
                    System.out.flush();
                }
                else if (command.startsWith("ASSERT_OPEN_COUNT "))
                {
                    final long expectedCount = Long.parseLong(command.substring("ASSERT_OPEN_COUNT ".length()));
                    assertOpenCount(nodes, expectedCount);
                    System.out.println("OPEN_COUNT " + expectedCount);
                    System.out.flush();
                }
                else if ("AWAIT_NO_OPEN".equals(command))
                {
                    awaitNoOpenSessions(nodes, 20_000);
                    System.out.println("NO_OPEN");
                    System.out.flush();
                }
                else if ("STOP".equals(command))
                {
                    break;
                }
                else
                {
                    throw new IllegalArgumentException("unknown command: " + command);
                }
            }
        }
        finally
        {
            CloseHelper.quietClose(clientDriver);
            for (int i = nodes.size() - 1; i >= 0; i--)
            {
                CloseHelper.quietClose(nodes.get(i));
            }
        }
    }

    private static Node findLeader(final List<Node> nodes)
    {
        for (final Node node : nodes)
        {
            if (!node.consensusAndServiceClosed && Cluster.Role.LEADER == node.role())
            {
                return node;
            }
        }
        return null;
    }

    private static void awaitLeader(final List<Node> nodes, final long timeoutMs) throws InterruptedException
    {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (null == findLeader(nodes))
        {
            if (System.nanoTime() >= deadline)
            {
                throw new IllegalStateException("timed out waiting for leader");
            }
            Thread.sleep(1);
        }
    }

    private static void awaitSameOpenSession(final List<Node> nodes, final long timeoutMs)
        throws InterruptedException
    {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (true)
        {
            long sessionId = -1;
            byte[] principal = null;
            boolean allMatch = true;
            for (final Node node : nodes)
            {
                if (node.consensusAndServiceClosed)
                {
                    continue;
                }
                final long nodeSessionId = node.service.openSessionId;
                final byte[] nodePrincipal = node.service.openPrincipal;
                if (nodeSessionId < 0 || null == nodePrincipal)
                {
                    allMatch = false;
                    break;
                }
                if (sessionId < 0)
                {
                    sessionId = nodeSessionId;
                    principal = nodePrincipal;
                }
                else if (sessionId != nodeSessionId || !java.util.Arrays.equals(principal, nodePrincipal))
                {
                    allMatch = false;
                    break;
                }
            }
            if (allMatch && sessionId >= 0)
            {
                return;
            }
            if (System.nanoTime() >= deadline)
            {
                throw new IllegalStateException("services did not observe the same committed open session");
            }
            Thread.sleep(1);
        }
    }

    private static void assertOpenCount(final List<Node> nodes, final long expectedCount)
    {
        for (final Node node : nodes)
        {
            if (!node.consensusAndServiceClosed && node.service.openCount != expectedCount)
            {
                throw new IllegalStateException(
                    "service open count=" + node.service.openCount + " expected=" + expectedCount);
            }
        }
    }

    private static void awaitNoOpenSessions(final List<Node> nodes, final long timeoutMs)
        throws InterruptedException
    {
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (true)
        {
            boolean allClosed = true;
            for (final Node node : nodes)
            {
                if (!node.consensusAndServiceClosed && node.service.openSessionId >= 0)
                {
                    allClosed = false;
                    break;
                }
            }
            if (allClosed)
            {
                return;
            }
            if (System.nanoTime() >= deadline)
            {
                throw new IllegalStateException("timed out waiting for committed session close");
            }
            Thread.sleep(1);
        }
    }

    private static byte[] ascii(final String value)
    {
        return value.getBytes(StandardCharsets.US_ASCII);
    }
}
