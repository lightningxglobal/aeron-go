import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.cluster.ConsensusModule;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.samples.cluster.ClusterConfig;
import org.agrona.CloseHelper;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** Real consensus only. No Java clustered service is constructed or launched. */
public final class GoServiceConsensusDriver
{
    static Path root;
    static volatile boolean start, stop, faultInjected;
    // Service stopping phase: entered by SERVICES_STOPPING before the Go helpers
    // are asked to stop (RequestStop) and left only when STOP completes.
    static volatile boolean servicesStopping;
    record Request(long sequence, String action, int member, long term) {}
    record State(String phase, long sequence, int member, long term, long role,
        long time, boolean cmRunning, boolean aeronRunning, String error) {}

    static void write(String name, String value) throws Exception
    {
        Path temporary = root.resolve(name + ".tmp");
        Files.writeString(temporary, value);
        Files.move(temporary, root.resolve(name), StandardCopyOption.ATOMIC_MOVE,
            StandardCopyOption.REPLACE_EXISTING);
    }
    static String q(String value) { return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\""; }

    static boolean isExpectedElectionWarning(Throwable ex, boolean injected)
    {
        if (!injected || !(ex instanceof io.aeron.cluster.client.ClusterEvent) ||
            ((io.aeron.cluster.client.ClusterEvent)ex).category() != io.aeron.exceptions.AeronException.Category.WARN)
        { return false; }
        // Exact 1.52.3 election messages only. Default-WARN protocol, replay,
        // Archive and service-client failures must remain fatal.
        String message = ex.getMessage();
        return message.equals("WARN - leader heartbeat timeout") ||
            message.equals("WARN - inactive follower quorum") ||
            // ConsensusModuleAgent.java:2072-2079: a follower whose log recording
            // stopped at the old leader's end of stream (after the old leader's
            // service closed its spy, see TestGoServiceHAQuorumLossClosesLeaderLog).
            message.equals("WARN - log recording stopped: eos=true") ||
            message.matches("WARN - quorum position went backwards: leaderCommitPosition=[0-9]+ quorumPosition=[0-9]+") ||
            message.matches("WARN - followerLogAwait - joinPosition=[0-9]+ greater than logPosition=[0-9]+");
    }

    static final String SERVICE_CLIENT_CLOSED = "WARN - Aeron client in service closed unexpectedly: serviceId=0";

    /**
     * Design O1 (the service stops before its consensus module): the consensus module logs that the
     * service's Aeron client closed, then terminates unexpectedly. Each is expected at most once per
     * member, only inside the service stopping phase, and the termination only after that WARN.
     * Dormant while owners quiesce before the services stop: neither event is then produced.
     */
    static boolean isExpectedStopEvent(Throwable ex, boolean stopping, int earlierWarnings, int earlierTerminations)
    {
        if (!stopping) { return false; }
        if (ex instanceof io.aeron.cluster.client.ClusterEvent &&
            ((io.aeron.cluster.client.ClusterEvent)ex).category() == io.aeron.exceptions.AeronException.Category.WARN)
        { return earlierWarnings == 0 && SERVICE_CLIENT_CLOSED.equals(ex.getMessage()); }
        return ex instanceof io.aeron.cluster.service.ClusterTerminationException &&
            earlierWarnings == 1 && earlierTerminations == 0 && "unexpected termination".equals(ex.getMessage());
    }

    static final class Owner implements Runnable
    {
        final int id, port;
        volatile String config;
        volatile State state;
        volatile Request request;
        final AtomicReference<Throwable> error = new AtomicReference<>();
        int stopWarnings, stopTerminations;
        Owner(int id, int port) { this.id = id; this.port = port; }
        void publish(String phase, long sequence, ConsensusModule cm) throws Exception
        {
            long term = cm == null ? (state == null ? -1 : state.term) : cm.context().leadershipTermIdCounter().get();
            long role = cm == null ? (state == null ? -1 : state.role) : cm.context().clusterNodeRoleCounter().get();
            boolean running = cm != null && cm.conductorAgentInvoker().isRunning();
            boolean aeron = cm != null && cm.context().aeron().conductorAgentInvoker().isRunning();
            if (state == null || !state.phase.equals(phase)) { System.out.println("member=" + id + " phase=" + phase + " sequence=" + sequence + " term=" + term); }
            state = new State(phase, sequence, id, term, role, System.currentTimeMillis(), running, aeron,
                error.get() == null ? "" : error.get().toString());
            write("owner-" + id + ".json", "{\"phase\":" + q(phase) + ",\"sequence\":" + sequence +
                ",\"member\":" + id + ",\"term\":" + term + ",\"role\":" + role +
                ",\"time\":" + state.time + ",\"cmRunning\":" + running + ",\"aeronRunning\":" + aeron +
                ",\"error\":" + q(state.error) + "}");
        }
        public void run()
        {
            MediaDriver driver = null;
            Archive archive = null;
            ConsensusModule cm = null;
            try
            {
                List<String> hosts = Collections.nCopies(3, "127.0.0.1");
                ClusterConfig c = ClusterConfig.create(0, id, hosts, hosts, port, root.toFile(), null);
                String dir = root.resolve("aeron-" + id).toString();
                c.aeronDirectoryName(dir);
                c.errorHandler(ex -> {
                    ex.printStackTrace();
                    // Only source-verified events after an accepted fault are expected.
                    if (isExpectedStopEvent(ex, servicesStopping, stopWarnings, stopTerminations))
                    {
                        if (ex instanceof io.aeron.cluster.service.ClusterTerminationException) { stopTerminations++; }
                        else { stopWarnings++; }
                    }
                    else if (!isExpectedElectionWarning(ex, faultInjected))
                    { error.compareAndSet(null, ex); }
                });
                c.mediaDriverContext().threadingMode(ThreadingMode.SHARED)
                    .dirDeleteOnStart(true).dirDeleteOnShutdown(false)
                    .timerIntervalNs(TimeUnit.MILLISECONDS.toNanos(10))
                    .clientLivenessTimeoutNs(TimeUnit.SECONDS.toNanos(10))
                    .publicationUnblockTimeoutNs(TimeUnit.SECONDS.toNanos(15))
                    .publicationLingerTimeoutNs(TimeUnit.MILLISECONDS.toNanos(100));
                c.archiveContext().threadingMode(ArchiveThreadingMode.SHARED).deleteArchiveOnStart(true);
                ConsensusModule.Context ctx = c.consensusModuleContext();
                ctx.aeronDirectoryName(dir).clusterId(0).serviceCount(1).useAgentInvoker(true)
                    .deleteDirOnStart(false)
                    .ingressChannel("aeron:udp?endpoint=127.0.0.1:" + ClusterConfig.calculatePort(id, port, ClusterConfig.CLIENT_FACING_PORT_OFFSET))
                    .leaderHeartbeatIntervalNs(TimeUnit.MILLISECONDS.toNanos(100))
                    .leaderHeartbeatTimeoutNs(TimeUnit.SECONDS.toNanos(2))
                    .electionTimeoutNs(TimeUnit.SECONDS.toNanos(2))
                    .startupCanvassTimeoutNs(TimeUnit.SECONDS.toNanos(4))
                    .sessionTimeoutNs(TimeUnit.SECONDS.toNanos(60));
                if (ctx.serviceCount() != 1) { throw new IllegalStateException("serviceCount != 1"); }
                driver = MediaDriver.launch(c.mediaDriverContext());
                archive = Archive.launch(c.archiveContext());
                Files.createDirectories(ctx.clusterDir().toPath());
                var s = c.clusteredServiceContext();
                config = "{\"member\":" + id + ",\"aeronDir\":" + q(dir) + ",\"clusterDir\":" + q(ctx.clusterDir().toString()) +
                    ",\"controlChannel\":" + q(ctx.controlChannel()) + ",\"cmStream\":" + ctx.consensusModuleStreamId() +
                    ",\"serviceStream\":" + ctx.serviceStreamId() + ",\"archiveRequestChannel\":" + q(c.archiveContext().localControlChannel()) +
                    ",\"archiveRequestStream\":" + c.archiveContext().localControlStreamId() +
                    ",\"archiveResponseChannel\":\"aeron:ipc?term-length=64k\",\"archiveResponseStream\":20," +
                    "\"snapshotChannel\":" + q(s.snapshotChannel()) + ",\"snapshotStream\":" + s.snapshotStreamId() +
                    ",\"replayChannel\":" + q(s.replayChannel()) + ",\"replayStream\":" + s.replayStreamId() + "}";
                publish("PRE_CM_CONFIG_READY", 0, null);
                while (!start && !stop) { Thread.sleep(1); }
                if (stop) { return; }
                publish("CM_LAUNCH_ENTERED", 0, null);
                cm = ConsensusModule.launch(ctx);
                if (error.get() != null || !cm.conductorAgentInvoker().isRunning())
                    { throw new IllegalStateException("CM launch failed", error.get()); }
                publish("CM_STARTED", 0, cm);
                boolean paused = false;
                long sequence = 0, nextPublish = 0;
                String phase = "CM_STARTED";
                while (!stop)
                {
                    if (servicesStopping)
                    {
                        // Quiesce before any helper stops: the consensus module is never invoked again, so
                        // it cannot terminate underneath this thread and no counter is read after close.
                        publish("QUIESCED", sequence, cm);
                        while (!stop) { Thread.sleep(1); }
                        break;
                    }
                    Request r = request;
                    if (r != null && r.sequence > sequence)
                    {
                        sequence = r.sequence;
                        if (r.action.equals("PAUSE") && (ctx.clusterNodeRoleCounter().get() != 2 || ctx.leadershipTermIdCounter().get() != r.term))
                        { phase = "REJECTED"; }
                        else { paused = r.action.startsWith("PAUSE"); if (paused) { faultInjected = true; } phase = paused ? "PAUSED" : "RESUMED"; }
                        nextPublish = 0;
                    }
                    if (paused) { ctx.aeron().conductorAgentInvoker().invoke(); }
                    else { cm.conductorAgentInvoker().invoke(); }
                    if (error.get() != null || !cm.conductorAgentInvoker().isRunning() || !ctx.aeron().conductorAgentInvoker().isRunning())
                        { throw new IllegalStateException("owner/invoker failure", error.get()); }
                    if (System.nanoTime() >= nextPublish)
                    { publish(phase, sequence, cm); nextPublish = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(25); }
                    Thread.sleep(1);
                }
            }
            catch (Throwable ex)
            {
                error.compareAndSet(null, ex); ex.printStackTrace();
                try { publish("FAILED", -1, cm); } catch (Exception ignored) { ex.printStackTrace(); }
            }
            finally
            {
                CloseHelper.closeAll(ex -> { error.compareAndSet(null, ex); ex.printStackTrace(); }, cm, archive, driver);
                try { publish(error.get() == null ? "OWNER_STOPPED" : "FAILED", -1, null); }
                catch (Exception ex) { error.compareAndSet(null, ex); ex.printStackTrace(); }
            }
        }
    }
    public static void main(String[] args) throws Exception
    {
        root = Path.of(args[0]);
        int port = Integer.parseInt(args[1]);
        Owner[] owners = new Owner[3]; Thread[] threads = new Thread[3];
        MediaDriver client = null;
        try
        {
            for (int i = 0; i < 3; i++)
            { owners[i] = new Owner(i, port); threads[i] = new Thread(owners[i], "cm-owner-" + i); threads[i].start(); }
            client = MediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(root.resolve("aeron-client").toString())
                .threadingMode(ThreadingMode.SHARED).dirDeleteOnStart(true).dirDeleteOnShutdown(false));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (Arrays.stream(owners).anyMatch(o -> o.config == null || o.state == null))
            {
                for (Owner o : owners) { if (o.error.get() != null) { throw new IllegalStateException("pre-CM failure", o.error.get()); } }
                if (System.nanoTime() > deadline) { throw new IllegalStateException("pre-CM deadline"); }
                Thread.sleep(1);
            }
            write("manifest.json", "{\"clientDir\":" + q(root.resolve("aeron-client").toString()) +
                ",\"ingress\":" + q(ClusterConfig.ingressEndpoints(Collections.nCopies(3, "127.0.0.1"), port, ClusterConfig.CLIENT_FACING_PORT_OFFSET)) +
                ",\"members\":[" + owners[0].config + "," + owners[1].config + "," + owners[2].config + "]}");
            long seen = 0;
            while (!stop)
            {
                Path command = root.resolve("command");
                if (Files.exists(command))
                {
                    String[] fields = Files.readString(command).trim().split(" ");
                    long sequence = Long.parseLong(fields[0]);
                    if (sequence > seen)
                    {
                        seen = sequence;
                        switch (fields[1])
                        {
                            case "START_CM": start = true; break;
                            case "STOP": stop = true; break;
                            case "SERVICES_STOPPING":
                                servicesStopping = true;
                                long quiesceDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
                                while (Arrays.stream(owners).anyMatch(o -> o.state == null || !o.state.phase.equals("QUIESCED")))
                                {
                                    for (Owner o : owners)
                                    { if (o.error.get() != null) { throw new IllegalStateException("quiesce failure", o.error.get()); } }
                                    if (System.nanoTime() > quiesceDeadline) { throw new IllegalStateException("quiesce deadline"); }
                                    Thread.sleep(1);
                                }
                                break;
                            // PAUSEF pauses any member (no leader/term check), e.g. followers.
                            case "PAUSE": case "PAUSEF": case "RESUME":
                                int member = Integer.parseInt(fields[2]);
                                owners[member].request = new Request(sequence, fields[1], member, Long.parseLong(fields[3])); break;
                            default: throw new IllegalArgumentException("unknown command");
                        }
                    }
                }
                Thread.sleep(2);
            }
        }
        finally
        {
            stop = true;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
            String failure = "";
            for (int i = 0; i < threads.length; i++)
            {
                Thread thread = threads[i];
                if (thread != null)
                {
                    long remaining = Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
                    thread.join(remaining);
                    if (thread.isAlive() || owners[i].error.get() != null || owners[i].state == null ||
                        !owners[i].state.phase.equals("OWNER_STOPPED"))
                    { failure += " member=" + i + " alive=" + thread.isAlive() + " error=" + owners[i].error.get(); }
                }
            }
            CloseHelper.close(client);
            if (!failure.isEmpty()) { throw new IllegalStateException("owner shutdown failed:" + failure); }
        }
    }
}
