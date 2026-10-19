import io.aeron.cluster.client.ClusterEvent;
import io.aeron.exceptions.AeronEvent;
import io.aeron.exceptions.AeronException;

/** Executable classification regression against the fixture's actual handler predicate. */
public final class GoServiceConsensusWarningProbe
{
    static int failures;
    static void check(String name, Throwable event, boolean faultInjected, boolean expected)
    {
        boolean actual = GoServiceConsensusDriver.isExpectedElectionWarning(event, faultInjected);
        if (actual != expected)
        {
            failures++;
            System.err.println("classification mismatch " + name + ": expected=" + expected + " actual=" + actual);
        }
    }
    static void checkStop(String name, Throwable event, boolean stopping, int warnings, int terminations, boolean expected)
    {
        boolean actual = GoServiceConsensusDriver.isExpectedStopEvent(event, stopping, warnings, terminations);
        if (actual != expected)
        {
            failures++;
            System.err.println("stop classification mismatch " + name + ": expected=" + expected + " actual=" + actual);
        }
    }
    public static void main(String[] args)
    {
        for (String message : new String[] {
            "leader heartbeat timeout", "inactive follower quorum",
            "quorum position went backwards: leaderCommitPosition=320 quorumPosition=0",
            "log recording stopped: eos=true",
            "followerLogAwait - joinPosition=512 greater than logPosition=320" })
        {
            check("expected election " + message, new ClusterEvent(message), true, true);
            check("no injected fault " + message, new ClusterEvent(message), false, false);
            check("ERROR " + message, new ClusterEvent(message, AeronException.Category.ERROR), true, false);
            check("FATAL " + message, new ClusterEvent(message, AeronException.Category.FATAL), true, false);
            check("wrong event type " + message, new AeronEvent(message, AeronException.Category.WARN), true, false);
        }
        for (String message : new String[] {
            "expected schemaId=111, actual=999",
            "unexpected image close when replaying log: position=320",
            "unexpected recording stop during catchup: position=320",
            "unexpected image close during catchup: position=320",
            "catchup replay failed - Archive ERROR response",
            "Aeron client in service closed unexpectedly: serviceId=0",
            "no catchup progress: commitPosition=320 limitPosition=640",
            "unknown warning",
            "leader heartbeat timeout: Archive failed",
            "quorum position went backwards: leaderCommitPosition=320 quorumPosition=0 unexpected",
            "followerLogAwait - joinPosition=512 greater than logPosition=320 unexpected" })
        {
            check("fatal default WARN " + message, new ClusterEvent(message), true, false);
        }
        ClusterEvent closed = new ClusterEvent("Aeron client in service closed unexpectedly: serviceId=0");
        Throwable terminated = new io.aeron.cluster.service.ClusterTerminationException(false);
        checkStop("service client closed while stopping", closed, true, 0, 0, true);
        checkStop("second service client closed", closed, true, 1, 0, false);
        checkStop("service client closed outside stopping", closed, false, 0, 0, false);
        checkStop("ERROR service client closed", new ClusterEvent(closed.getMessage(), AeronException.Category.ERROR), true, 0, 0, false);
        checkStop("other WARN while stopping", new ClusterEvent("leader heartbeat timeout"), true, 0, 0, false);
        checkStop("unexpected termination after the WARN while stopping", terminated, true, 1, 0, true);
        checkStop("unexpected termination without a prior WARN while stopping", terminated, true, 0, 0, false);
        checkStop("second unexpected termination", terminated, true, 1, 1, false);
        checkStop("unexpected termination outside stopping", terminated, false, 0, 0, false);
        checkStop("expected termination while stopping", new io.aeron.cluster.service.ClusterTerminationException(true), true, 0, 0, false);
        if (failures != 0) { throw new AssertionError("warning classification failures=" + failures); }
        System.out.println("PASS: expected election warnings accepted; protocol/Archive/service warnings rejected");
    }
}
