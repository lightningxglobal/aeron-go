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
    public static void main(String[] args)
    {
        for (String message : new String[] {
            "leader heartbeat timeout", "inactive follower quorum",
            "quorum position went backwards: leaderCommitPosition=320 quorumPosition=0",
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
        if (failures != 0) { throw new AssertionError("warning classification failures=" + failures); }
        System.out.println("PASS: expected election warnings accepted; protocol/Archive/service warnings rejected");
    }
}
