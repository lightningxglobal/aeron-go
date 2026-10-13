//go:build aeron

package client

import (
	"bufio"
	"bytes"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	aeronatomic "github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/logbuffer"
)

const javaAuthDriverClass = "AuthenticatedClusterDriver"

var nextJavaAuthPortBase atomic.Int64

type javaAuthListener struct {
	mu             sync.Mutex
	connected      int
	newLeaders     int
	messages       [][]byte
	errors         []string
	disconnections []string
}

func (l *javaAuthListener) OnConnect(*AeronCluster) {
	l.mu.Lock()
	l.connected++
	l.mu.Unlock()
}

func (l *javaAuthListener) OnDisconnect(_ *AeronCluster, details string) {
	l.mu.Lock()
	l.disconnections = append(l.disconnections, details)
	l.mu.Unlock()
}

func (l *javaAuthListener) OnMessage(
	_ *AeronCluster,
	_ int64,
	buffer *aeronatomic.Buffer,
	offset int32,
	length int32,
	_ *logbuffer.Header,
) {
	message := make([]byte, length)
	buffer.GetBytes(offset, message)
	l.mu.Lock()
	l.messages = append(l.messages, message)
	l.mu.Unlock()
}

func (l *javaAuthListener) OnNewLeader(*AeronCluster, int64, int32) {
	l.mu.Lock()
	l.newLeaders++
	l.mu.Unlock()
}

func (l *javaAuthListener) OnError(_ *AeronCluster, details string) {
	l.mu.Lock()
	l.errors = append(l.errors, details)
	l.mu.Unlock()
}

func (l *javaAuthListener) snapshot() (int, int, [][]byte, []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	messages := make([][]byte, len(l.messages))
	for i := range l.messages {
		messages[i] = append([]byte(nil), l.messages[i]...)
	}
	return l.connected, l.newLeaders, messages, append([]string(nil), l.errors...)
}

type javaAuthCredentials struct {
	initial      []byte
	response     func([]byte) []byte
	mu           sync.Mutex
	initialCalls int
	challenges   [][]byte
}

func (c *javaAuthCredentials) EncodedCredentials() ([]byte, error) {
	c.mu.Lock()
	c.initialCalls++
	c.mu.Unlock()
	return append([]byte(nil), c.initial...), nil
}

func (c *javaAuthCredentials) OnChallenge(challenge []byte) ([]byte, error) {
	c.mu.Lock()
	c.challenges = append(c.challenges, append([]byte(nil), challenge...))
	c.mu.Unlock()
	return append([]byte(nil), c.response(challenge)...), nil
}

func (c *javaAuthCredentials) recordedChallenges() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	result := make([][]byte, len(c.challenges))
	for i := range c.challenges {
		result[i] = append([]byte(nil), c.challenges[i]...)
	}
	return result
}

func (c *javaAuthCredentials) callCounts() (int, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.initialCalls, len(c.challenges)
}

type javaAuthFixture struct {
	cmd              *exec.Cmd
	stdin            *bufio.Writer
	stdout           <-chan string
	stderrPath       string
	ingressEndpoints string
	clientAeronDir   string
}

func startJavaAuthFixture(t *testing.T, members int) *javaAuthFixture {
	t.Helper()
	jar := os.Getenv("AERON_JAR")
	if jar == "" {
		t.Skip("AERON_JAR is required for the optional Java interoperability fixture")
	}
	if _, err := os.Stat(jar); err != nil {
		t.Fatalf("AERON_JAR: %v", err)
	}

	tempDir := t.TempDir()
	classesDir := filepath.Join(tempDir, "classes")
	if err := os.Mkdir(classesDir, 0o755); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join("testdata", javaAuthDriverClass+".java")
	compile := exec.Command("javac", "-cp", jar, "-d", classesDir, source)
	if output, err := compile.CombinedOutput(); err != nil {
		t.Fatalf("compile Java authentication fixture: %v\n%s", err, output)
	}

	basePort := reserveJavaAuthPortBase(t, members)
	cmd := exec.Command(
		"java",
		"--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED",
		"--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
		"-cp", classesDir+string(os.PathListSeparator)+jar,
		javaAuthDriverClass,
		strconv.Itoa(basePort),
		strconv.Itoa(members),
		filepath.Join(tempDir, "cluster"),
	)
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stderrPath := filepath.Join(tempDir, "java-stderr.log")
	stderrFile, err := os.Create(stderrPath)
	if err != nil {
		t.Fatal(err)
	}
	fixture := &javaAuthFixture{cmd: cmd, stdin: bufio.NewWriter(stdinPipe), stderrPath: stderrPath}
	cmd.Stderr = stderrFile
	if err := cmd.Start(); err != nil {
		_ = stderrFile.Close()
		t.Fatalf("start Java authentication fixture: %v", err)
	}
	lines := make(chan string, 32)
	fixture.stdout = lines
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(stdoutPipe)
		for scanner.Scan() {
			lines <- scanner.Text()
		}
	}()
	t.Cleanup(func() {
		_ = fixture.command("STOP")
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
		_ = stderrFile.Close()
	})

	deadline := time.After(30 * time.Second)
	for {
		select {
		case line, ok := <-fixture.stdout:
			if !ok {
				t.Fatalf("Java fixture exited before readiness\n%s", fixture.stderrText())
			}
			if strings.HasPrefix(line, "READY ") {
				fields := strings.Fields(line)
				if len(fields) != 3 {
					t.Fatalf("invalid Java fixture readiness line %q", line)
				}
				fixture.ingressEndpoints = fields[1]
				fixture.clientAeronDir = fields[2]
				return fixture
			}
		case <-deadline:
			_ = cmd.Process.Kill()
			t.Fatalf("timed out waiting for Java fixture\n%s", fixture.stderrText())
		}
	}
}

func (f *javaAuthFixture) stderrText() string {
	contents, err := os.ReadFile(f.stderrPath)
	if err != nil {
		return err.Error()
	}
	return string(contents)
}

func reserveJavaAuthPortBase(t *testing.T, members int) int {
	t.Helper()
	if nextJavaAuthPortBase.Load() == 0 {
		nextJavaAuthPortBase.Store(int64(22000 + os.Getpid()%100*10))
	}
	for attempt := 0; attempt < 100; attempt++ {
		base := int(nextJavaAuthPortBase.Add(400))
		var listeners []*net.UDPConn
		available := true
		for member := 0; member < members && available; member++ {
			for offset := 1; offset <= 5; offset++ {
				address := &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: base + member*100 + offset}
				listener, err := net.ListenUDP("udp4", address)
				if err != nil {
					available = false
					break
				}
				listeners = append(listeners, listener)
			}
		}
		for _, listener := range listeners {
			_ = listener.Close()
		}
		if available {
			return base
		}
	}
	t.Fatal("unable to reserve ports for Java authentication fixture")
	return 0
}

func (f *javaAuthFixture) command(command string) error {
	if _, err := f.stdin.WriteString(command + "\n"); err != nil {
		return err
	}
	return f.stdin.Flush()
}

func (f *javaAuthFixture) commandAndAwait(t *testing.T, command, responsePrefix string) string {
	t.Helper()
	if err := f.command(command); err != nil {
		t.Fatalf("send Java fixture command %q: %v", command, err)
	}
	deadline := time.After(25 * time.Second)
	for {
		select {
		case line, ok := <-f.stdout:
			if !ok {
				t.Fatalf("Java fixture exited while waiting for %q\n%s", responsePrefix, f.stderrText())
			}
			if strings.HasPrefix(line, responsePrefix) {
				return line
			}
		case <-deadline:
			t.Fatalf("timed out waiting for Java fixture response %q\n%s", responsePrefix, f.stderrText())
		}
	}
}

func connectJavaAuthClient(
	t *testing.T,
	fixture *javaAuthFixture,
	supplier CredentialsSupplier,
) (*AeronCluster, *javaAuthListener) {
	t.Helper()
	listener := &javaAuthListener{}
	options := NewOptions()
	options.IngressChannel = "aeron:udp"
	options.IngressEndpoints = fixture.ingressEndpoints
	options.CredentialsSupplier = supplier
	context := aeron.NewContext().AeronDir(fixture.clientAeronDir).MediaDriverTimeout(10 * time.Second)
	client, err := NewAeronCluster(context, options, listener)
	if err != nil {
		t.Fatalf("create Go cluster client: %v", err)
	}
	t.Cleanup(func() {
		if !client.IsClosed() {
			client.Close()
		}
	})
	return client, listener
}

func pollJavaAuthUntil(t *testing.T, client *AeronCluster, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !condition() {
		client.Poll()
		if time.Now().After(deadline) {
			t.Fatal("timed out polling Java cluster")
		}
		time.Sleep(time.Millisecond)
	}
}

func awaitJavaAuthConnected(t *testing.T, client *AeronCluster, listener *javaAuthListener) {
	t.Helper()
	pollJavaAuthUntil(t, client, func() bool {
		connected, _, _, errors := listener.snapshot()
		if len(errors) != 0 {
			t.Fatalf("unexpected authentication error: %v", errors)
		}
		return connected > 0 && client.IsConnected()
	})
}

func offerAndAwaitPrincipal(
	t *testing.T,
	client *AeronCluster,
	listener *javaAuthListener,
	expected []byte,
	messageIndex int,
) {
	t.Helper()
	payload := []byte("principal-request")
	buffer := aeronatomic.MakeBuffer(payload)
	deadline := time.Now().Add(20 * time.Second)
	offered := false
	for {
		client.Poll()
		if !offered && client.IsConnected() {
			result := client.Offer(buffer, 0, int32(len(payload)))
			if result > 0 {
				offered = true
			} else if result != aeron.BackPressured && result != aeron.AdminAction && result != aeron.NotConnected {
				t.Fatalf("offer principal request: %d", result)
			}
		}
		_, _, messages, errors := listener.snapshot()
		if len(errors) != 0 {
			t.Fatalf("unexpected cluster error: %v", errors)
		}
		if len(messages) > messageIndex {
			if !bytes.Equal(messages[messageIndex], expected) {
				t.Fatalf("principal = %q, want %q", messages[messageIndex], expected)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for principal response; offered=%v messages=%q", offered, messages)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestJavaClusterAuthenticatesDirectCredentialsAndDeliversPrincipal(t *testing.T) {
	fixture := startJavaAuthFixture(t, 1)
	client, listener := connectJavaAuthClient(t, fixture, &javaAuthCredentials{
		initial:  []byte("direct-ok"),
		response: func([]byte) []byte { return nil },
	})
	awaitJavaAuthConnected(t, client, listener)
	offerAndAwaitPrincipal(t, client, listener, []byte("principal-direct"), 0)
}

func TestJavaClusterAuthenticatesChallengeResponseAndDeliversPrincipal(t *testing.T) {
	fixture := startJavaAuthFixture(t, 1)
	credentials := &javaAuthCredentials{
		initial:  []byte("challenge"),
		response: func(challenge []byte) []byte { return append([]byte("response:"), challenge...) },
	}
	client, listener := connectJavaAuthClient(t, fixture, credentials)
	awaitJavaAuthConnected(t, client, listener)
	offerAndAwaitPrincipal(t, client, listener, []byte("principal-challenge"), 0)
	challenges := credentials.recordedChallenges()
	expectedChallenge := []byte(fmt.Sprintf("challenge-session-%d", client.ClusterSessionId()))
	if len(challenges) != 1 || !bytes.Equal(challenges[0], expectedChallenge) {
		t.Fatalf("challenge = %q, want %q", challenges, expectedChallenge)
	}
}

func TestJavaClusterRejectsInvalidCredentials(t *testing.T) {
	fixture := startJavaAuthFixture(t, 1)
	client, listener := connectJavaAuthClient(t, fixture, &javaAuthCredentials{
		initial:  []byte("invalid"),
		response: func([]byte) []byte { return nil },
	})
	pollJavaAuthUntil(t, client, func() bool {
		connected, _, _, errors := listener.snapshot()
		return connected == 0 && len(errors) == 1
	})
	if client.IsConnected() {
		t.Fatal("invalid direct credentials connected")
	}
	_, _, _, errors := listener.snapshot()
	if !strings.Contains(errors[0], "authentication rejected") {
		t.Fatalf("rejection was not explicit: %q", errors)
	}
	fixture.commandAndAwait(t, "ASSERT_OPEN_COUNT 0", "OPEN_COUNT 0")
	healthy, healthyListener := connectJavaAuthClient(t, fixture, &javaAuthCredentials{
		initial:  []byte("direct-ok"),
		response: func([]byte) []byte { return nil },
	})
	awaitJavaAuthConnected(t, healthy, healthyListener)
	offerAndAwaitPrincipal(t, healthy, healthyListener, []byte("principal-direct"), 0)
}

func TestJavaClusterRejectsChallengeResponse(t *testing.T) {
	fixture := startJavaAuthFixture(t, 1)
	credentials := &javaAuthCredentials{
		initial:  []byte("challenge"),
		response: func([]byte) []byte { return []byte("invalid-response") },
	}
	client, listener := connectJavaAuthClient(t, fixture, credentials)
	pollJavaAuthUntil(t, client, func() bool {
		connected, _, _, errors := listener.snapshot()
		return connected == 0 && len(errors) == 1
	})
	if client.IsConnected() || len(credentials.recordedChallenges()) != 1 {
		t.Fatalf("invalid challenge response state connected=%v challenges=%d", client.IsConnected(), len(credentials.recordedChallenges()))
	}
	_, _, _, errors := listener.snapshot()
	if !strings.Contains(errors[0], "authentication rejected") {
		t.Fatalf("rejection was not explicit: %q", errors)
	}
	fixture.commandAndAwait(t, "ASSERT_OPEN_COUNT 0", "OPEN_COUNT 0")
	healthy, healthyListener := connectJavaAuthClient(t, fixture, &javaAuthCredentials{
		initial:  []byte("direct-ok"),
		response: func([]byte) []byte { return nil },
	})
	awaitJavaAuthConnected(t, healthy, healthyListener)
	offerAndAwaitPrincipal(t, healthy, healthyListener, []byte("principal-direct"), 0)
}

func TestJavaClusterReconnectStartsFreshChallenge(t *testing.T) {
	fixture := startJavaAuthFixture(t, 1)
	newCredentials := func() *javaAuthCredentials {
		return &javaAuthCredentials{
			initial:  []byte("challenge"),
			response: func(challenge []byte) []byte { return append([]byte("response:"), challenge...) },
		}
	}
	firstCredentials := newCredentials()
	first, firstListener := connectJavaAuthClient(t, fixture, firstCredentials)
	awaitJavaAuthConnected(t, first, firstListener)
	offerAndAwaitPrincipal(t, first, firstListener, []byte("principal-challenge"), 0)
	firstSessionID := first.ClusterSessionId()
	first.Close()
	fixture.commandAndAwait(t, "AWAIT_NO_OPEN", "NO_OPEN")

	secondCredentials := newCredentials()
	second, secondListener := connectJavaAuthClient(t, fixture, secondCredentials)
	awaitJavaAuthConnected(t, second, secondListener)
	offerAndAwaitPrincipal(t, second, secondListener, []byte("principal-challenge"), 0)
	secondSessionID := second.ClusterSessionId()
	firstChallenges := firstCredentials.recordedChallenges()
	secondChallenges := secondCredentials.recordedChallenges()
	if firstSessionID == secondSessionID || len(firstChallenges) != 1 || len(secondChallenges) != 1 ||
		bytes.Equal(firstChallenges[0], secondChallenges[0]) {
		t.Fatalf("reconnect was not fresh: sessions=%d,%d challenges=%q,%q",
			firstSessionID, secondSessionID, firstChallenges, secondChallenges)
	}
	if !bytes.Equal(firstChallenges[0], []byte(fmt.Sprintf("challenge-session-%d", firstSessionID))) ||
		!bytes.Equal(secondChallenges[0], []byte(fmt.Sprintf("challenge-session-%d", secondSessionID))) {
		t.Fatalf("challenges did not bind session IDs: sessions=%d,%d challenges=%q,%q",
			firstSessionID, secondSessionID, firstChallenges, secondChallenges)
	}
}

func TestJavaClusterFailoverPreservesAuthenticatedPrincipal(t *testing.T) {
	fixture := startJavaAuthFixture(t, 3)
	credentials := &javaAuthCredentials{
		initial:  []byte("failover-ok"),
		response: func([]byte) []byte { return nil },
	}
	client, listener := connectJavaAuthClient(t, fixture, credentials)
	awaitJavaAuthConnected(t, client, listener)
	offerAndAwaitPrincipal(t, client, listener, []byte("principal-failover"), 0)
	originalSessionID := client.ClusterSessionId()
	originalTermID := client.LeadershipTermId()
	originalLeaderID := client.LeaderMemberId()
	initialCalls, challengeCalls := credentials.callCounts()
	fixture.commandAndAwait(t, "STOP_LEADER", "LEADER_STOPPED")
	pollJavaAuthUntil(t, client, func() bool {
		_, newLeaders, _, errors := listener.snapshot()
		if len(errors) != 0 {
			t.Fatalf("failover cluster error: %v", errors)
		}
		return newLeaders > 0 && client.IsConnected()
	})
	offerAndAwaitPrincipal(t, client, listener, []byte("principal-failover"), 1)
	afterInitialCalls, afterChallengeCalls := credentials.callCounts()
	if client.ClusterSessionId() != originalSessionID {
		t.Fatalf("cluster session changed across failover: got %d want %d", client.ClusterSessionId(), originalSessionID)
	}
	if client.LeadershipTermId() <= originalTermID || client.LeaderMemberId() == originalLeaderID {
		t.Fatalf("leader did not change: term %d->%d leader %d->%d",
			originalTermID, client.LeadershipTermId(), originalLeaderID, client.LeaderMemberId())
	}
	if afterInitialCalls != initialCalls || afterChallengeCalls != challengeCalls {
		t.Fatalf("authentication supplier called during failover: initial %d->%d challenge %d->%d",
			initialCalls, afterInitialCalls, challengeCalls, afterChallengeCalls)
	}
}
