//go:build aeron

package cluster_test

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/lirm/aeron-go/aeron"
	ab "github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/logbuffer"
	. "github.com/lirm/aeron-go/cluster"
	cc "github.com/lirm/aeron-go/cluster/client"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

type haMember struct {
	Member                                        int
	AeronDir, ClusterDir, ControlChannel          string
	CMStream, ServiceStream                       int32
	ArchiveRequestChannel, ArchiveResponseChannel string
	ArchiveRequestStream, ArchiveResponseStream   int32
	SnapshotChannel, ReplayChannel                string
	SnapshotStream, ReplayStream                  int32
}
type haManifest struct {
	ClientDir, Ingress string
	Members            []haMember
}
type haHandle struct {
	Registration, Original int64
	AeronSession, Stream   int32
	Channel                string
	Pointer                string
	Closed                 bool
}
type haStatus struct {
	Phase, Instance       string
	Client                int64
	Time                  int64
	Principal             string
	Progress              ServiceProgress
	Session               int64
	OpenCount, CloseCount int
	Barrier               string
	PreviewHits           int
	Offer                 int64
	Handle                *haHandle
	Retired               []haHandle
	LeaderLogEnds         int
}

func haRead(path string, value any) bool {
	data, err := os.ReadFile(path)
	return err == nil && json.Unmarshal(data, value) == nil
}

type haOwner struct {
	Phase                      string
	Sequence, Term, Role, Time int64
	Member                     int
	CMRunning, AeronRunning    bool
	Error                      string
}
type haProcess struct {
	cmd     *exec.Cmd
	done    chan struct{}
	waitErr error
	reaped  bool
	java    bool
	log     string
}
type haFixture struct {
	t                        *testing.T
	root                     string
	sequence                 int
	manifest                 haManifest
	processes                []*haProcess
	client                   *cc.AeronCluster
	listener                 *haListener
	session                  int64
	initial                  [3]haStatus
	readers                  [3]*counters.Reader
	deadline                 time.Time
	nextCounters             time.Time
	stopped                  bool
	counterSignature         [3]string
	peakGroups, peakCounters [3]int
}

func (f *haFixture) launch(name string, cmd *exec.Cmd) {
	f.t.Helper()
	path := filepath.Join(f.root, name+".log")
	log, err := os.Create(path)
	if err != nil {
		f.t.Fatal(err)
	}
	cmd.Stdout, cmd.Stderr = log, log
	if err = cmd.Start(); err != nil {
		f.t.Fatal(err)
	}
	p := &haProcess{cmd: cmd, done: make(chan struct{}), log: path, java: name == "java"}
	f.processes = append(f.processes, p)
	go func() { p.waitErr = errors.Join(cmd.Wait(), log.Close()); close(p.done) }()
}
func (f *haFixture) await(phase string, duration time.Duration, condition func() bool) {
	f.t.Helper()
	deadline := time.Now().Add(duration)
	if deadline.After(f.deadline) {
		deadline = f.deadline
	}
	for {
		if f.client != nil {
			f.client.Poll()
			f.client.TrySendKeepAlive()
			if len(f.listener.errors) != 0 {
				f.t.Fatalf("%s: client errors %v", phase, f.listener.errors)
			}
		}
		f.observeCounters()
		for _, p := range f.processes {
			select {
			case <-p.done:
				f.t.Fatalf("%s: subprocess %s exited: %v (evidence %s)", phase, p.log, p.waitErr, f.root)
			default:
			}
		}
		for i := 0; i < 3; i++ {
			var o haOwner
			if haRead(filepath.Join(f.root, fmt.Sprintf("owner-%d.json", i)), &o) && (o.Error != "" || o.Phase == "FAILED" || ((o.Phase == "CM_STARTED" || o.Phase == "PAUSED" || o.Phase == "RESUMED") && (!o.CMRunning || !o.AeronRunning || time.Now().UnixMilli()-o.Time > 10000))) {
				f.t.Fatalf("%s: owner failure %+v (evidence %s)", phase, o, f.root)
			}
		}
		if condition() {
			f.t.Logf("%s complete", phase)
			return
		}
		if time.Now().After(deadline) {
			f.diagnostics(phase)
			f.t.Fatalf("%s deadline (evidence %s)", phase, f.root)
		}
		time.Sleep(time.Millisecond)
	}
}
func (f *haFixture) command(action string, member int, term int64) int {
	f.sequence++
	data := []byte(fmt.Sprintf("%d %s %d %d", f.sequence, action, member, term))
	path := filepath.Join(f.root, "command")
	if err := os.WriteFile(path+".tmp", data, 0600); err != nil {
		f.t.Fatal(err)
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		f.t.Fatal(err)
	}
	return f.sequence
}
func (f *haFixture) statuses() (out [3]haStatus, ok bool) {
	for i := range out {
		if !haRead(filepath.Join(f.root, fmt.Sprintf("service-%d.json", i)), &out[i]) {
			return out, false
		}
	}
	return out, true
}
func haPortBase(t *testing.T) int {
	t.Helper()
	for base := 22000 + os.Getpid()%1000; base < 60000; base += 401 {
		var sockets []*net.UDPConn
		good := true
		for member := 0; member < 3 && good; member++ {
			for offset := 1; offset <= 5; offset++ {
				c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: base + member*100 + offset})
				if err != nil {
					good = false
					break
				}
				sockets = append(sockets, c)
			}
		}
		for _, s := range sockets {
			_ = s.Close()
		}
		if good {
			return base
		}
	}
	t.Fatal("no cluster UDP port block")
	return 0
}
func newHAFixture(t *testing.T) *haFixture {
	t.Helper()
	java, jar := haQualifiedJavaRuntime(t)
	root, err := os.MkdirTemp("", "aeron-go-ha-")
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("retained evidence: %s", root)
	f := &haFixture{t: t, root: root, session: -1, deadline: time.Now().Add(5 * time.Minute)}
	if deadline, ok := t.Deadline(); ok && deadline.Add(-6*time.Second).Before(f.deadline) {
		f.deadline = deadline.Add(-6 * time.Second)
	}
	t.Cleanup(func() { f.stopAndReap(5 * time.Second) })
	compile := exec.Command(filepath.Join(filepath.Dir(java), "javac"), "-proc:none", "-cp", jar, "-d", root, "testdata/GoServiceConsensusDriver.java")
	if data, err := compile.CombinedOutput(); err != nil {
		t.Fatalf("compile: %v\n%s", err, data)
	}
	f.launch("java", exec.Command(java, "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED", "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED", "-Daeron.term.buffer.length=64k", "-Daeron.ipc.term.buffer.length=64k", "-cp", root+string(os.PathListSeparator)+jar, "GoServiceConsensusDriver", root, strconv.Itoa(haPortBase(t))))
	f.await("PRE_CM_CONFIG_READY", 20*time.Second, func() bool {
		return haRead(filepath.Join(root, "manifest.json"), &f.manifest) && len(f.manifest.Members) == 3
	})
	for i, cfg := range f.manifest.Members {
		metadata, mapping, err := counters.MapFile(filepath.Join(cfg.AeronDir, counters.CncFile))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = mapping.Close() })
		f.readers[i] = counters.NewReader(metadata.ValuesBuf.Get(), metadata.MetaDataBuf.Get())
		cmd := exec.Command(os.Args[0], "-test.run=^TestGoServiceHAHelper$", "-test.v")
		cmd.Env = append(os.Environ(), "AERON_HA_ROOT="+root, fmt.Sprintf("AERON_HA_MEMBER=%d", i))
		f.launch(fmt.Sprintf("go-%d", i), cmd)
	}
	f.await("HELPER_CONSTRUCTED", 20*time.Second, func() bool {
		states, ok := f.statuses()
		if !ok {
			return false
		}
		for _, s := range states {
			if s.Phase != "HELPER_CONSTRUCTED" {
				return false
			}
		}
		return true
	})
	f.command("START_CM", 0, 0)
	f.await("CM_STARTED / SERVICES_JOINED", 20*time.Second, func() bool {
		states, ok := f.statuses()
		if !ok {
			return false
		}
		leaders := 0
		for i, s := range states {
			var o haOwner
			if !haRead(filepath.Join(root, fmt.Sprintf("owner-%d.json", i)), &o) || !o.CMRunning || !o.AeronRunning {
				return false
			}
			if s.Phase != "DUTY" || !s.Progress.CaughtUp {
				return false
			}
			if s.Progress.Role == Leader {
				leaders++
			}
		}
		if leaders != 1 {
			return false
		}
		term := states[0].Progress.LeadershipTermID
		for _, s := range states {
			if s.Progress.LeadershipTermID != term {
				return false
			}
		}
		for _, r := range f.readers {
			if len(responsePublicationCounters(r, []int32{11942, 11942})) != 0 {
				t.Fatal("nonzero pre-session response baseline")
			}
		}
		f.initial = states
		return true
	})
	return f
}

type haListener struct {
	message    string
	newLeaders int
	errors     []string
}

func (*haListener) OnConnect(*cc.AeronCluster)            {}
func (*haListener) OnDisconnect(*cc.AeronCluster, string) {}
func (l *haListener) OnError(_ *cc.AeronCluster, details string) {
	l.errors = append(l.errors, details)
}
func (l *haListener) OnNewLeader(*cc.AeronCluster, int64, int32) { l.newLeaders++ }
func (l *haListener) OnMessage(_ *cc.AeronCluster, _ int64, b *ab.Buffer, o, n int32, _ *logbuffer.Header) {
	l.message = string(b.GetBytesArray(o, n))
}

func TestClusteredServiceAgentGoServiceThreeMemberHASmoke(t *testing.T) {
	f := newHAFixture(t)
	f.connect()
	f.barrier("startup")
	f.checkPreview("before")
	f.cycle()
	f.checkPreview("after")
	f.closeSession()
	f.stopAndReap(5 * time.Second)
}
func (f *haFixture) checkPreview(phase string) {
	before, ok := f.statuses()
	if !ok {
		f.t.Fatal("missing service status")
	}
	f.barrier("preview-" + phase)
	after, ok := f.statuses()
	if !ok {
		f.t.Fatal("missing service status after preview")
	}
	for i, state := range after {
		f.t.Logf("%s election member %d preview hits %d", phase, i, state.PreviewHits)
		if state.PreviewHits <= before[i].PreviewHits {
			f.t.Fatalf("member %d did not preview the committed message", i)
		}
	}
}

func (f *haFixture) connect() {
	opts := cc.NewOptions()
	opts.IngressChannel = "aeron:udp"
	opts.IngressEndpoints = f.manifest.Ingress
	opts.EgressChannel = fmt.Sprintf("aeron:udp?endpoint=127.0.0.1:%d", haReserveUDPPort(f.t))
	opts.EgressStreamId = 11942
	f.listener = &haListener{}
	var err error
	f.client, err = cc.NewAeronCluster(aeron.NewContext().AeronDir(f.manifest.ClientDir), opts, f.listener)
	if err != nil {
		f.t.Fatal(err)
	}
	f.await("client connected", 20*time.Second, func() bool { return f.client.IsConnected() })
	f.session = f.client.ClusterSessionId()
}
func (f *haFixture) barrier(tag string) {
	payload := ab.MakeBuffer([]byte(tag))
	sent := false
	f.await("barrier "+tag, 20*time.Second, func() bool {
		if !sent {
			sent = f.client.Offer(payload, 0, int32(len(tag))) > 0
		}
		if f.listener.message != tag {
			return false
		}
		states, ok := f.statuses()
		if !ok {
			return false
		}
		leaders := 0
		for i, s := range states {
			if s.Instance != f.initial[i].Instance || s.Client != f.initial[i].Client {
				f.t.Fatal("service instance/client changed")
			}
			var owner haOwner
			if !haRead(filepath.Join(f.root, fmt.Sprintf("owner-%d.json", i)), &owner) || owner.Role != int64(s.Progress.Role) || owner.Term != s.Progress.LeadershipTermID || owner.Phase == "PAUSED" {
				return false
			}
			if s.Session != f.session || s.OpenCount != 1 || s.Principal != "" || time.Now().UnixMilli()-s.Time > 1000 || s.Barrier != tag || !s.Progress.CaughtUp || s.Progress.LeadershipTermID != f.client.LeadershipTermId() {
				return false
			}
			if s.Progress.Role == Leader {
				leaders++
				if s.Handle == nil || s.Handle.Closed || s.Offer <= 0 {
					return false
				}
			} else {
				if s.Handle != nil || s.Offer != ClientSessionMockedOffer {
					return false
				}
			}
			for _, h := range s.Retired {
				if !h.Closed {
					return false
				}
			}
		}
		return leaders == 1
	})
	f.await("response counters "+tag, 5*time.Second, func() bool {
		states, ok := f.statuses()
		if !ok {
			return false
		}
		for i, s := range states {
			observed := responsePublicationCounters(f.readers[i], []int32{11942, 11942})
			if s.Progress.Role != Leader {
				if len(observed) != 0 {
					return false
				}
				continue
			}
			if len(observed) != 6 || s.Handle == nil {
				return false
			}
			types := map[int32]bool{}
			for _, c := range observed {
				if c.group.original != s.Handle.Original || c.group.session != s.Handle.AeronSession {
					return false
				}
				types[c.TypeId] = true
			}
			if len(types) != 6 {
				return false
			}
		}
		return true
	})
	states, _ := f.statuses()
	data, _ := json.Marshal(states)
	if err := os.WriteFile(filepath.Join(f.root, "settled-"+tag+".json"), data, 0600); err != nil {
		f.t.Fatal(err)
	}
	f.t.Logf("settled %s session=%d status=%s", tag, f.session, data)
	for i, r := range f.readers {
		f.t.Logf("settled %s member=%d counters=%+v", tag, i, responsePublicationCounters(r, []int32{11942, 11942}))
	}
}
func (f *haFixture) cycle() {
	old := int(f.client.LeaderMemberId())
	term := f.client.LeadershipTermId()
	events := f.listener.newLeaders
	sequence := f.command("PAUSE", old, term)
	f.await("PAUSED", 5*time.Second, func() bool {
		var o haOwner
		return haRead(filepath.Join(f.root, fmt.Sprintf("owner-%d.json", old)), &o) && o.Sequence == int64(sequence) && o.Phase == "PAUSED"
	})
	f.await("real election", 20*time.Second, func() bool {
		return f.client.LeaderMemberId() != int32(old) && f.client.LeadershipTermId() > term && f.listener.newLeaders > events
	})
	// Prove the surviving quorum can serve the original session before recovery.
	tag := fmt.Sprintf("elected-%d", f.client.LeadershipTermId())
	payload := ab.MakeBuffer([]byte(tag))
	sent := false
	f.await("new leader echo before resume", 20*time.Second, func() bool {
		if !sent {
			sent = f.client.Offer(payload, 0, int32(len(tag))) > 0
		}
		return f.listener.message == tag && f.client.ClusterSessionId() == f.session
	})
	sequence = f.command("RESUME", old, term)
	f.await("RESUMED", 5*time.Second, func() bool {
		var o haOwner
		return haRead(filepath.Join(f.root, fmt.Sprintf("owner-%d.json", old)), &o) && o.Sequence == int64(sequence) && o.Phase == "RESUMED"
	})
	if f.client.ClusterSessionId() != f.session {
		f.t.Fatal("cluster session changed")
	}
	f.barrier(fmt.Sprintf("term-%d", f.client.LeadershipTermId()))
}
func (f *haFixture) closeSession() {
	sent := false
	f.await("sequenced session close", 20*time.Second, func() bool {
		if !sent {
			sent = f.client.TryCloseSession()
		}
		states, ok := f.statuses()
		if !ok {
			return false
		}
		for _, s := range states {
			if s.Session != -1 || s.CloseCount != 1 || s.Handle != nil {
				return false
			}
			for _, h := range s.Retired {
				if !h.Closed {
					return false
				}
			}
		}
		return true
	})
	f.await("final response baseline with drivers alive", 5*time.Second, func() bool {
		for _, r := range f.readers {
			if len(responsePublicationCounters(r, []int32{11942, 11942})) != 0 {
				return false
			}
		}
		return true
	})
}

func haQualifiedJavaRuntime(t *testing.T) (string, string) {
	t.Helper()
	home, jar := os.Getenv("JAVA_HOME"), os.Getenv("AERON_JAR")
	if home == "" || jar == "" {
		t.Fatal("JAVA_HOME and AERON_JAR required")
	}
	data, err := os.ReadFile(jar)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprintf("%x", sha256.Sum256(data)) != "1d1b9714edbbb72fa59b4c129a664d05c0024198ba634d5795381259ce66720b" {
		t.Fatal("unqualified Aeron JAR")
	}
	java := filepath.Join(home, "bin", "java")
	version, err := exec.Command(java, "-version").CombinedOutput()
	if err != nil || !strings.Contains(string(version), `version "21`) {
		t.Fatalf("Java 21 required: %v %s", err, version)
	}
	return java, jar
}
func haReserveUDPPort(t *testing.T) int {
	t.Helper()
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	return c.LocalAddr().(*net.UDPAddr).Port
}

type haCounterGroup struct {
	original int64
	session  int32
}
type haCounter struct {
	group        haCounterGroup
	TypeId       int32
	ID           int32
	Owner, Value int64
	Channel      string
}

// Scan the entire unique response stream, including CM-only redirect groups.
// Channel and owner are reported; owner never filters shared original groups.
func responsePublicationCounters(reader *counters.Reader, streams []int32) []haCounter {
	var out []haCounter
	reader.Scan(func(c counters.Counter) {
		switch c.TypeId {
		case 1, 12, 2, 9, 13, 19:
		default:
			return
		}
		stream, e := reader.GetKeyPartInt32(c.Id, 12)
		if e != nil || stream != streams[0] {
			return
		}
		original, e := reader.GetKeyPartInt64(c.Id, 0)
		if e != nil {
			return
		}
		session, e := reader.GetKeyPartInt32(c.Id, 8)
		if e != nil || !reader.IsCounterAllocated(c.Id) || reader.GetCounterRegistrationId(c.Id) != original {
			return
		}
		channel, _ := reader.GetKeyPartString(c.Id, 16)
		out = append(out, haCounter{group: haCounterGroup{original, session}, TypeId: c.TypeId, ID: c.Id, Owner: reader.GetCounterOwnerId(c.Id), Value: reader.GetCounterValue(c.Id), Channel: channel})
	})
	return out
}

func TestClusteredServiceAgentGoServiceThreeMemberHAPublicationOwnership(t *testing.T) {
	f := newHAFixture(t)
	f.connect()
	f.barrier("startup")
	states, _ := f.statuses()
	var led, demoted [3]bool
	var cycles [3]int
	for i, s := range states {
		led[i] = s.Progress.Role == Leader
	}
	qualified := false
	const maxLeaderChanges = 12
	for change := 1; change <= maxLeaderChanges; change++ {
		f.cycle()
		states, _ = f.statuses()
		for i, s := range states {
			if s.Progress.Role == Leader {
				if led[i] && demoted[i] {
					cycles[i]++
				}
				led[i], demoted[i] = true, false
			} else if led[i] {
				demoted[i] = true
			}
			qualified = qualified || cycles[i] >= 3
		}
		if f.listener.newLeaders > maxLeaderChanges {
			t.Fatalf("actual leader changes exceeded limit: %d", f.listener.newLeaders)
		}
		t.Logf("actual leader changes=%d same-instance L-F-L counts=%v", f.listener.newLeaders, cycles)
		if qualified {
			break
		}
	}
	if !qualified {
		t.Fatalf("no unchanged service completed three L-F-L cycles: %v", cycles)
	}
	f.closeSession()
	f.stopAndReap(5 * time.Second)
}

func (f *haFixture) diagnostics(phase string) {
	states, _ := f.statuses()
	data, _ := json.Marshal(states)
	f.t.Logf("%s service diagnostics=%s", phase, data)
	for i, r := range f.readers {
		if r != nil {
			f.t.Logf("%s member=%d counters=%+v", phase, i, responsePublicationCounters(r, []int32{11942, 11942}))
		}
		owner, _ := os.ReadFile(filepath.Join(f.root, fmt.Sprintf("owner-%d.json", i)))
		f.t.Logf("%s owner=%s", phase, owner)
	}
}

func (f *haFixture) observeCounters() {
	if time.Now().Before(f.nextCounters) {
		return
	}
	f.nextCounters = time.Now().Add(20 * time.Millisecond)
	for i, reader := range f.readers {
		if reader == nil {
			continue
		}
		observed := responsePublicationCounters(reader, []int32{11942, 11942})
		groups := make(map[haCounterGroup]bool)
		signature := ""
		for _, c := range observed {
			groups[c.group] = true
			signature += fmt.Sprintf("%d/%d/%d;", c.group.original, c.group.session, c.TypeId)
		}
		if len(groups) > f.peakGroups[i] {
			f.peakGroups[i] = len(groups)
		}
		if len(observed) > f.peakCounters[i] {
			f.peakCounters[i] = len(observed)
		}
		if signature != f.counterSignature[i] {
			f.counterSignature[i] = signature
			f.t.Logf("counter allocation change member=%d groups=%d counters=%+v peaks=%v/%v", i, len(groups), observed, f.peakGroups, f.peakCounters)
		}
	}
}

// stopAndReap is part of qualification, not best-effort cleanup. Its errors
// fail the parent even when every resource assertion has already succeeded.
func (f *haFixture) stopAndReap(grace time.Duration) {
	if f.stopped {
		return
	}
	f.stopped = true
	if f.client != nil {
		f.client.CloseLocal()
	}
	// Service stopping phase (design O1): quiesce every consensus module owner
	// before the helpers stop, so a module never runs after its service's Aeron
	// client closes. Only inside this phase may each module log that close once.
	f.command("SERVICES_STOPPING", 0, 0)
	quiesced := false
	for deadline := time.Now().Add(grace); !quiesced && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		quiesced = true
		for i := range f.manifest.Members {
			var owner haOwner
			if !haRead(filepath.Join(f.root, fmt.Sprintf("owner-%d.json", i)), &owner) || owner.Phase != "QUIESCED" {
				quiesced = false
			}
		}
	}
	if !quiesced {
		f.t.Errorf("consensus module owners did not quiesce before the service stop")
	}
	if err := os.WriteFile(filepath.Join(f.root, "stop-services"), nil, 0600); err != nil {
		f.t.Errorf("stop helpers: %v", err)
	}
	deadline := time.Now().Add(grace)
	for _, p := range f.processes {
		if !p.java {
			f.reap(p, deadline)
		}
	}
	// Keep all CM/Archive/driver owners alive until every helper has exited.
	f.command("STOP", 0, 0)
	for _, p := range f.processes {
		if p.java {
			f.reap(p, deadline)
			for i := range f.manifest.Members {
				var owner haOwner
				if !haRead(filepath.Join(f.root, fmt.Sprintf("owner-%d.json", i)), &owner) || owner.Phase != "OWNER_STOPPED" || owner.Error != "" {
					f.t.Errorf("member %d did not stop cleanly: %+v", i, owner)
				}
			}
		}
	}
}

func (f *haFixture) reap(p *haProcess, deadline time.Time) {
	if p.reaped {
		return
	}
	remaining := time.Until(deadline)
	if remaining < 0 {
		remaining = 0
	}
	select {
	case <-p.done:
	case <-time.After(remaining):
		f.t.Errorf("process stop deadline; forced termination: %s", p.log)
		if err := p.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			f.t.Errorf("kill %s: %v", p.log, err)
		}
		<-p.done
	}
	p.reaped = true
	data, err := os.ReadFile(p.log)
	if err != nil {
		f.t.Errorf("read exit log %s: %v", p.log, err)
	}
	failedLog := strings.Contains(string(data), "WARNING: DATA RACE")
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		failedLog = failedLog || strings.HasPrefix(line, "FAIL") || strings.HasPrefix(line, "--- FAIL") || strings.HasPrefix(line, "panic:") || strings.HasPrefix(line, "fatal error:")
	}
	if p.waitErr != nil || failedLog {
		f.t.Errorf("subprocess qualification failed: %s wait=%v failedLog=%v", p.log, p.waitErr, failedLog)
	}
	if p.waitErr != nil || failedLog || f.t.Failed() {
		f.t.Logf("%s:\n%s", p.log, data)
	}
	f.t.Logf("reaped %s exit=%v", p.log, p.waitErr)
}
