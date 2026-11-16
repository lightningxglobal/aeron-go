//go:build aeron

package cluster

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/counters"
)

func pd131Driver(t *testing.T) string {
	t.Helper()
	java, jar := task3QualifiedJavaRuntime(t)
	root := t.TempDir()
	dir := filepath.Join(root, "aeron")
	logPath := filepath.Join(root, "driver.log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := log.Close(); err != nil {
			t.Error(err)
		}
	})
	cmd := exec.Command(java, "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED", "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED", "-Daeron.dir="+dir, "-Daeron.dir.delete.on.shutdown=true", "-Daeron.threading.mode=SHARED", "-Daeron.term.buffer.length=64k", "-Daeron.ipc.term.buffer.length=64k", "-cp", jar, "io.aeron.driver.MediaDriver")
	cmd.Stdout, cmd.Stderr = log, log
	var done chan error
	t.Cleanup(func() {
		if cmd.Process == nil {
			return
		}
		defer func() {
			if t.Failed() {
				data, err := os.ReadFile(logPath)
				if err != nil {
					t.Error(err)
				} else {
					t.Logf("driver output: %s", data)
				}
			}
		}()
		select {
		case err := <-done:
			t.Errorf("owned driver exited before cleanup: %v", err)
			return
		default:
		}
		if err := cmd.Process.Signal(os.Interrupt); err != nil {
			t.Errorf("interrupt owned driver: %v", err)
		}
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		select {
		case err := <-done:
			if err != nil {
				var exit *exec.ExitError
				expected := false
				if errors.As(err, &exit) {
					status, ok := exit.Sys().(syscall.WaitStatus)
					expected = exit.ExitCode() == 130 || (ok && status.Signaled() && status.Signal() == syscall.SIGINT)
				}
				if !expected {
					t.Errorf("owned driver exit after interrupt: %v", err)
				}
			}
		case <-timer.C:
			t.Error("owned driver did not exit after interrupt")
			if err := cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
				t.Error(err)
			}
			<-done
		}
	})
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Logf("owned driver pid=%d dir=%s", cmd.Process.Pid, dir)
	done = make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		data, err := os.ReadFile(filepath.Join(dir, counters.CncFile))
		if err == nil && len(data) >= 4 && int32(binary.LittleEndian.Uint32(data[:4])) == counters.CurrentCncVersion {
			return dir
		}
		select {
		case <-tick.C:
		case <-timer.C:
			t.Fatal("owned driver did not publish valid CnC")
		}
	}
}

var pd131MappedRange = regexp.MustCompile(`\b([0-9a-f]{8,16})-([0-9a-f]{8,16})\b`)

func pd131CncBytes(t *testing.T, dir string) uint64 {
	t.Helper()
	var data []byte
	var err error
	if runtime.GOOS == "linux" {
		data, err = os.ReadFile("/proc/self/maps")
	} else {
		data, err = exec.Command("vmmap", "-w", strconv.Itoa(os.Getpid())).Output()
	}
	if err != nil {
		t.Fatal(err)
	}
	var total uint64
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.Contains(line, filepath.Join(dir, counters.CncFile)) {
			continue
		}
		bounds := pd131MappedRange.FindStringSubmatch(line)
		if bounds == nil {
			t.Fatalf("CnC mapping lacks address range: %q", line)
		}
		start, err := strconv.ParseUint(bounds[1], 16, 64)
		if err != nil {
			t.Fatal(err)
		}
		end, err := strconv.ParseUint(bounds[2], 16, 64)
		if err != nil {
			t.Fatal(err)
		}
		total += end - start
	}
	return total
}

func pd131SettleGoroutines(t *testing.T, atMost int) {
	t.Helper()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for runtime.NumGoroutine() > atMost {
		select {
		case <-tick.C:
		case <-timer.C:
			t.Fatalf("goroutines=%d, baseline=%d", runtime.NumGoroutine(), atMost)
		}
	}
}

func pd131Descriptors(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir("/dev/fd")
	if err != nil {
		t.Fatal(err)
	}
	return len(entries)
}

func TestPD131RealDriverServiceConstructionResources(t *testing.T) {
	dir := pd131Driver(t)
	// Prove that this observer sees an actual mapping, rather than reporting zero blindly.
	probe, err := aeron.Connect(aeron.NewContext().AeronDir(dir))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := probe.Close(); err != nil {
			t.Error(err)
		}
	})
	if bytes := pd131CncBytes(t, dir); bytes == 0 {
		t.Fatal("observer did not see probe CnC mapping")
	}
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}
	for _, stage := range []string{"publication", "subscription", "mark", "success"} {
		t.Run(stage, func(t *testing.T) {
			baseline := pd131CncBytes(t, dir)
			beforeGoroutines, beforeFDs := runtime.NumGoroutine(), pd131Descriptors(t)
			const iterations = 10
			for i := 0; i < iterations; i++ {
				opts := NewOptions()
				opts.ClusterDir = t.TempDir()
				steps := realServiceConstructionSteps
				var acquired *aeron.Aeron
				var reached bool
				var failureErr error
				var expectedMarkPath string
				t.Cleanup(func() {
					if acquired != nil {
						if err := acquired.Close(); err != nil {
							t.Error(err)
						}
					}
				})
				steps.connect = func(ctx *aeron.Context) (*aeron.Aeron, error) {
					var err error
					acquired, err = aeron.Connect(ctx)
					return acquired, err
				}
				switch stage {
				case "publication":
					opts.ControlChannel = "aeron:udp?endpoint=127.0.0.1"
					steps.addPublication = func(client *aeron.Aeron, channel string, stream int32) (*aeron.Publication, error) {
						reached = true
						pub, err := client.AddPublication(channel, stream)
						failureErr = err
						return pub, err
					}
				case "subscription":
					steps.addSubscription = func(client *aeron.Aeron, _ string, stream int32) (*aeron.Subscription, error) {
						reached = true
						sub, err := client.AddSubscription("aeron:udp?endpoint=127.0.0.1", stream)
						failureErr = err
						return sub, err
					}
				case "mark":
					opts.ClusterDir = filepath.Join(opts.ClusterDir, "absent")
					steps.newMarkFile = func(name string) (*ClusterMarkFile, error) {
						reached = true
						expectedMarkPath = name
						mark, err := NewClusterMarkFile(name)
						failureErr = err
						return mark, err
					}
				}
				agent, err := newClusteredServiceAgent(steps, aeron.NewContext().AeronDir(dir).ErrorHandler(func(error) {}), opts, nil)
				if agent != nil {
					// The successful-agent mark unmap gap is outside PD131: release it explicitly.
					t.Cleanup(func() {
						if err := agent.markFile.file.Close(); err != nil {
							t.Error(err)
						}
					})
					if err != nil {
						t.Fatal(err)
					}
					agent.onClose(terminationStopRequested)
					if err := agent.markFile.file.Close(); err != nil {
						t.Fatal(err)
					}
				}
				if stage == "success" {
					if agent == nil || err != nil {
						t.Fatalf("successful construction=(%v,%v)", agent, err)
					}
				} else if agent != nil || err == nil {
					t.Fatalf("failed construction=(%v,%v)", agent, err)
				}
				if stage != "success" {
					if !reached || failureErr == nil || err != failureErr {
						t.Fatalf("target failure boundary not preserved: reached=%v actual=%v constructor=%v", reached, failureErr, err)
					}
					if stage == "mark" {
						var pathErr *os.PathError
						if !errors.As(err, &pathErr) || pathErr.Op != "open" || pathErr.Path != expectedMarkPath || !errors.Is(err, os.ErrNotExist) {
							t.Fatalf("mark failure=%v, want missing target %s", err, expectedMarkPath)
						}
					}
				}
				if acquired == nil || !acquired.IsClosed() {
					t.Fatal("constructor owner left actual client open")
				}
			}
			pd131SettleGoroutines(t, beforeGoroutines)
			bytes, fds := pd131CncBytes(t, dir), pd131Descriptors(t)
			t.Logf("iterations=%d cncBytes=%d->%d goroutines=%d->%d descriptors=%d->%d", iterations, baseline, bytes, beforeGoroutines, runtime.NumGoroutine(), beforeFDs, fds)
			if bytes != baseline || fds != beforeFDs {
				t.Fatalf("resource footprint changed: CnC %d->%d FD %d->%d", baseline, bytes, beforeFDs, fds)
			}
		})
	}
}

type pd131BlockedIdle struct {
	entered chan struct{}
	resume  chan struct{}
	once    sync.Once
}

func (idler *pd131BlockedIdle) Idle(int) {
	idler.once.Do(func() { close(idler.entered) })
	<-idler.resume
}

func TestPD131RealDriverConstructionTimeoutReturnsRetryOwner(t *testing.T) {
	dir := pd131Driver(t)
	baseline := pd131CncBytes(t, dir)
	beforeGoroutines := runtime.NumGoroutine()
	idler := &pd131BlockedIdle{entered: make(chan struct{}), resume: make(chan struct{})}
	var release sync.Once
	var acquired *aeron.Aeron
	t.Cleanup(func() {
		release.Do(func() { close(idler.resume) })
		if acquired != nil {
			if err := acquired.Close(); err != nil {
				t.Error(err)
			}
		}
	})
	steps := realServiceConstructionSteps
	steps.connect = func(ctx *aeron.Context) (*aeron.Aeron, error) {
		var err error
		acquired, err = aeron.Connect(ctx)
		return acquired, err
	}
	operationErr := errors.New("publication rejected after conductor entered idle")
	steps.addPublication = func(*aeron.Aeron, string, int32) (*aeron.Publication, error) {
		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		select {
		case <-idler.entered:
			return nil, operationErr
		case <-timer.C:
			return nil, fmt.Errorf("conductor did not enter controlled idle")
		}
	}
	agent, err := newClusteredServiceAgent(steps, aeron.NewContext().AeronDir(dir).IdleStrategy(idler).ErrorHandler(func(error) {}), NewOptions(), nil)
	var owner *ServiceConstructionCleanupError
	if agent != nil || !errors.Is(err, operationErr) || !errors.As(err, &owner) || !strings.Contains(err.Error(), "failed to stop conductor after 5s") {
		t.Fatalf("constructor=(%v,%v), want original failure and retained timeout owner", agent, err)
	}
	retained := pd131CncBytes(t, dir)
	if retained <= baseline {
		t.Fatalf("pending conductor CnC was not retained: bytes=%d baseline=%d", retained, baseline)
	}
	release.Do(func() { close(idler.resume) })
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	pd131SettleGoroutines(t, beforeGoroutines)
	after := pd131CncBytes(t, dir)
	t.Logf("CnC bytes baseline=%d retained=%d released=%d", baseline, retained, after)
	if after != baseline {
		t.Fatalf("retry owner retained CnC: bytes=%d baseline=%d", after, baseline)
	}
}
