//go:build aeron

package client

import (
	"bytes"
	"encoding/binary"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/aeron/atomic"
	"github.com/lirm/aeron-go/aeron/counters"
	"github.com/lirm/aeron-go/aeron/util/memmap"
)

// constructionFootprint is what one process holds on behalf of Aeron clients.
type constructionFootprint struct {
	goroutines     int
	cncMappedBytes uint64
	descriptors    int
}

var mappedRegionRange = regexp.MustCompile(`\b([0-9a-f]{8,16})-([0-9a-f]{8,16})\b`)

// cncMappedBytes sums the address ranges of this process that are backed by a
// CnC file. Bytes, not regions: vmmap reports adjacent mappings of one file as one region.
func cncMappedBytes(t *testing.T) uint64 {
	t.Helper()
	var regions []byte
	var err error
	if runtime.GOOS == "linux" {
		regions, err = os.ReadFile("/proc/self/maps")
	} else {
		regions, err = exec.Command("vmmap", "-w", strconv.Itoa(os.Getpid())).Output()
	}
	if err != nil {
		t.Fatalf("list mapped regions: %v", err)
	}
	var total uint64
	for _, line := range strings.Split(string(regions), "\n") {
		if !strings.Contains(line, counters.CncFile) {
			continue
		}
		bounds := mappedRegionRange.FindStringSubmatch(line)
		if bounds == nil {
			t.Fatalf("CnC region without an address range: %q", line)
		}
		start, _ := strconv.ParseUint(bounds[1], 16, 64)
		end, _ := strconv.ParseUint(bounds[2], 16, 64)
		total += end - start
	}
	return total
}

func descriptorCount(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir("/dev/fd")
	if err != nil {
		t.Fatalf("list descriptors: %v", err)
	}
	return len(entries)
}

// measureConstructionFootprint lets goroutines that are already exiting finish:
// it samples until the goroutine count is at most atMost, or, with atMost < 0,
// until the count has stopped changing for 200 ms.
func measureConstructionFootprint(t *testing.T, atMost int) constructionFootprint {
	t.Helper()
	goroutines, stableSince := runtime.NumGoroutine(), time.Now()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if goroutines <= atMost || (atMost < 0 && time.Since(stableSince) >= 200*time.Millisecond) {
			break
		}
		time.Sleep(20 * time.Millisecond)
		if now := runtime.NumGoroutine(); now != goroutines {
			goroutines, stableSince = now, time.Now()
		}
	}
	return constructionFootprint{
		goroutines:     goroutines,
		cncMappedBytes: cncMappedBytes(t),
		descriptors:    descriptorCount(t),
	}
}

func startConstructionTestDriver(t *testing.T) (string, *exec.Cmd) {
	t.Helper()
	javaHome, jar := os.Getenv("JAVA_HOME"), os.Getenv("AERON_JAR")
	if javaHome == "" || jar == "" {
		t.Fatal("JAVA_HOME and AERON_JAR are required")
	}
	dir := filepath.Join(t.TempDir(), "aeron")
	var driverLog bytes.Buffer
	driver := exec.Command(filepath.Join(javaHome, "bin", "java"),
		"--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED",
		"--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
		"-Daeron.dir="+dir,
		"-Daeron.dir.delete.on.start=true",
		"-Daeron.dir.delete.on.shutdown=true",
		"-Daeron.threading.mode=SHARED",
		"-Daeron.term.buffer.length=64k",
		"-Daeron.ipc.term.buffer.length=64k",
		"-cp", jar,
		"io.aeron.driver.MediaDriver",
	)
	driver.Stdout, driver.Stderr = &driverLog, &driverLog
	if err := driver.Start(); err != nil {
		t.Fatalf("start MediaDriver: %v", err)
	}
	t.Cleanup(func() {
		_ = driver.Process.Signal(syscall.SIGCONT)
		_ = driver.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() { _ = driver.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = driver.Process.Kill()
			<-done
		}
	})
	cnc := filepath.Join(dir, counters.CncFile)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		data, err := os.ReadFile(cnc)
		if err == nil && len(data) >= 4 && int32(binary.LittleEndian.Uint32(data[:4])) == counters.CurrentCncVersion {
			return dir, driver
		}
		if time.Now().After(deadline) {
			t.Fatalf("MediaDriver CnC unavailable: %v\n%s", err, driverLog.String())
		}
	}
}

func constructionLeakIterations(t *testing.T) int {
	t.Helper()
	if raw := os.Getenv("CONSTRUCTION_LEAK_ITERATIONS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			t.Fatalf("CONSTRUCTION_LEAK_ITERATIONS=%q", raw)
		}
		return n
	}
	return 200
}

// Each scenario repeats one construction outcome against a real media driver in
// this process and requires the process footprint to end where it started.
// Descriptors are measured to show they are not involved: mapping a CnC file
// does not keep its descriptor open.
func TestRealDriverFailedConstructionReleasesResources(t *testing.T) {
	dir, driver := startConstructionTestDriver(t)
	iterations := constructionLeakIterations(t)
	options := func(egressChannel string) *Options {
		opts := NewOptions()
		opts.IngressChannel = "aeron:udp"
		opts.IngressEndpoints = "0=localhost:20000"
		opts.EgressChannel = egressChannel
		return opts
	}
	var lastFailure error
	failConstruction := func(t *testing.T, ctx *aeron.Context, egressChannel string) {
		t.Helper()
		client, err := NewAeronCluster(ctx, options(egressChannel), &connectTestListener{})
		if client != nil {
			defer client.CloseLocal() // unexpected success must not leak into later scenarios
		}
		if client != nil || err == nil {
			t.Fatalf("NewAeronCluster = (%v, %v), want (nil, error)", client, err)
		}
		lastFailure = err
	}

	scenarios := []struct {
		name string
		run  func(t *testing.T)
	}{
		{name: "driver rejects the egress subscription", run: func(t *testing.T) {
			failConstruction(t, aeron.NewContext().AeronDir(dir), "aeron:udp?endpoint=localhost")
		}},
		{name: "construction succeeds and the owner closes", run: func(t *testing.T) {
			client, err := NewAeronCluster(aeron.NewContext().AeronDir(dir),
				options("aeron:udp?endpoint=localhost:0"), &connectTestListener{})
			if err != nil {
				t.Fatalf("NewAeronCluster: %v", err)
			}
			// Covers a failed assertion or a panic below. CloseLocal detaches its
			// resources first, so after the explicit call this one closes nothing.
			defer client.CloseLocal()
			if client.aeronClient.IsClosed() || client.egressSub.IsClosed() {
				t.Fatal("successful construction returned closed resources")
			}
			client.Poll()
			client.CloseLocal()
		}},
		{name: "CnC to-clients buffer is refused by Connect", run: func(t *testing.T) {
			badDir := t.TempDir()
			mapped, err := memmap.NewFile(filepath.Join(badDir, counters.CncFile), 0, 64*1024)
			if err != nil {
				t.Fatalf("create CnC: %v", err)
			}
			counters.InitAndWrapMetaData(atomic.MakeBuffer(mapped.GetMemoryPtr(), mapped.GetMemorySize()),
				0, 1024+12*64, 1000+2*64, 1024, 1024, 0)
			if err = mapped.Close(); err != nil {
				t.Fatalf("close CnC setup map: %v", err)
			}
			failConstruction(t, aeron.NewContext().AeronDir(badDir), "aeron:udp?endpoint=localhost:0")
		}},
		{name: "CnC version is not understood by Connect", run: func(t *testing.T) {
			badDir := t.TempDir()
			mapped, err := memmap.NewFile(filepath.Join(badDir, counters.CncFile), 0, 64*1024)
			if err != nil {
				t.Fatalf("create CnC: %v", err)
			}
			if err = mapped.Close(); err != nil { // all zero: CnC version 0
				t.Fatalf("close CnC setup map: %v", err)
			}
			failConstruction(t, aeron.NewContext().AeronDir(badDir), "aeron:udp?endpoint=localhost:0")
		}},
		// Last: the driver stays stopped until cleanup, so every registration times out.
		// An unclosed client shows here as mapped bytes only: its conductor goroutine
		// exits by itself once it sees the driver keepalive time out.
		{name: "stopped driver never answers the egress subscription", run: func(t *testing.T) {
			if err := driver.Process.Signal(syscall.SIGSTOP); err != nil {
				t.Fatalf("stop MediaDriver: %v", err)
			}
			failConstruction(t, aeron.NewContext().AeronDir(dir).MediaDriverTimeout(100*time.Millisecond),
				"aeron:udp?endpoint=localhost:0")
		}},
	}
	for _, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			lastFailure = nil
			scenario.run(t) // warm up lazily created runtime state before the baseline
			before := measureConstructionFootprint(t, -1)
			started := time.Now()
			for i := 0; i < iterations; i++ {
				scenario.run(t)
			}
			elapsed := time.Since(started)
			after := measureConstructionFootprint(t, before.goroutines)
			t.Logf("iterations=%d elapsed=%s before=%+v after=%+v last construction error: %v",
				iterations, elapsed.Round(time.Millisecond), before, after, lastFailure)
			if after.goroutines > before.goroutines {
				t.Errorf("goroutines grew from %d to %d over %d constructions", before.goroutines, after.goroutines, iterations)
			}
			if after.cncMappedBytes > before.cncMappedBytes {
				t.Errorf("CnC mapped bytes grew from %d to %d over %d constructions", before.cncMappedBytes, after.cncMappedBytes, iterations)
			}
			if after.descriptors > before.descriptors {
				t.Errorf("descriptors grew from %d to %d over %d constructions", before.descriptors, after.descriptors, iterations)
			}
		})
	}
}
