package cleanupcheck

import (
	"encoding/binary"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lirm/aeron-go/aeron"
	"github.com/lirm/aeron-go/archive"
)

// Swallowing either resource release error breaks this real-driver loss witness.
func TestCloseReportsBothResourceReleaseFailuresAfterDriverLoss(t *testing.T) {
	jar := os.Getenv("ARCHIVE_CLEANUP_JAR")
	if jar == "" {
		t.Skip("requires the verified local Archive JAR")
	}
	listener, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := listener.LocalAddr().String()
	if err = listener.Close(); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cmd := exec.Command("/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home/bin/java", "--add-opens", "java.base/jdk.internal.misc=ALL-UNNAMED", "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED", "-Daeron.dir="+dir+"/aeron", "-Daeron.archive.dir="+dir+"/archive", "-Daeron.archive.control.channel=aeron:udp?endpoint="+endpoint, "-Daeron.archive.replication.channel=aeron:udp?endpoint=127.0.0.1:0", "-Daeron.threading.mode=SHARED", "-Daeron.archive.threading.mode=SHARED", "-Daeron.term.buffer.length=1m", "-Daeron.ipc.term.buffer.length=1m", "-Daeron.archive.segment.file.length=1m", "-cp", jar, "io.aeron.archive.ArchivingMediaDriver")
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	stopped := false
	defer func() {
		if !stopped {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if data, readErr := os.ReadFile(filepath.Join(dir, "aeron", "cnc.dat")); readErr == nil && len(data) >= 4 && binary.LittleEndian.Uint32(data[:4]) != 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("owned driver failed to create cnc.dat")
		}
		time.Sleep(10 * time.Millisecond)
	}
	failures := make(chan error, 8)
	ctx := aeron.NewContext().AeronDir(dir + "/aeron").MediaDriverTimeout(time.Second).ErrorHandler(func(err error) { failures <- err })
	opts := archive.DefaultOptions()
	opts.RequestChannel = "aeron:udp?endpoint=" + endpoint
	a, err := archive.NewArchive(opts, ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	stopped = true
	select {
	case err = <-failures:
		if !strings.Contains(err.Error(), "MediaDriver keepalive") {
			t.Fatalf("unexpected callback: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no driver timeout notification")
	}
	// The notification only wakes the owner; cleanup occurs here, outside the callback.
	err = a.Close()
	if err == nil || !strings.Contains(err.Error(), "close archive request publication: driver is inactive") || !strings.Contains(err.Error(), "close archive response subscription: driver is inactive") {
		t.Fatalf("both actual resource release failures must be returned: %v", err)
	}
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok {
		t.Fatalf("release failures must be retrievable: %T", err)
	}
	for _, failure := range joined.Unwrap() {
		cause := errors.Unwrap(failure)
		if cause == nil || !errors.Is(err, cause) {
			t.Fatalf("original resource error was lost: %v", failure)
		}
	}
	if !a.Proxy.Publication.IsClosed() || !a.Control.Subscription.IsClosed() || !a.Aeron().IsClosed() {
		t.Fatal("owner cleanup left resources open")
	}
}
