//go:build aeron

package cluster_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// These probes exercise the same shutdown/reap path as the real fixture. Their
// failures occur after the parent has recorded its resource-success checkpoint.
func TestGoServiceHAExitProbe(t *testing.T) {
	mode := os.Getenv("AERON_HA_EXIT_PROBE")
	if mode == "" {
		t.Skip("subprocess entry point")
	}
	root := os.Getenv("AERON_HA_PROBE_ROOT")
	for {
		if _, err := os.Stat(filepath.Join(root, "stop-services")); err == nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	switch mode {
	case "late-error":
		t.Fatal("injected helper failure after resource baseline")
	case "log-fail":
		fmt.Println("FAIL: injected late helper test failure")
	case "log-race":
		fmt.Println("WARNING: DATA RACE: injected late helper diagnostic")
	case "real-race":
		var value int
		var writers sync.WaitGroup
		writers.Add(2)
		for i := 0; i < 2; i++ {
			go func() {
				defer writers.Done()
				for n := 0; n < 1000; n++ {
					value++
					runtime.Gosched()
				}
			}()
		}
		writers.Wait()
		fmt.Printf("intentional subprocess race completed: %d\n", value)
	case "timeout":
		for {
			time.Sleep(time.Second)
		}
	case "success":
	default:
		t.Fatalf("unknown probe mode %s", mode)
	}
}

func TestGoServiceHAReapProbe(t *testing.T) {
	mode := os.Getenv("AERON_HA_REAP_PROBE")
	if mode == "" {
		t.Skip("subprocess entry point")
	}
	f := &haFixture{t: t, root: t.TempDir()}
	cmd := exec.Command(os.Args[0], "-test.run=^TestGoServiceHAExitProbe$", "-test.v")
	cmd.Env = append(os.Environ(), "AERON_HA_EXIT_PROBE="+mode, "AERON_HA_PROBE_ROOT="+f.root)
	f.launch("probe-helper", cmd)
	t.Log("resource assertions already succeeded")
	grace := 3 * time.Second
	if mode == "timeout" {
		grace = 200 * time.Millisecond
	}
	f.stopAndReap(grace)
}

func TestGoServiceHARejectsLateProcessFailures(t *testing.T) {
	modes := []string{"late-error", "log-fail", "log-race", "timeout", "success"}
	if os.Getenv("AERON_HA_REAL_RACE_PROBE") == "1" {
		modes = append(modes, "real-race")
	}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestGoServiceHAReapProbe$", "-test.v", "-test.timeout=8s")
			cmd.Env = append(os.Environ(), "AERON_HA_REAP_PROBE="+mode)
			output, err := cmd.CombinedOutput()
			if !strings.Contains(string(output), "resource assertions already succeeded") {
				t.Fatalf("probe never reached resource success: %v\n%s", err, output)
			}
			if mode == "success" {
				if err != nil {
					t.Fatalf("clean helper exit rejected: %v\n%s", err, output)
				}
				return
			}
			if err == nil {
				t.Fatalf("parent accepted %s after resource success:\n%s", mode, output)
			}
			reason := "subprocess qualification failed"
			if mode == "timeout" {
				reason = "process stop deadline; forced termination"
			}
			if !strings.Contains(string(output), reason) {
				t.Fatalf("probe failed for wrong reason: %v\n%s", err, output)
			}
			if mode == "real-race" && !strings.Contains(string(output), "race detected during execution of test") {
				t.Fatalf("real race was not detected:\n%s", output)
			}
			t.Logf("late failure rejected: %s\n%s", mode, output)
		})
	}
}

func TestGoServiceHAJavaWarningClassification(t *testing.T) {
	java, jar := haQualifiedJavaRuntime(t)
	classes := t.TempDir()
	compile := exec.Command(filepath.Join(filepath.Dir(java), "javac"), "-proc:none", "-cp", jar, "-d", classes, "testdata/GoServiceConsensusDriver.java", "testdata/GoServiceConsensusWarningProbe.java")
	if data, err := compile.CombinedOutput(); err != nil {
		t.Fatalf("compile warning probe: %v\n%s", err, data)
	}
	output, err := exec.Command(java, "-cp", classes+string(os.PathListSeparator)+jar, "GoServiceConsensusWarningProbe").CombinedOutput()
	if err != nil {
		t.Fatalf("warning classifier rejected contract: %v\n%s", err, output)
	}
	t.Logf("%s", output)
}
