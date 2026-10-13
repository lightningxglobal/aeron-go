//go:build linux

/*
 * Copyright 2026 The aeron-go Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 */

package rb

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
	aeronatomic "github.com/lirm/aeron-go/aeron/atomic"
	"golang.org/x/sys/unix"
)

const (
	qualificationCapacity = int32(1 << 20)
	qualificationPayload  = int32(16)
)

type oneToOneQualificationConfig struct {
	producerCPU int
	consumerCPU int
	warmup      time.Duration
	duration    time.Duration
	output      string
	mode        string
	baseline    string
	throughput  float64
	latency     float64
}

type oneToOneQualificationComparison struct {
	BaselineCommit              string  `json:"baseline_commit"`
	ThroughputRegressionPercent float64 `json:"throughput_regression_percent"`
	P50RegressionPercent        float64 `json:"p50_regression_percent"`
	P99RegressionPercent        float64 `json:"p99_regression_percent"`
	P999RegressionPercent       float64 `json:"p99_9_regression_percent"`
	MaxRegressionPercent        float64 `json:"max_regression_percent"`
	FullCountDifference         int64   `json:"full_count_difference"`
	MaxThroughputRegression     float64 `json:"max_throughput_regression_percent"`
	MaxLatencyRegression        float64 `json:"max_latency_regression_percent"`
}

type oneToOneQualificationReport struct {
	SchemaVersion               int                              `json:"schema_version"`
	Status                      string                           `json:"status"`
	Commit                      string                           `json:"commit"`
	Hostname                    string                           `json:"hostname"`
	CPUModel                    string                           `json:"cpu_model"`
	GOOS                        string                           `json:"goos"`
	GOARCH                      string                           `json:"goarch"`
	GoVersion                   string                           `json:"go_version"`
	ProducerCPU                 int                              `json:"producer_cpu"`
	ConsumerCPU                 int                              `json:"consumer_cpu"`
	WarmupNanoseconds           int64                            `json:"warmup_nanoseconds"`
	DurationNanoseconds         int64                            `json:"duration_nanoseconds"`
	CapacityBytes               int32                            `json:"capacity_bytes"`
	PayloadBytes                int32                            `json:"payload_bytes"`
	Messages                    int64                            `json:"messages"`
	ThroughputMessagesPerSecond float64                          `json:"throughput_messages_per_second"`
	P50Nanoseconds              int64                            `json:"p50_nanoseconds"`
	P99Nanoseconds              int64                            `json:"p99_nanoseconds"`
	P999Nanoseconds             int64                            `json:"p99_9_nanoseconds"`
	MaxNanoseconds              int64                            `json:"max_nanoseconds"`
	FullCount                   int64                            `json:"full_count"`
	Comparison                  *oneToOneQualificationComparison `json:"comparison,omitempty"`
}

type oneToOneQualificationRun struct {
	messages  int64
	fullCount int64
	histogram *hdrhistogram.Histogram
}

type oneToOneQualificationWorkerResult struct {
	role      string
	messages  int64
	fullCount int64
	histogram *hdrhistogram.Histogram
	err       error
}

func TestOneToOneLinuxQualification(t *testing.T) {
	if os.Getenv("SPSC_QUALIFY") != "1" {
		t.Skip("run through scripts/qualify-spsc-linux.sh")
	}
	config, err := readOneToOneQualificationConfig()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runPinnedOneToOneQualification(config, config.warmup, false); err != nil {
		t.Fatalf("warmup: %v", err)
	}
	run, err := runPinnedOneToOneQualification(config, config.duration, true)
	if err != nil {
		t.Fatalf("measurement: %v", err)
	}
	report, err := makeOneToOneQualificationReport(config, run)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeOneToOneQualificationReport(config.output, report); err != nil {
		t.Fatal(err)
	}
	t.Logf("status=%s throughput=%.2f msg/s p50=%dns p99=%dns p99.9=%dns max=%dns full=%d output=%s",
		report.Status, report.ThroughputMessagesPerSecond, report.P50Nanoseconds,
		report.P99Nanoseconds, report.P999Nanoseconds, report.MaxNanoseconds,
		report.FullCount, config.output)
	if report.Status == "FAIL" {
		t.Fatal("candidate exceeded the frozen baseline regression limits")
	}
}

func TestOneToOneQualificationBaselineGate(t *testing.T) {
	baseline := oneToOneQualificationReport{
		SchemaVersion:               1,
		Status:                      "NOT_QUALIFIED",
		Commit:                      "baseline",
		Hostname:                    "host",
		CPUModel:                    "cpu",
		GOOS:                        "linux",
		GOARCH:                      "amd64",
		GoVersion:                   "go-test",
		ProducerCPU:                 2,
		ConsumerCPU:                 4,
		WarmupNanoseconds:           int64(15 * time.Second),
		DurationNanoseconds:         int64(30 * time.Second),
		CapacityBytes:               qualificationCapacity,
		PayloadBytes:                qualificationPayload,
		Messages:                    3_000,
		ThroughputMessagesPerSecond: 100,
		P50Nanoseconds:              100,
		P99Nanoseconds:              200,
		P999Nanoseconds:             300,
		MaxNanoseconds:              1_000,
		FullCount:                   10,
	}
	config := oneToOneQualificationConfig{throughput: 10, latency: 10}
	for _, tc := range []struct {
		name       string
		throughput float64
		p50        int64
		want       string
	}{
		{name: "exact threshold passes", throughput: 90, p50: 110, want: "PASS"},
		{name: "throughput exceeds threshold", throughput: 89.99, p50: 100, want: "FAIL"},
		{name: "latency exceeds threshold", throughput: 100, p50: 111, want: "FAIL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			candidate := baseline
			candidate.Commit = "candidate"
			candidate.Status = "NOT_QUALIFIED"
			candidate.ThroughputMessagesPerSecond = tc.throughput
			candidate.P50Nanoseconds = tc.p50
			if err := applyOneToOneBaseline(config, baseline, &candidate); err != nil {
				t.Fatal(err)
			}
			if candidate.Status != tc.want {
				t.Fatalf("status=%s want=%s", candidate.Status, tc.want)
			}
		})
	}

	invalid := baseline
	invalid.P99Nanoseconds = 0
	candidate := baseline
	if err := applyOneToOneBaseline(config, invalid, &candidate); err == nil {
		t.Fatal("incomplete baseline unexpectedly passed")
	}
}

func TestOneToOneQualificationCPUIdentity(t *testing.T) {
	for _, tc := range []struct {
		name    string
		arch    string
		fixture string
		want    string
		wantErr bool
	}{
		{name: "amd64 model", arch: "amd64", fixture: "processor : 0\nmodel name : Example x86 CPU\n", want: "model name=Example x86 CPU"},
		{name: "arm64 named fields", arch: "arm64", fixture: "Hardware : Example Board\nProcessor : Example ARM CPU\n", want: "Hardware=Example Board; Processor=Example ARM CPU"},
		{name: "arm64 implementer tuple", arch: "arm64", fixture: "CPU implementer : 0x41\nCPU architecture : 8\nCPU variant : 0x0\nCPU part : 0xd0c\nCPU revision : 1\n", want: "CPU implementer=0x41; CPU architecture=8; CPU variant=0x0; CPU part=0xd0c; CPU revision=1"},
		{name: "amd64 missing model", arch: "amd64", fixture: "processor : 0\n", wantErr: true},
		{name: "arm64 incomplete tuple", arch: "arm64", fixture: "CPU implementer : 0x41\nCPU architecture : 8\n", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseQualificationCPUIdentity(tc.arch, []byte(tc.fixture))
			if tc.wantErr {
				if err == nil {
					t.Fatalf("identity=%q, want error", got)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("identity=(%q, %v), want=(%q, nil)", got, err, tc.want)
			}
		})
	}
}

func TestOneToOneQualificationReportAtomicReplaceAndFailureCleanup(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "result.json")
	if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	want := oneToOneQualificationReport{SchemaVersion: 1, Status: "NOT_QUALIFIED", Commit: "candidate"}
	if err := writeOneToOneQualificationReport(path, want); err != nil {
		t.Fatal(err)
	}
	got, err := readOneToOneQualificationReport(path)
	if err != nil {
		t.Fatal(err)
	}
	if got.SchemaVersion != want.SchemaVersion || got.Status != want.Status || got.Commit != want.Commit {
		t.Fatalf("replacement=%+v want=%+v", got, want)
	}
	assertNoQualificationTemps(t, directory, filepath.Base(path))

	failingPath := filepath.Join(directory, "target-directory")
	if err := os.Mkdir(failingPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := writeOneToOneQualificationReport(failingPath, want); err == nil {
		t.Fatal("rename over a directory unexpectedly succeeded")
	}
	assertNoQualificationTemps(t, directory, filepath.Base(failingPath))
}

func assertNoQualificationTemps(t *testing.T, directory, base string) {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(directory, "."+base+".tmp-*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) != 0 {
		t.Fatalf("temporary qualification files remain: %v", matches)
	}
}

func readOneToOneQualificationConfig() (oneToOneQualificationConfig, error) {
	producerCPU, err := qualificationInt("SPSC_PRODUCER_CPU")
	if err != nil {
		return oneToOneQualificationConfig{}, err
	}
	consumerCPU, err := qualificationInt("SPSC_CONSUMER_CPU")
	if err != nil {
		return oneToOneQualificationConfig{}, err
	}
	if producerCPU < 0 || consumerCPU < 0 || producerCPU == consumerCPU {
		return oneToOneQualificationConfig{}, errors.New("producer and consumer CPUs must be distinct non-negative IDs")
	}
	warmup, err := qualificationDuration("SPSC_WARMUP")
	if err != nil || warmup < 15*time.Second {
		return oneToOneQualificationConfig{}, errors.New("SPSC_WARMUP must be a duration of at least 15s")
	}
	duration, err := qualificationDuration("SPSC_DURATION")
	if err != nil || duration <= 0 {
		return oneToOneQualificationConfig{}, errors.New("SPSC_DURATION must be a positive duration")
	}
	config := oneToOneQualificationConfig{
		producerCPU: producerCPU,
		consumerCPU: consumerCPU,
		warmup:      warmup,
		duration:    duration,
		output:      os.Getenv("SPSC_OUTPUT"),
		mode:        os.Getenv("SPSC_MODE"),
		baseline:    os.Getenv("SPSC_BASELINE"),
	}
	if config.output == "" {
		return oneToOneQualificationConfig{}, errors.New("SPSC_OUTPUT is required")
	}
	switch config.mode {
	case "record-candidate":
		if config.baseline != "" || os.Getenv("SPSC_MAX_THROUGHPUT_REGRESSION") != "" || os.Getenv("SPSC_MAX_LATENCY_REGRESSION") != "" {
			return oneToOneQualificationConfig{}, errors.New("record-candidate mode must not supply baseline thresholds")
		}
	case "baseline":
		if config.baseline == "" {
			return oneToOneQualificationConfig{}, errors.New("baseline mode requires SPSC_BASELINE")
		}
		config.throughput, err = qualificationFloat("SPSC_MAX_THROUGHPUT_REGRESSION")
		if err != nil {
			return oneToOneQualificationConfig{}, err
		}
		config.latency, err = qualificationFloat("SPSC_MAX_LATENCY_REGRESSION")
		if err != nil {
			return oneToOneQualificationConfig{}, err
		}
		if config.throughput != 10 || config.latency != 10 {
			return oneToOneQualificationConfig{}, errors.New("the approved first gate requires both regression limits to equal 10 percent")
		}
	default:
		return oneToOneQualificationConfig{}, errors.New("SPSC_MODE must be record-candidate or baseline")
	}
	return config, nil
}

func qualificationInt(name string) (int, error) {
	value, err := strconv.Atoi(os.Getenv(name))
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer", name)
	}
	return value, nil
}

func qualificationFloat(name string) (float64, error) {
	value, err := strconv.ParseFloat(os.Getenv(name), 64)
	if err != nil {
		return 0, fmt.Errorf("%s must be a number", name)
	}
	return value, nil
}

func qualificationDuration(name string) (time.Duration, error) {
	value, err := time.ParseDuration(os.Getenv(name))
	if err != nil {
		return 0, fmt.Errorf("%s must be a Go duration: %w", name, err)
	}
	return value, nil
}

func runPinnedOneToOneQualification(config oneToOneQualificationConfig, duration time.Duration, measure bool) (oneToOneQualificationRun, error) {
	backing := make([]byte, qualificationCapacity+oneToOneTrailerLength)
	ring, err := NewOneToOne(aeronatomic.MakeBuffer(backing))
	if err != nil {
		return oneToOneQualificationRun{}, err
	}
	source := sourceBuffer(make([]byte, qualificationPayload))
	var ready atomic.Int32
	var start atomic.Bool
	var finalSequence atomic.Int64
	var workerFailed atomic.Bool
	finalSequence.Store(-1)
	results := make(chan oneToOneQualificationWorkerResult, 2)

	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		ready.Add(1)
		if err := pinQualificationThread(config.producerCPU); err != nil {
			workerFailed.Store(true)
			finalSequence.Store(0)
			results <- oneToOneQualificationWorkerResult{role: "producer", err: err}
			return
		}
		for !start.Load() {
		}
		deadline := time.Now().Add(duration)
		var sequence, fullCount int64
		for !workerFailed.Load() && time.Now().Before(deadline) {
			source.PutInt64(0, sequence)
			source.PutInt64(8, time.Now().UnixNano())
			ok, err := ring.Write(1, source, 0, qualificationPayload)
			if err != nil {
				workerFailed.Store(true)
				finalSequence.Store(sequence)
				results <- oneToOneQualificationWorkerResult{role: "producer", err: err}
				return
			}
			if ok {
				sequence++
			} else {
				fullCount++
			}
		}
		finalSequence.Store(sequence)
		results <- oneToOneQualificationWorkerResult{role: "producer", messages: sequence, fullCount: fullCount}
	}()

	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		ready.Add(1)
		if err := pinQualificationThread(config.consumerCPU); err != nil {
			workerFailed.Store(true)
			results <- oneToOneQualificationWorkerResult{role: "consumer", err: err}
			return
		}
		histogram := hdrhistogram.New(1, int64(time.Hour), 3)
		for !start.Load() {
		}
		var expected int64
		var consumeErr error
		handler := func(_ int32, buffer *aeronatomic.Buffer, index, length int32) {
			if consumeErr != nil {
				return
			}
			if length != qualificationPayload {
				consumeErr = fmt.Errorf("payload length=%d want=%d", length, qualificationPayload)
				workerFailed.Store(true)
				return
			}
			if sequence := buffer.GetInt64(index); sequence != expected {
				consumeErr = fmt.Errorf("sequence=%d want=%d", sequence, expected)
				workerFailed.Store(true)
				return
			}
			if measure {
				latency := time.Now().UnixNano() - buffer.GetInt64(index+8)
				if latency < 1 {
					latency = 1
				}
				if err := histogram.RecordValue(latency); err != nil {
					consumeErr = err
					workerFailed.Store(true)
					return
				}
			}
			expected++
		}
		for consumeErr == nil {
			ring.Read(handler, 64)
			target := finalSequence.Load()
			if target >= 0 && expected == target {
				break
			}
			if workerFailed.Load() && target < 0 {
				break
			}
		}
		results <- oneToOneQualificationWorkerResult{role: "consumer", messages: expected, histogram: histogram, err: consumeErr}
	}()

	for ready.Load() != 2 {
		runtime.Gosched()
	}
	start.Store(true)
	var producer, consumer oneToOneQualificationWorkerResult
	for i := 0; i < 2; i++ {
		result := <-results
		if result.err != nil {
			return oneToOneQualificationRun{}, fmt.Errorf("%s: %w", result.role, result.err)
		}
		if result.role == "producer" {
			producer = result
		} else {
			consumer = result
		}
	}
	if producer.messages != consumer.messages {
		return oneToOneQualificationRun{}, fmt.Errorf("producer messages=%d consumer messages=%d", producer.messages, consumer.messages)
	}
	return oneToOneQualificationRun{messages: producer.messages, fullCount: producer.fullCount, histogram: consumer.histogram}, nil
}

func pinQualificationThread(cpu int) error {
	var set unix.CPUSet
	set.Zero()
	set.Set(cpu)
	if err := unix.SchedSetaffinity(0, &set); err != nil {
		return fmt.Errorf("pin current OS thread to CPU %d: %w", cpu, err)
	}
	return nil
}

func makeOneToOneQualificationReport(config oneToOneQualificationConfig, run oneToOneQualificationRun) (oneToOneQualificationReport, error) {
	if run.messages <= 0 || run.histogram == nil || run.histogram.TotalCount() != run.messages {
		return oneToOneQualificationReport{}, errors.New("qualification produced incomplete latency evidence")
	}
	hostname, err := os.Hostname()
	if err != nil {
		return oneToOneQualificationReport{}, err
	}
	cpuIdentity, err := qualificationCPUIdentity()
	if err != nil {
		return oneToOneQualificationReport{}, err
	}
	report := oneToOneQualificationReport{
		SchemaVersion:               1,
		Status:                      "NOT_QUALIFIED",
		Commit:                      os.Getenv("SPSC_COMMIT"),
		Hostname:                    hostname,
		CPUModel:                    cpuIdentity,
		GOOS:                        runtime.GOOS,
		GOARCH:                      runtime.GOARCH,
		GoVersion:                   runtime.Version(),
		ProducerCPU:                 config.producerCPU,
		ConsumerCPU:                 config.consumerCPU,
		WarmupNanoseconds:           config.warmup.Nanoseconds(),
		DurationNanoseconds:         config.duration.Nanoseconds(),
		CapacityBytes:               qualificationCapacity,
		PayloadBytes:                qualificationPayload,
		Messages:                    run.messages,
		ThroughputMessagesPerSecond: float64(run.messages) / config.duration.Seconds(),
		P50Nanoseconds:              run.histogram.ValueAtQuantile(50),
		P99Nanoseconds:              run.histogram.ValueAtQuantile(99),
		P999Nanoseconds:             run.histogram.ValueAtQuantile(99.9),
		MaxNanoseconds:              run.histogram.Max(),
		FullCount:                   run.fullCount,
	}
	if report.Commit == "" {
		return oneToOneQualificationReport{}, errors.New("SPSC_COMMIT is required")
	}
	if config.mode == "record-candidate" {
		return report, nil
	}
	baseline, err := readOneToOneQualificationReport(config.baseline)
	if err != nil {
		return oneToOneQualificationReport{}, err
	}
	if err := applyOneToOneBaseline(config, baseline, &report); err != nil {
		return oneToOneQualificationReport{}, err
	}
	return report, nil
}

func applyOneToOneBaseline(config oneToOneQualificationConfig, baseline oneToOneQualificationReport, report *oneToOneQualificationReport) error {
	if err := validateOneToOneBaseline(baseline, *report); err != nil {
		return err
	}
	comparison := &oneToOneQualificationComparison{
		BaselineCommit:              baseline.Commit,
		ThroughputRegressionPercent: lowerRegression(baseline.ThroughputMessagesPerSecond, report.ThroughputMessagesPerSecond),
		P50RegressionPercent:        higherRegression(float64(baseline.P50Nanoseconds), float64(report.P50Nanoseconds)),
		P99RegressionPercent:        higherRegression(float64(baseline.P99Nanoseconds), float64(report.P99Nanoseconds)),
		P999RegressionPercent:       higherRegression(float64(baseline.P999Nanoseconds), float64(report.P999Nanoseconds)),
		MaxRegressionPercent:        higherRegression(float64(baseline.MaxNanoseconds), float64(report.MaxNanoseconds)),
		FullCountDifference:         report.FullCount - baseline.FullCount,
		MaxThroughputRegression:     config.throughput,
		MaxLatencyRegression:        config.latency,
	}
	report.Comparison = comparison
	report.Status = "PASS"
	if comparison.ThroughputRegressionPercent > config.throughput ||
		comparison.P50RegressionPercent > config.latency ||
		comparison.P99RegressionPercent > config.latency ||
		comparison.P999RegressionPercent > config.latency {
		report.Status = "FAIL"
	}
	return nil
}

func validateOneToOneBaseline(baseline, candidate oneToOneQualificationReport) error {
	if baseline.SchemaVersion != 1 || baseline.Commit == "" || baseline.Hostname == "" || baseline.CPUModel == "" || baseline.CPUModel == "unavailable" {
		return errors.New("baseline identity is incomplete")
	}
	if baseline.Status != "NOT_QUALIFIED" && baseline.Status != "PASS" {
		return errors.New("baseline status must be NOT_QUALIFIED or PASS")
	}
	if baseline.GOOS != candidate.GOOS || baseline.GOARCH != candidate.GOARCH || baseline.GoVersion != candidate.GoVersion || baseline.Hostname != candidate.Hostname ||
		baseline.CPUModel != candidate.CPUModel || baseline.ProducerCPU != candidate.ProducerCPU || baseline.ConsumerCPU != candidate.ConsumerCPU ||
		baseline.WarmupNanoseconds != candidate.WarmupNanoseconds || baseline.DurationNanoseconds != candidate.DurationNanoseconds ||
		baseline.CapacityBytes != candidate.CapacityBytes || baseline.PayloadBytes != candidate.PayloadBytes {
		return errors.New("baseline platform, CPUs, or run parameters differ from candidate")
	}
	if baseline.Messages <= 0 || baseline.ThroughputMessagesPerSecond <= 0 || baseline.P50Nanoseconds <= 0 ||
		baseline.P99Nanoseconds <= 0 || baseline.P999Nanoseconds <= 0 || baseline.MaxNanoseconds <= 0 || baseline.FullCount < 0 {
		return errors.New("baseline metrics are incomplete")
	}
	return nil
}

func lowerRegression(baseline, candidate float64) float64 {
	return (baseline - candidate) * 100 / baseline
}

func higherRegression(baseline, candidate float64) float64 {
	return (candidate - baseline) * 100 / baseline
}

func qualificationCPUIdentity() (string, error) {
	bytes, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "", fmt.Errorf("read CPU identity: %w", err)
	}
	return parseQualificationCPUIdentity(runtime.GOARCH, bytes)
}

func parseQualificationCPUIdentity(arch string, bytes []byte) (string, error) {
	fields := make(map[string]string)
	exactFields := make(map[string]string)
	for _, line := range strings.Split(string(bytes), "\n") {
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}
		key := strings.TrimSpace(parts[0])
		value := strings.TrimSpace(parts[1])
		if value != "" {
			if _, exists := fields[strings.ToLower(key)]; !exists {
				fields[strings.ToLower(key)] = value
			}
			if _, exists := exactFields[key]; !exists {
				exactFields[key] = value
			}
		}
	}
	switch arch {
	case "amd64":
		if value := fields["model name"]; value != "" {
			return "model name=" + value, nil
		}
	case "arm64":
		var named []string
		for _, item := range []struct {
			value string
			label string
		}{
			{value: fields["hardware"], label: "Hardware"},
			// Do not confuse the lowercase per-core "processor: 0" field
			// with the model-bearing uppercase "Processor" field.
			{value: exactFields["Processor"], label: "Processor"},
			{value: fields["model name"], label: "model name"},
		} {
			if item.value != "" {
				named = append(named, item.label+"="+item.value)
			}
		}
		if len(named) >= 2 || fields["model name"] != "" {
			return strings.Join(named, "; "), nil
		}
		var tuple []string
		for _, item := range []struct{ key, label string }{
			{key: "cpu implementer", label: "CPU implementer"},
			{key: "cpu architecture", label: "CPU architecture"},
			{key: "cpu variant", label: "CPU variant"},
			{key: "cpu part", label: "CPU part"},
			{key: "cpu revision", label: "CPU revision"},
		} {
			value := fields[item.key]
			if value == "" {
				return "", fmt.Errorf("arm64 CPU identity lacks %s", item.label)
			}
			tuple = append(tuple, item.label+"="+value)
		}
		return strings.Join(tuple, "; "), nil
	default:
		return "", fmt.Errorf("unsupported CPU identity architecture %q", arch)
	}
	return "", fmt.Errorf("%s CPU identity is unavailable", arch)
}

func readOneToOneQualificationReport(path string) (oneToOneQualificationReport, error) {
	bytes, err := os.ReadFile(path)
	if err != nil {
		return oneToOneQualificationReport{}, fmt.Errorf("read baseline: %w", err)
	}
	var report oneToOneQualificationReport
	if err := json.Unmarshal(bytes, &report); err != nil {
		return oneToOneQualificationReport{}, fmt.Errorf("decode baseline: %w", err)
	}
	return report, nil
}

func writeOneToOneQualificationReport(path string, report oneToOneQualificationReport) error {
	bytes, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	bytes = append(bytes, '\n')
	directory := filepath.Dir(path)
	temporary, err := os.CreateTemp(directory, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create qualification report: %w", err)
	}
	temporaryPath := temporary.Name()
	removeTemporary := true
	defer func() {
		if removeTemporary {
			_ = os.Remove(temporaryPath)
		}
	}()
	if err := temporary.Chmod(0o644); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("chmod qualification report: %w", err)
	}
	if _, err := temporary.Write(bytes); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("write qualification report: %w", err)
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("sync qualification report: %w", err)
	}
	if err := temporary.Close(); err != nil {
		return fmt.Errorf("close qualification report: %w", err)
	}
	if err := os.Rename(temporaryPath, path); err != nil {
		return fmt.Errorf("replace qualification report: %w", err)
	}
	removeTemporary = false
	directoryHandle, err := os.Open(directory)
	if err != nil {
		return fmt.Errorf("open qualification report directory after replacement: %w", err)
	}
	if err := directoryHandle.Sync(); err != nil {
		_ = directoryHandle.Close()
		return fmt.Errorf("sync qualification report directory after replacement: %w", err)
	}
	if err := directoryHandle.Close(); err != nil {
		return fmt.Errorf("close qualification report directory after replacement: %w", err)
	}
	return nil
}
