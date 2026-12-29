package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"pulse/internal/config"
	"pulse/internal/metrics"
	"pulse/internal/probe"
	"pulse/internal/schedule"
)

// AC-3/AC-4: a fresh gate admits one reload; close stops every later begin
// while letting an in-flight reload finish its end.
func TestReloadGateClosesAgainstNewReloads(t *testing.T) {
	gate := &reloadGate{}
	if !gate.begin() {
		t.Fatal("a fresh gate must allow a reload")
	}
	gate.end()
	if !gate.begin() {
		t.Fatal("the gate must open again after end")
	}
	gate.close()
	if gate.begin() {
		t.Fatal("begin must return false once the gate is closed")
	}
	gate.end()
	for i := 0; i < 3; i++ {
		if gate.begin() {
			t.Fatal("begin must keep returning false after the gate closed")
		}
	}
}

// signalSIGHUPUntil sends SIGHUP to this process until cond holds, keeping its
// own handler registered so an early signal cannot terminate the test binary.
func signalSIGHUPUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	local := make(chan os.Signal, 1)
	signal.Notify(local, syscall.SIGHUP)
	defer signal.Stop(local)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		_ = syscall.Kill(os.Getpid(), syscall.SIGHUP)
		for i := 0; i < 5; i++ {
			if cond() {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	t.Fatalf("timed out waiting for %s after SIGHUP", what)
}

// AC-4: once shutdown has closed the gate a SIGHUP makes reloadOnHUP return
// without loading the file or calling runner.Start.
func TestReloadOnHUPAfterGateClosedReturnsWithoutStartingWorkers(t *testing.T) {
	startup := parseConfig(t, proberConfig)
	gate := &reloadGate{}
	gate.close()
	runner := schedule.New(1)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	var mu sync.RWMutex
	current := map[string]*targetRuntime{}
	hash := startup.SourceHash
	m := metrics.New()

	done := make(chan struct{})
	go func() {
		defer close(done)
		reloadOnHUP(filepath.Join(t.TempDir(), "missing.yaml"), startup, quietLogger(),
			runner, gate, ctx, &mu, &current, &hash, func(probe.Result) {}, m)
	}()

	signalSIGHUPUntil(t, "reloadOnHUP to return with the gate closed", func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	})
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer waitCancel()
	if !runner.Wait(waitCtx) {
		t.Fatal("reloadOnHUP started workers after the gate was closed")
	}
	if gate.begin() {
		t.Fatal("the gate must remain closed")
	}
}

// reloadOnHUP keeps working for an open gate and releases it when the reload
// finishes.
func TestReloadOnHUPAppliesReloadThroughTheGate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	write := func(target string) {
		t.Helper()
		yaml := fmt.Sprintf(`prober:
  name: p
defaults:
  interval: 1h
  timeout: 1s
probes:
  - name: %s
    type: http
    url: http://127.0.0.1:1/ok
`, target)
		if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
			t.Fatalf("write config: %v", err)
		}
	}
	write("a")
	startup, err := config.Load(path)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	current, err := buildTargets(startup, nil)
	if err != nil {
		t.Fatalf("buildTargets: %v", err)
	}
	gate := &reloadGate{}
	runner := schedule.New(1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mu sync.RWMutex
	hash := startup.SourceHash
	m := metrics.New()
	handle := func(probe.Result) {}
	if err := runner.Start(ctx, toSchedule(current), handle); err != nil {
		t.Fatalf("runner.Start: %v", err)
	}
	t.Cleanup(runner.Stop)

	done := make(chan struct{})
	go func() {
		defer close(done)
		reloadOnHUP(path, startup, quietLogger(), runner, gate, ctx, &mu, &current, &hash, handle, m)
	}()
	write("b")
	signalSIGHUPUntil(t, "the reload to add target b", func() bool {
		mu.RLock()
		defer mu.RUnlock()
		return current["b"] != nil
	})
	waitFor(t, "the reload to release the gate", func() bool {
		gate.mu.Lock()
		defer gate.mu.Unlock()
		return gate.done == nil
	})
	mu.RLock()
	got := current["b"] != nil && current["a"] == nil
	mu.RUnlock()
	if !got {
		t.Fatal("reload did not replace the target set")
	}
	if !gate.begin() {
		t.Fatal("the reload left the gate closed")
	}
	gate.end()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("reloadOnHUP did not return after cancel")
	}
}
