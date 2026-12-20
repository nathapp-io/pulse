package main

import (
	"flag"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
)

// Opening the alert store reconciles pending notifications. A viewer that
// cannot start must leave the configured database untouched.
func TestFailedStartupLeavesDatabaseUntouched(t *testing.T) {
	if os.Getenv("PULSE_TEST_STARTUP_CHILD") == "1" {
		flag.CommandLine = flag.NewFlagSet("viewer", flag.ExitOnError)
		os.Args = os.Args[:1]
		main()
		return
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	t.Setenv("PULSE_TEST_STARTUP_CHILD", "1")
	t.Setenv("PULSE_LISTEN", listener.Addr().String())
	t.Setenv("PULSE_STORE", "sqlite")
	t.Setenv("PULSE_ALERT_CONFIG", "")
	t.Setenv("PULSE_INGEST_TOKENS_FILE", "")
	t.Setenv("PULSE_INGEST_TOKENS", "")
	t.Setenv("PULSE_INGEST_TOKEN", "fixture")
	t.Setenv("PULSE_AUTH_USER", "ops")
	t.Setenv("PULSE_AUTH_PASSWORD_HASH", "")
	for _, tc := range []struct{ name, password string }{{"invalid credentials", ""}, {"port already in use", "fixture"}} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "alerts.db")
			t.Setenv("PULSE_DB", path)
			t.Setenv("PULSE_AUTH_PASSWORD", tc.password)
			cmd := exec.Command(os.Args[0], "-test.run=^TestFailedStartupLeavesDatabaseUntouched$")
			if output, err := cmd.CombinedOutput(); err == nil {
				t.Errorf("viewer reported successful startup: %s", output)
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Errorf("failed startup touched SQLite: %v", err)
			}
		})
	}
}

// Inspect the resolved configuration without starting the API or handling a push.
func TestIngestAuthResolvesOneSource(t *testing.T) {
	file := filepath.Join(t.TempDir(), "bindings")
	if err := os.WriteFile(file, []byte("core=fixture\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, file, bound, shared string
		want                      []string // nil means invalid configuration
	}{
		{"file", file, "stale value", "unused", []string{"core"}},
		{"missing file", file + ".missing", "edge=unused", "unused", nil},
		{"bound", "", "edge=fixture", "unused", []string{"edge"}},
		{"malformed bound", "", "missing binding", "unused", nil},
		{"shared", "", "", "fixture", []string{"*"}},
		{"none", "", "", "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("PULSE_INGEST_TOKENS_FILE", tc.file)
			t.Setenv("PULSE_INGEST_TOKENS", tc.bound)
			t.Setenv("PULSE_INGEST_TOKEN", tc.shared)
			store, err := ingestAuth(slog.Default())
			if tc.want == nil {
				if err == nil {
					t.Fatal("invalid configuration accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := store.ProberNames(); !slices.Equal(got, tc.want) {
				t.Fatalf("probers = %v, want %v", got, tc.want)
			}
		})
	}
}
