package push

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// AC-10: a failed request reports only a bounded reason - the HTTP status code
// or a fixed class - and never the token, the payload, the URL or the body.
func TestPushFailureDiagnosticCarriesOnlyABoundedReason(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))

	const (
		token     = "bearer-token-9f3c2b7a"
		credShape = "sk-live-CREDENTIAL-SHAPED-STRING"
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "upstream said: "+credShape, http.StatusInternalServerError)
	}))
	defer srv.Close()

	obs := &fakeObserver{}
	c := newClient(t, srv.URL+"/api/v1/ingest", obs, func(cfg *Config) {
		cfg.Logger = logger
		cfg.Token = token
	})

	at := time.Now().UTC().Truncate(time.Second)
	c.Enqueue(testResult("payload-target-name", at))

	err := c.flush(context.Background())
	if err == nil {
		t.Fatal("flush reported success for a failing viewer")
	}
	if got := err.Error(); got != "push: viewer returned 500" {
		t.Fatalf("error text = %q, want only the bounded status code", got)
	}

	out := buf.String()
	for _, want := range []string{"level=WARN", "push: viewer returned 500", "retained=1"} {
		if !strings.Contains(out, want) {
			t.Fatalf("log does not contain %q:\n%s", want, out)
		}
	}
	for _, forbidden := range []string{
		token,
		credShape,
		"upstream said",
		"Internal Server Error", // the status text is not a bounded class
		srv.URL,
		"/api/v1/ingest",
		"payload-target-name", // the request payload
		"duration_ms",
	} {
		if strings.Contains(out, forbidden) {
			t.Fatalf("log contains %q, want it redacted:\n%s", forbidden, out)
		}
		if strings.Contains(err.Error(), forbidden) {
			t.Fatalf("error contains %q, want it redacted: %q", forbidden, err.Error())
		}
	}
}

// AC-10: a transport failure is reported as a fixed class, so the endpoint URL
// carried by the underlying error cannot leak.
func TestTransportFailureDiagnosticCarriesOnlyAFixedClass(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))

	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := srv.URL + "/api/v1/ingest"
	srv.Close() // nothing is listening any more

	obs := &fakeObserver{}
	c := newClient(t, url, obs, func(cfg *Config) { cfg.Logger = logger })

	c.Enqueue(testResult("api", time.Now().UTC().Truncate(time.Second)))

	err := c.flush(context.Background())
	if err == nil {
		t.Fatal("flush reported success although the viewer is gone")
	}
	if got := err.Error(); got != "push: transport failure" {
		t.Fatalf("error text = %q, want the fixed transport class", got)
	}
	out := buf.String()
	if !strings.Contains(out, "push: transport failure") || !strings.Contains(out, "retained=1") {
		t.Fatalf("log does not carry the bounded reason and retained count:\n%s", out)
	}
	for _, forbidden := range []string{url, srv.URL, "dial tcp", "connect"} {
		if strings.Contains(out, forbidden) {
			t.Fatalf("log contains %q, want it redacted:\n%s", forbidden, out)
		}
	}
}

// AC-10: a cancelled request is reported as its own fixed class and stays
// recognisable with errors.Is, without its text carrying the URL.
func TestCancelledRequestDiagnosticCarriesOnlyAFixedClass(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))

	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()

	obs := &fakeObserver{}
	c := newClient(t, srv.URL+"/api/v1/ingest", obs, func(cfg *Config) { cfg.Logger = logger })
	c.Enqueue(testResult("api", time.Now().UTC().Truncate(time.Second)))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := c.flush(ctx)
	if err == nil {
		t.Fatal("flush reported success for a cancelled request")
	}
	if got := err.Error(); got != "push: request cancelled" {
		t.Fatalf("error text = %q, want the fixed cancelled class", got)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("errors.Is(%v, context.Canceled) = false, want the cause to stay reachable", err)
	}
	out := buf.String()
	if !strings.Contains(out, "push: request cancelled") || !strings.Contains(out, "retained=1") {
		t.Fatalf("log does not carry the bounded reason and retained count:\n%s", out)
	}
	if strings.Contains(out, srv.URL) {
		t.Fatalf("log contains the endpoint URL:\n%s", out)
	}
}

// AC-11: an oversized response body carrying a credential-shaped string never
// reaches the log or the error, not even truncated, and the client returns
// without draining it.
func TestOversizedCredentialBodyNeverReachesTheDiagnostic(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))

	const credShape = "sk-live-CREDENTIAL-SHAPED-SECRET-TOKEN"
	// The viewer writes far more than the 4096-byte drain bound and then holds
	// the connection open: draining the whole body would block until the timeout.
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, credShape+strings.Repeat("A", 1<<20))
		<-release
	}))
	defer srv.Close()
	defer close(release) // LIFO: unblock the handler before the server waits for it

	obs := &fakeObserver{}
	c := newClient(t, srv.URL, obs, func(cfg *Config) {
		cfg.Logger = logger
		cfg.Timeout = 2 * time.Second
	})
	c.Enqueue(testResult("api", time.Now().UTC().Truncate(time.Second)))

	start := time.Now()
	err := c.flush(context.Background())
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("flush reported success for a 500 response")
	}
	if elapsed > time.Second {
		t.Fatalf("flush took %s, want a prompt return: the response body must not be drained", elapsed)
	}
	if got := err.Error(); got != "push: viewer returned 500" {
		t.Fatalf("error text = %q, want only the bounded status code", got)
	}
	out := buf.String()
	if !strings.Contains(out, "push: viewer returned 500") {
		t.Fatalf("log does not carry the bounded reason:\n%s", out)
	}
	for _, forbidden := range []string{
		credShape,
		"sk-live",
		strings.Repeat("A", 32), // any truncated copy of the body
	} {
		if strings.Contains(out, forbidden) {
			t.Fatalf("log contains %q, want the body redacted:\n%s", forbidden, out)
		}
		if strings.Contains(err.Error(), forbidden) {
			t.Fatalf("error contains %q, want the body redacted: %q", forbidden, err.Error())
		}
	}
	if len(out) > 512 {
		t.Fatalf("log is %d bytes for one failure, want a bounded line:\n%s", len(out), out)
	}
}
