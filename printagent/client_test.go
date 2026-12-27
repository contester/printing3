package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func checkAuthHeaders(t *testing.T, r *http.Request, wantToken, wantAgent string) {
	t.Helper()
	if got := r.Header.Get("Authorization"); got != "Bearer "+wantToken {
		t.Errorf("%s %s: Authorization=%q, want %q", r.Method, r.URL.Path, got, "Bearer "+wantToken)
	}
	if got := r.Header.Get("X-Agent-ID"); got != wantAgent {
		t.Errorf("%s %s: X-Agent-ID=%q, want %q", r.Method, r.URL.Path, got, wantAgent)
	}
}

type mockPDFPrinter struct {
	fn func(printer, docName string, pdf []byte) (uint32, int, error)
}

func (m *mockPDFPrinter) Print(printer, docName string, pdf []byte) (uint32, int, error) {
	return m.fn(printer, docName, pdf)
}

type mockSpooler struct {
	mu       sync.Mutex
	printers []remotePrinter
	listErr  error
	pinfo    map[string]printerInfo
	jobs     map[string][]jobInfo
}

func (m *mockSpooler) Printer(name string) (printerInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pinfo != nil {
		return m.pinfo[name], nil
	}
	return printerInfo{}, nil
}

func (m *mockSpooler) Jobs(name string) ([]jobInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.jobs != nil {
		return append([]jobInfo(nil), m.jobs[name]...), nil
	}
	return nil, nil
}

func (m *mockSpooler) RemotePrinters() ([]remotePrinter, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.listErr != nil {
		return nil, m.listErr
	}
	return append([]remotePrinter(nil), m.printers...), nil
}

func TestConfigValidate(t *testing.T) {
	cfg := sconfig{ServerURL: "https://example.org/// ", Token: " secret "}
	if err := cfg.validate(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.ServerURL != "https://example.org" {
		t.Errorf("ServerURL=%q, want trimmed URL", cfg.ServerURL)
	}
	if cfg.Token != "secret" {
		t.Errorf("Token=%q, want trimmed token", cfg.Token)
	}
	if cfg.leaseSeconds() != 60 {
		t.Errorf("default leaseSeconds=%d, want 60", cfg.leaseSeconds())
	}
	if cfg.pollInterval() != 15*time.Second {
		t.Errorf("default pollInterval=%v, want 15s", cfg.pollInterval())
	}

	for name, bad := range map[string]sconfig{
		"empty url":   {Token: "tok"},
		"bad scheme":  {ServerURL: "ftp://example.org", Token: "tok"},
		"missing tok": {ServerURL: "https://example.org"},
	} {
		if err := bad.validate(); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestSSEWakeupPingAndIdleReconnect(t *testing.T) {
	var connCount atomic.Int32
	secondConnected := make(chan struct{})
	sendJob := make(chan struct{}, 1)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkAuthHeaders(t, r, "tok-1", "agent-a")
		if r.URL.Path != "/api/v1/printagent/events" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Accept") != "text/event-stream" {
			t.Errorf("Accept=%q, want text/event-stream", r.Header.Get("Accept"))
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flusher", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher.Flush()

		n := connCount.Add(1)
		if n == 1 {
			// Send pings to keep watchdog alive, then job_available, then go silent to trigger idle timeout.
			for i := 0; i < 3; i++ {
				select {
				case <-r.Context().Done():
					return
				case <-time.After(35 * time.Millisecond):
					_, _ = fmt.Fprint(w, "event: ping\ndata: {}\n\n")
					flusher.Flush()
				}
			}
			select {
			case <-sendJob:
				_, _ = fmt.Fprint(w, "event: job_available\ndata: {}\n\n")
				flusher.Flush()
			case <-r.Context().Done():
				return
			}
			<-r.Context().Done()
			return
		}
		close(secondConnected)
		<-r.Context().Done()
	}))
	defer ts.Close()

	client := newAgentClient(ts.URL, "tok-1", "agent-a")
	client.sseIdleTimeout = 100 * time.Millisecond
	client.sseBackoffMin = 20 * time.Millisecond
	client.sseBackoffMax = 50 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wakeCh := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.runSSE(ctx, wakeCh)
	}()

	// Initial wakeup on connect.
	select {
	case <-wakeCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial connect wakeup")
	}

	// Ensure pings kept the first connection alive without reconnecting.
	sendJob <- struct{}{}
	select {
	case <-wakeCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for job_available wakeup")
	}
	if got := connCount.Load(); got != 1 {
		t.Fatalf("pings should have kept connection 1 alive; connCount=%d", got)
	}

	// After job_available, server goes silent -> idle watchdog must trigger reconnect + wakeup.
	select {
	case <-secondConnected:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for idle-timeout reconnect")
	}
	select {
	case <-wakeCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for reconnect wakeup")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("runSSE did not stop on context cancel")
	}
}

func TestPerPrinterSerializationAndConcurrency(t *testing.T) {
	const (
		printerA = `\\srv\A`
		printerB = `\\srv\B`
	)
	pdfBytes := []byte("%PDF-1.4 test")
	pdfHash := sha256Hex(pdfBytes)

	var (
		queueMu sync.Mutex
		queue   = []claimedJob{
			{AttemptID: 1, JobID: 101, Printer: printerA, SHA256: pdfHash},
			{AttemptID: 2, JobID: 102, Printer: printerB, SHA256: pdfHash},
			{AttemptID: 3, JobID: 103, Printer: printerA, SHA256: pdfHash},
		}
		acksMu sync.Mutex
		acks   = map[int64]ackRequest{}
	)

	a1AndBConcurrent := make(chan struct{})
	releaseFirstWave := make(chan struct{})
	allAcked := make(chan struct{})

	var (
		inFlightMu sync.Mutex
		inFlight   = map[string]int{}
		sawOverlap atomic.Bool
		aStarted   atomic.Bool
		bStarted   atomic.Bool
		a1Done     atomic.Bool
		a3BeforeA1 atomic.Bool
		ackCount   atomic.Int32
	)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkAuthHeaders(t, r, "tok-2", "agent-b")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/printagent/jobs/claim":
			var req claimRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode claim: %v", err)
			}
			allowed := make(map[string]bool, len(req.Printers))
			for _, p := range req.Printers {
				allowed[p] = true
			}
			queueMu.Lock()
			idx := -1
			for i, j := range queue {
				if allowed[j.Printer] {
					idx = i
					break
				}
			}
			if idx < 0 {
				queueMu.Unlock()
				w.WriteHeader(http.StatusNoContent)
				return
			}
			job := queue[idx]
			queue = append(queue[:idx], queue[idx+1:]...)
			queueMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(job)

		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pdf"):
			w.Header().Set("X-Content-SHA256", pdfHash)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(pdfBytes)

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/heartbeat"):
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/ack"):
			var id int64
			_, _ = fmt.Sscanf(r.URL.Path, "/api/v1/printagent/jobs/%d/ack", &id)
			var req ackRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode ack: %v", err)
			}
			acksMu.Lock()
			acks[id] = req
			acksMu.Unlock()
			w.WriteHeader(http.StatusOK)
			if ackCount.Add(1) == 3 {
				close(allAcked)
			}

		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	sp := &mockSpooler{printers: []remotePrinter{
		{UNC: printerA, Server: "srv", Share: "A"},
		{UNC: printerB, Server: "srv", Share: "B"},
	}}
	srv := newServer(sconfig{
		ServerURL:           ts.URL,
		Token:               "tok-2",
		AgentName:           "agent-b",
		LeaseSeconds:        60,
		PollIntervalSeconds: 60,
		SkipPreflight:       true,
	}, sp)
	srv.client = newAgentClient(ts.URL, "tok-2", "agent-b")
	srv.knownPrinters = []string{printerA, printerB}
	srv.pdf = &mockPDFPrinter{fn: func(printer, docName string, pdf []byte) (uint32, int, error) {
		inFlightMu.Lock()
		inFlight[printer]++
		if inFlight[printer] > 1 {
			t.Errorf("printer %q ran %d jobs concurrently", printer, inFlight[printer])
		}
		if inFlight[printerA] == 1 && inFlight[printerB] == 1 {
			if sawOverlap.CompareAndSwap(false, true) {
				close(a1AndBConcurrent)
			}
		}
		inFlightMu.Unlock()

		defer func() {
			inFlightMu.Lock()
			inFlight[printer]--
			inFlightMu.Unlock()
		}()

		switch {
		case printer == printerA && !aStarted.Swap(true):
			<-releaseFirstWave
			a1Done.Store(true)
			return 11, 2, nil
		case printer == printerB && !bStarted.Swap(true):
			<-releaseFirstWave
			return 22, 3, nil
		case printer == printerA:
			if !a1Done.Load() {
				a3BeforeA1.Store(true)
			}
			return 33, 1, nil
		default:
			return 44, 1, nil
		}
	}}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		srv.runClaimLoop(ctx)
	}()

	select {
	case <-a1AndBConcurrent:
	case <-time.After(3 * time.Second):
		t.Fatal("expected jobs for printer A and printer B to run concurrently")
	}

	// Give the claim loop a moment to ensure job 3 (for busy printer A) is NOT claimed yet.
	time.Sleep(50 * time.Millisecond)
	close(releaseFirstWave)

	select {
	case <-allAcked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for all 3 jobs to be acked")
	}
	cancel()
	<-loopDone
	srv.wg.Wait()

	if a3BeforeA1.Load() {
		t.Fatal("job 3 for printer A ran before job 1 finished")
	}
	acksMu.Lock()
	defer acksMu.Unlock()
	for _, tc := range []struct {
		id     int64
		jobID  uint32
		status string
	}{
		{1, 11, "printed"},
		{2, 22, "printed"},
		{3, 33, "printed"},
	} {
		got, ok := acks[tc.id]
		if !ok || got.Status != tc.status || got.SpoolerJobID != tc.jobID {
			t.Errorf("ack[%d] = %+v (ok=%v), want status=%s spooler_job_id=%d", tc.id, got, ok, tc.status, tc.jobID)
		}
	}
}

func TestHeartbeatRenewalAnd409PrePrintAbort(t *testing.T) {
	var (
		hbCount       atomic.Int32
		ackCalled     atomic.Bool
		printCalled   atomic.Bool
		pdfCtxAborted atomic.Bool
	)
	pdfStarted := make(chan struct{})

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkAuthHeaders(t, r, "tok-hb", "agent-hb")
		switch r.URL.Path {
		case "/api/v1/printagent/jobs/42/heartbeat":
			var req heartbeatRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode heartbeat: %v", err)
			}
			if req.Agent != "agent-hb" || req.LeaseSec != 30 {
				t.Errorf("unexpected heartbeat payload: %+v", req)
			}
			if hbCount.Add(1) == 1 {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusConflict)
		case "/api/v1/printagent/jobs/42/pdf":
			close(pdfStarted)
			<-r.Context().Done()
			pdfCtxAborted.Store(true)
		case "/api/v1/printagent/jobs/42/ack":
			ackCalled.Store(true)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	srv := newServer(sconfig{
		ServerURL:     ts.URL,
		Token:         "tok-hb",
		AgentName:     "agent-hb",
		LeaseSeconds:  30,
		SkipPreflight: true,
	}, &mockSpooler{})
	srv.client = newAgentClient(ts.URL, "tok-hb", "agent-hb")
	srv.heartbeatInterval = 25 * time.Millisecond
	srv.pdf = &mockPDFPrinter{fn: func(printer, docName string, pdf []byte) (uint32, int, error) {
		printCalled.Store(true)
		return 1, 1, nil
	}}

	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.handleClaimedJob(context.Background(), claimedJob{
			AttemptID: 42,
			JobID:     99,
			Printer:   `\\srv\p1`,
		})
	}()

	select {
	case <-pdfStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("PDF fetch did not start")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handleClaimedJob did not abort after 409 heartbeat")
	}

	if got := hbCount.Load(); got < 2 {
		t.Errorf("expected at least 2 heartbeats (200 then 409), got %d", got)
	}
	if !pdfCtxAborted.Load() {
		t.Error("expected PDF download request context to be canceled")
	}
	if printCalled.Load() {
		t.Error("printPDF must not be called when lease is lost pre-print")
	}
	if ackCalled.Load() {
		t.Error("ack must not be called when lease is lost pre-print")
	}
}

func TestSHA256MismatchAcksFailedWithoutPrinting(t *testing.T) {
	pdfBytes := []byte("%PDF-1.4 actual content")
	goodHash := sha256Hex(pdfBytes)
	badHash := strings.Repeat("0", 64)

	cases := []struct {
		name       string
		jobSHA     string
		headerSHA  string
		wantSubstr string
	}{
		{"job metadata mismatch", badHash, goodHash, "job metadata"},
		{"header mismatch", goodHash, badHash, "X-Content-SHA256"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var (
				gotAck      ackRequest
				ackCalled   atomic.Bool
				printCalled atomic.Bool
			)
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v1/printagent/jobs/7/pdf":
					w.Header().Set("X-Content-SHA256", strings.ToUpper(tc.headerSHA))
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(pdfBytes)
				case "/api/v1/printagent/jobs/7/ack":
					_ = json.NewDecoder(r.Body).Decode(&gotAck)
					ackCalled.Store(true)
					w.WriteHeader(http.StatusOK)
				case "/api/v1/printagent/jobs/7/heartbeat":
					w.WriteHeader(http.StatusOK)
				default:
					http.NotFound(w, r)
				}
			}))
			defer ts.Close()

			srv := newServer(sconfig{
				ServerURL:     ts.URL,
				Token:         "tok",
				AgentName:     "agent-sha",
				SkipPreflight: true,
			}, &mockSpooler{})
			srv.client = newAgentClient(ts.URL, "tok", "agent-sha")
			srv.pdf = &mockPDFPrinter{fn: func(string, string, []byte) (uint32, int, error) {
				printCalled.Store(true)
				return 1, 1, nil
			}}

			srv.handleClaimedJob(context.Background(), claimedJob{
				AttemptID: 7,
				JobID:     1,
				Printer:   `\\srv\p1`,
				SHA256:    strings.ToUpper(tc.jobSHA),
			})

			if printCalled.Load() {
				t.Fatal("printPDF must not be called on SHA-256 mismatch")
			}
			if !ackCalled.Load() {
				t.Fatal("expected failed ack")
			}
			if gotAck.Status != "failed" || !strings.Contains(gotAck.Error, tc.wantSubstr) {
				t.Fatalf("got ack %+v, want failed mentioning %q", gotAck, tc.wantSubstr)
			}
		})
	}
}

func TestAckRetryOn503AndStopOn4xx(t *testing.T) {
	t.Run("retry 503 then succeed", func(t *testing.T) {
		var attempts atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			checkAuthHeaders(t, r, "tok-ack", "agent-ack")
			if attempts.Add(1) <= 2 {
				http.Error(w, "temporary unavailable", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer ts.Close()

		c := newAgentClient(ts.URL, "tok-ack", "agent-ack")
		c.ackBackoffBase = 5 * time.Millisecond
		c.ackMaxAttempts = 5

		if err := c.ackJob(context.Background(), 12, ackRequest{Agent: "agent-ack", Status: "printed", PagesPrinted: 3}); err != nil {
			t.Fatalf("expected ack to succeed on retry, got %v", err)
		}
		if got := attempts.Load(); got != 3 {
			t.Fatalf("attempts=%d, want 3", got)
		}
	})

	t.Run("stop immediately on 409", func(t *testing.T) {
		var attempts atomic.Int32
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			http.Error(w, "lease lost", http.StatusConflict)
		}))
		defer ts.Close()

		c := newAgentClient(ts.URL, "tok-ack", "agent-ack")
		c.ackBackoffBase = 5 * time.Millisecond
		c.ackMaxAttempts = 5

		if err := c.ackJob(context.Background(), 13, ackRequest{Agent: "agent-ack", Status: "printed"}); err == nil {
			t.Fatal("expected error on 409")
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("attempts=%d, want 1 (no retry on 4xx)", got)
		}
	})
}

func TestPrinterInventoryPUTAndFallback(t *testing.T) {
	var (
		gotPayload printersRequest
		putCount   atomic.Int32
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkAuthHeaders(t, r, "tok-p", "agent-p")
		if r.Method != http.MethodPut || r.URL.Path != "/api/v1/printagent/printers" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		if err := json.NewDecoder(r.Body).Decode(&gotPayload); err != nil {
			t.Errorf("decode printers: %v", err)
		}
		putCount.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	sp := &mockSpooler{printers: []remotePrinter{
		{UNC: `\\srv\z`, Server: "srv", Share: "z"},
		{UNC: `\\srv\a`, Server: "srv", Share: "a"},
	}}
	srv := newServer(sconfig{ServerURL: ts.URL, Token: "tok-p", AgentName: "agent-p"}, sp)
	srv.client = newAgentClient(ts.URL, "tok-p", "agent-p")

	srv.syncPrinters(context.Background())
	if got := putCount.Load(); got != 1 {
		t.Fatalf("putCount=%d, want 1", got)
	}
	if gotPayload.Agent != "agent-p" || len(gotPayload.Printers) != 2 || gotPayload.Printers[0].UNC != `\\srv\a` {
		t.Fatalf("unexpected payload: %+v", gotPayload)
	}
	if idle := srv.idlePrinters(); len(idle) != 2 || idle[0] != `\\srv\a` || idle[1] != `\\srv\z` {
		t.Fatalf("knownPrinters=%v, want sorted UNCs", idle)
	}

	// Simulate RemotePrinters() error: prior knownPrinters must be preserved and PUT skipped.
	sp.mu.Lock()
	sp.listErr = errors.New("spooler offline")
	sp.mu.Unlock()
	srv.syncPrinters(context.Background())
	if got := putCount.Load(); got != 1 {
		t.Fatalf("putCount=%d after spooler error, want 1", got)
	}
	if idle := srv.idlePrinters(); len(idle) != 2 || idle[0] != `\\srv\a` || idle[1] != `\\srv\z` {
		t.Fatalf("knownPrinters=%v after error, want prior list preserved", idle)
	}
}

func TestAlertMonitorPostsJSON(t *testing.T) {
	var (
		mu     sync.Mutex
		alerts []printerAlert
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkAuthHeaders(t, r, "tok-al", "agent-al")
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/printagent/alerts" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		var a printerAlert
		if err := json.NewDecoder(r.Body).Decode(&a); err != nil {
			t.Errorf("decode alert: %v", err)
		}
		mu.Lock()
		alerts = append(alerts, a)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	sp := &alertSpooler{}
	srv := newServer(sconfig{
		ServerURL:         ts.URL,
		Token:             "tok-al",
		AgentName:         "agent-al",
		AlertGraceSeconds: 20,
	}, sp)
	srv.client = newAgentClient(ts.URL, "tok-al", "agent-al")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv.startAlerts(ctx, srv.client)

	const p = `\\srv\p1`
	t0 := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	srv.alerts.begin(p)
	sp.set(printerInfo{Status: printerPaperOut}, []jobInfo{{ID: 1, Status: jobPrinting}})
	srv.alerts.tick(t0)
	srv.alerts.tick(t0.Add(20 * time.Second))
	srv.alerts.end(p)
	sp.set(printerInfo{}, nil)
	srv.alerts.tick(t0.Add(30 * time.Second))

	mu.Lock()
	defer mu.Unlock()
	if len(alerts) != 2 {
		t.Fatalf("got %d alerts: %+v", len(alerts), alerts)
	}
	if !alerts[0].Open || alerts[0].Agent != "agent-al" || alerts[0].Printer != p ||
		alerts[0].Condition != "paper out" || alerts[0].WaitingJobs != 1 ||
		alerts[0].SinceSeconds != t0.Unix() || alerts[0].TimestampSeconds != t0.Add(20*time.Second).Unix() {
		t.Errorf("unexpected open alert: %+v", alerts[0])
	}
	if alerts[1].Open || alerts[1].Printer != p || alerts[1].TimestampSeconds != t0.Add(30*time.Second).Unix() {
		t.Errorf("unexpected close alert: %+v", alerts[1])
	}
}

func TestHandleClaimedJobWritesOptionalWorkdirCopy(t *testing.T) {
	pdfBytes := []byte("%PDF-1.4 debug copy")
	hash := sha256Hex(pdfBytes)
	var gotAck ackRequest

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/printagent/jobs/55/pdf":
			w.Header().Set("X-Content-SHA256", hash)
			_, _ = w.Write(pdfBytes)
		case "/api/v1/printagent/jobs/55/ack":
			_ = json.NewDecoder(r.Body).Decode(&gotAck)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer ts.Close()

	dir := t.TempDir()
	srv := newServer(sconfig{
		ServerURL:     ts.URL,
		Token:         "tok",
		AgentName:     "agent-w",
		Workdir:       dir,
		SkipPreflight: true,
	}, &mockSpooler{})
	srv.client = newAgentClient(ts.URL, "tok", "agent-w")
	srv.pdf = &mockPDFPrinter{fn: func(printer, docName string, pdf []byte) (uint32, int, error) {
		return 77, 4, nil
	}}

	srv.handleClaimedJob(context.Background(), claimedJob{
		AttemptID: 55,
		JobID:     88,
		Printer:   `\\srv\p1`,
		SHA256:    hash,
	})

	if gotAck.Status != "printed" || gotAck.SpoolerJobID != 77 {
		t.Fatalf("unexpected ack: %+v", gotAck)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || !strings.HasSuffix(entries[0].Name(), "-a-55.pdf") {
		t.Fatalf("expected single *-a-55.pdf debug copy, got %v", entries)
	}
	saved, err := os.ReadFile(filepath.Join(dir, entries[0].Name()))
	if err != nil || string(saved) != string(pdfBytes) {
		t.Fatalf("debug copy mismatch: %q, err=%v", saved, err)
	}
}

func TestDryRunServerEndToEnd(t *testing.T) {
	const (
		printer1 = `\\dryrun\room101`
		printer2 = `\\dryrun\room102`
		token    = "tok-dry"
		agentID  = "agent-dry"
	)
	pdfBytes := []byte("%PDF-1.4 dry run end-to-end payload")
	goodHash := sha256Hex(pdfBytes)
	badHash := strings.Repeat("f", 64)

	var (
		mu          sync.Mutex
		gotPrinters printersRequest
		putCount    int
		queue       = []claimedJob{
			{AttemptID: 101, JobID: 1001, Printer: printer1, SHA256: goodHash},
			{AttemptID: 102, JobID: 1002, Printer: printer2, SHA256: badHash},
		}
		acks = map[int64]ackRequest{}
	)
	var (
		firstClaimOnce sync.Once
		firstClaimDone = make(chan struct{})
		jobsReady      atomic.Bool
		sseNotified    atomic.Bool
		allAcked       = make(chan struct{})
		ackOnce        sync.Once
	)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		checkAuthHeaders(t, r, token, agentID)
		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/api/v1/printagent/printers":
			var req printersRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode printers: %v", err)
			}
			mu.Lock()
			gotPrinters = req
			putCount++
			mu.Unlock()
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/printagent/events":
			flusher, ok := w.(http.Flusher)
			if !ok {
				http.Error(w, "no flusher", http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			flusher.Flush()

			// Wait until startup claim returns 204 so we exercise SSE job_available wakeup.
			select {
			case <-firstClaimDone:
			case <-r.Context().Done():
				return
			}
			jobsReady.Store(true)
			sseNotified.Store(true)
			_, _ = fmt.Fprint(w, "event: job_available\ndata: {}\n\n")
			flusher.Flush()
			<-r.Context().Done()

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/printagent/jobs/claim":
			var req claimRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode claim: %v", err)
			}
			if req.Agent != agentID || req.LeaseSec != defaultLeaseSeconds {
				t.Errorf("unexpected claim metadata: %+v", req)
			}
			if !jobsReady.Load() {
				if len(req.Printers) != 2 || req.Printers[0] != printer1 || req.Printers[1] != printer2 {
					t.Errorf("initial claim printers = %v, want [%s %s]", req.Printers, printer1, printer2)
				}
				firstClaimOnce.Do(func() { close(firstClaimDone) })
				w.WriteHeader(http.StatusNoContent)
				return
			}
			allowed := make(map[string]bool, len(req.Printers))
			for _, p := range req.Printers {
				allowed[p] = true
			}
			mu.Lock()
			idx := -1
			for i, j := range queue {
				if allowed[j.Printer] {
					idx = i
					break
				}
			}
			if idx < 0 {
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
				return
			}
			job := queue[idx]
			queue = append(queue[:idx], queue[idx+1:]...)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(job)

		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/pdf"):
			w.Header().Set("X-Content-SHA256", goodHash)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(pdfBytes)

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/heartbeat"):
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/ack"):
			var id int64
			_, _ = fmt.Sscanf(r.URL.Path, "/api/v1/printagent/jobs/%d/ack", &id)
			var req ackRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode ack: %v", err)
			}
			mu.Lock()
			acks[id] = req
			done := len(acks) == 2
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			if done {
				ackOnce.Do(func() { close(allAcked) })
			}

		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	workDir := t.TempDir()
	sp := newDryRunSpooler(" " + printer2 + " , , " + printer1 + " ")
	srv := newServer(sconfig{
		ServerURL:           ts.URL,
		Token:               token,
		AgentName:           agentID,
		Workdir:             workDir,
		PollIntervalSeconds: 60,
	}, sp)
	srv.dryRun = true
	srv.client = newAgentClient(ts.URL, token, agentID)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		srv.run(ctx)
	}()

	select {
	case <-allAcked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for dry-run jobs to be acked")
	}
	cancel()
	select {
	case <-runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("server.run did not exit after cancel")
	}

	if !sseNotified.Load() {
		t.Error("expected SSE job_available event to be sent")
	}
	mu.Lock()
	defer mu.Unlock()
	if putCount != 1 {
		t.Fatalf("PUT /printers count = %d, want 1", putCount)
	}
	if gotPrinters.Agent != agentID || len(gotPrinters.Printers) != 2 ||
		gotPrinters.Printers[0] != (remotePrinterPayload{UNC: printer1, Server: "dryrun", Share: "room101"}) ||
		gotPrinters.Printers[1] != (remotePrinterPayload{UNC: printer2, Server: "dryrun", Share: "room102"}) {
		t.Fatalf("unexpected PUT /printers payload: %+v", gotPrinters)
	}
	ackOK := acks[101]
	if ackOK.Agent != agentID || ackOK.Status != "printed" || ackOK.Detail != "dry run" || ackOK.Error != "" || ackOK.SpoolerJobID != 0 {
		t.Errorf("ack[101] = %+v, want status=printed detail=%q", ackOK, "dry run")
	}
	ackBad := acks[102]
	if ackBad.Agent != agentID || ackBad.Status != "failed" || !strings.Contains(ackBad.Error, "sha256 mismatch") {
		t.Errorf("ack[102] = %+v, want status=failed with sha256 mismatch", ackBad)
	}

	entries, err := os.ReadDir(workDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || !strings.HasSuffix(entries[0].Name(), "-a-101.pdf") {
		t.Fatalf("expected only valid attempt *-a-101.pdf in Workdir, got %v", entries)
	}
	saved, err := os.ReadFile(filepath.Join(workDir, entries[0].Name()))
	if err != nil || string(saved) != string(pdfBytes) {
		t.Fatalf("Workdir PDF mismatch: %q, err=%v", saved, err)
	}
}
