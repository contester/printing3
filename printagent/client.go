package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	defaultHTTPTimeout    = 30 * time.Second
	defaultPDFTimeout     = 120 * time.Second
	defaultSSEHeaderWait  = 30 * time.Second
	defaultSSEIdleTimeout = 90 * time.Second
	defaultSSEBackoffMin  = 1 * time.Second
	defaultSSEBackoffMax  = 30 * time.Second
	defaultAckMaxAttempts = 5
	defaultAckBackoffBase = 500 * time.Millisecond
)

var errLeaseLost = errors.New("job lease lost (409 Conflict)")

type remotePrinterPayload struct {
	UNC    string `json:"unc"`
	Server string `json:"server"`
	Share  string `json:"share"`
}

type printersRequest struct {
	Agent    string                 `json:"agent"`
	Printers []remotePrinterPayload `json:"printers"`
}

type claimRequest struct {
	Agent    string   `json:"agent"`
	Printers []string `json:"printers"`
	LeaseSec int      `json:"lease_sec"`
}

type claimedJob struct {
	AttemptID int64  `json:"attempt_id"`
	JobID     int64  `json:"job_id"`
	RenderID  int64  `json:"render_id"`
	Printer   string `json:"printer"`
	Filename  string `json:"filename"`
	Pages     int    `json:"pages"`
	SHA256    string `json:"sha256"`
}

type heartbeatRequest struct {
	Agent    string `json:"agent"`
	LeaseSec int    `json:"lease_sec"`
}

type ackRequest struct {
	Agent        string `json:"agent"`
	Status       string `json:"status"`
	PagesPrinted int64  `json:"pages_printed"`
	SpoolerJobID uint32 `json:"spooler_job_id"`
	Detail       string `json:"detail"`
	Error        string `json:"error"`
}

type printerAlert struct {
	Agent            string `json:"agent"`
	Printer          string `json:"printer"`
	Open             bool   `json:"open"`
	Condition        string `json:"condition"`
	WaitingJobs      uint32 `json:"waiting_jobs"`
	SinceSeconds     int64  `json:"since_seconds"`
	TimestampSeconds int64  `json:"timestamp_seconds"`
}

type agentClient struct {
	baseURL    string
	token      string
	agent      string
	httpClient *http.Client
	pdfClient  *http.Client
	sseClient  *http.Client

	sseIdleTimeout time.Duration
	sseBackoffMin  time.Duration
	sseBackoffMax  time.Duration
	ackMaxAttempts int
	ackBackoffBase time.Duration
}

func newAgentClient(baseURL, token, agent string) *agentClient {
	var sseTransport *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		sseTransport = base.Clone()
	} else {
		sseTransport = &http.Transport{}
	}
	sseTransport.ResponseHeaderTimeout = defaultSSEHeaderWait

	return &agentClient{
		baseURL:        strings.TrimRight(baseURL, "/"),
		token:          token,
		agent:          agent,
		httpClient:     &http.Client{Timeout: defaultHTTPTimeout},
		pdfClient:      &http.Client{Timeout: defaultPDFTimeout},
		sseClient:      &http.Client{Transport: sseTransport}, // no overall timeout for SSE
		sseIdleTimeout: defaultSSEIdleTimeout,
		sseBackoffMin:  defaultSSEBackoffMin,
		sseBackoffMax:  defaultSSEBackoffMax,
		ackMaxAttempts: defaultAckMaxAttempts,
		ackBackoffBase: defaultAckBackoffBase,
	}
}

func (c *agentClient) newRequest(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("X-Agent-ID", c.agent)
	return req, nil
}

func (c *agentClient) newJSONRequest(ctx context.Context, method, path string, payload any) (*http.Request, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	req, err := c.newRequest(ctx, method, path, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	return req, nil
}

func readSnippet(r io.Reader) string {
	b, _ := io.ReadAll(io.LimitReader(r, 512))
	return strings.TrimSpace(string(b))
}

func drainAndClose(body io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, 4096))
	_ = body.Close()
}

func signalChan(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (c *agentClient) putPrinters(ctx context.Context, payload printersRequest) error {
	req, err := c.newJSONRequest(ctx, http.MethodPut, "/api/v1/printagent/printers", payload)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("PUT printers returned HTTP %d: %s", resp.StatusCode, readSnippet(resp.Body))
	}
	return nil
}

func (c *agentClient) claimJob(ctx context.Context, printers []string, leaseSec int) (*claimedJob, bool, error) {
	req, err := c.newJSONRequest(ctx, http.MethodPost, "/api/v1/printagent/jobs/claim", claimRequest{
		Agent:    c.agent,
		Printers: printers,
		LeaseSec: leaseSec,
	})
	if err != nil {
		return nil, false, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer drainAndClose(resp.Body)
	switch resp.StatusCode {
	case http.StatusNoContent:
		return nil, false, nil
	case http.StatusOK:
		var job claimedJob
		if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
			return nil, false, fmt.Errorf("decode claimed job: %w", err)
		}
		return &job, true, nil
	default:
		return nil, false, fmt.Errorf("claim returned HTTP %d: %s", resp.StatusCode, readSnippet(resp.Body))
	}
}

func (c *agentClient) heartbeat(ctx context.Context, attemptID int64, leaseSec int) error {
	path := fmt.Sprintf("/api/v1/printagent/jobs/%d/heartbeat", attemptID)
	req, err := c.newJSONRequest(ctx, http.MethodPost, path, heartbeatRequest{
		Agent:    c.agent,
		LeaseSec: leaseSec,
	})
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode == http.StatusConflict {
		return errLeaseLost
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("heartbeat returned HTTP %d: %s", resp.StatusCode, readSnippet(resp.Body))
	}
	return nil
}

func (c *agentClient) fetchPDF(ctx context.Context, attemptID int64) ([]byte, string, error) {
	path := fmt.Sprintf("/api/v1/printagent/jobs/%d/pdf", attemptID)
	req, err := c.newRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, "", err
	}
	resp, err := c.pdfClient.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode == http.StatusConflict {
		return nil, "", errLeaseLost
	}
	if resp.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("HTTP %d: %s", resp.StatusCode, readSnippet(resp.Body))
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", err
	}
	return data, resp.Header.Get("X-Content-SHA256"), nil
}

func verifyPDFSHA256(data []byte, expectedJob, expectedHeader string) error {
	sum := sha256.Sum256(data)
	actual := hex.EncodeToString(sum[:])
	if want := strings.ToLower(strings.TrimSpace(expectedJob)); want != "" && want != actual {
		return fmt.Errorf("sha256 mismatch against job metadata: expected %s, got %s", want, actual)
	}
	if want := strings.ToLower(strings.TrimSpace(expectedHeader)); want != "" && want != actual {
		return fmt.Errorf("sha256 mismatch against X-Content-SHA256 header: expected %s, got %s", want, actual)
	}
	return nil
}

// ackJob posts the terminal attempt status, retrying transient 5xx and network
// errors with exponential backoff and stopping immediately on 4xx responses.
func (c *agentClient) ackJob(ctx context.Context, attemptID int64, ack ackRequest) error {
	path := fmt.Sprintf("/api/v1/printagent/jobs/%d/ack", attemptID)
	maxAttempts := c.ackMaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultAckMaxAttempts
	}
	base := c.ackBackoffBase
	if base <= 0 {
		base = defaultAckBackoffBase
	}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		req, err := c.newJSONRequest(ctx, http.MethodPost, path, ack)
		if err != nil {
			return err
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			lastErr = err
		} else {
			status := resp.StatusCode
			snippet := ""
			if status < 200 || status >= 300 {
				snippet = readSnippet(resp.Body)
			}
			drainAndClose(resp.Body)
			if status >= 200 && status < 300 {
				return nil
			}
			lastErr = fmt.Errorf("ack returned HTTP %d: %s", status, snippet)
			// Stop immediately on 4xx (e.g., 409 Conflict or 404 Not Found) and other non-5xx codes.
			if status < 500 {
				return lastErr
			}
		}
		if attempt < maxAttempts {
			delay := base << (attempt - 1)
			log.Warnf("Attempt %d: %v; retrying ack in %v (%d/%d)", attemptID, lastErr, delay, attempt, maxAttempts)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return lastErr
}

func (c *agentClient) sendAlert(ctx context.Context, a *printerAlert) error {
	req, err := c.newJSONRequest(ctx, http.MethodPost, "/api/v1/printagent/alerts", a)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("POST alert returned HTTP %d: %s", resp.StatusCode, readSnippet(resp.Body))
	}
	return nil
}

// runSSE connects to /api/v1/printagent/events and signals wakeCh on every
// successful connect/reconnect and whenever an "event: job_available" frame arrives.
// It uses an idle watchdog reset by any incoming line and exponential backoff
// from sseBackoffMin to sseBackoffMax.
func (c *agentClient) runSSE(ctx context.Context, wakeCh chan<- struct{}) {
	minBackoff := c.sseBackoffMin
	if minBackoff <= 0 {
		minBackoff = defaultSSEBackoffMin
	}
	maxBackoff := c.sseBackoffMax
	if maxBackoff < minBackoff {
		maxBackoff = max(defaultSSEBackoffMax, minBackoff)
	}
	backoff := minBackoff

	for ctx.Err() == nil {
		started := time.Now()
		connected, err := c.streamSSE(ctx, wakeCh)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			log.Warnf("SSE disconnected: %v", err)
		} else {
			log.Warn("SSE stream ended by server")
		}
		healthy := connected && time.Since(started) >= minBackoff
		if healthy {
			backoff = minBackoff
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if !healthy {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

func (c *agentClient) streamSSE(ctx context.Context, wakeCh chan<- struct{}) (bool, error) {
	idleTimeout := c.sseIdleTimeout
	if idleTimeout <= 0 {
		idleTimeout = defaultSSEIdleTimeout
	}
	connCtx, cancelConn := context.WithCancel(ctx)
	defer cancelConn()

	req, err := c.newRequest(connCtx, http.MethodGet, "/api/v1/printagent/events", nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")

	resp, err := c.sseClient.Do(req)
	if err != nil {
		return false, err
	}
	defer drainAndClose(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("HTTP %d: %s", resp.StatusCode, readSnippet(resp.Body))
	}

	log.Info("SSE connected")
	signalChan(wakeCh)

	watchdog := time.AfterFunc(idleTimeout, cancelConn)
	defer watchdog.Stop()

	reader := bufio.NewReader(resp.Body)
	eventType := ""
	for {
		rawLine, readErr := reader.ReadString('\n')
		if len(rawLine) > 0 || readErr == nil {
			watchdog.Reset(idleTimeout)
			line := strings.TrimRight(rawLine, "\r\n")
			switch {
			case line == "":
				if eventType == "job_available" {
					signalChan(wakeCh)
				}
				eventType = ""
			case strings.HasPrefix(line, "event:"):
				eventType = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return true, nil
			}
			if connCtx.Err() != nil && ctx.Err() == nil {
				return true, fmt.Errorf("idle timeout after %v", idleTimeout)
			}
			return true, readErr
		}
	}
}
