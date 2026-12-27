package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/BurntSushi/toml"
	log "github.com/sirupsen/logrus"
)

type server struct {
	sconfig
	spool  spooler
	client *agentClient
	dryRun bool

	// alerts is nil until startAlerts is called (and in tests).
	alerts *alertMonitor

	pdfOnce sync.Once
	pdf     pdfPrinter
	pdfErr  error

	printersMu    sync.Mutex
	knownPrinters []string
	busyPrinters  map[string]bool

	wakeCh        chan struct{}
	printerDoneCh chan struct{}
	wg            sync.WaitGroup

	// heartbeatInterval overrides leaseDuration()/3 when > 0 (for tests).
	heartbeatInterval time.Duration
}

const (
	defaultJobTimeout          = 300 * time.Second
	defaultLeaseSeconds        = 60
	defaultPollIntervalSeconds = 15
	pollInterval               = 500 * time.Millisecond
)

func newServer(cfg sconfig, sp spooler) *server {
	return &server{
		sconfig:       cfg,
		spool:         sp,
		busyPrinters:  make(map[string]bool),
		wakeCh:        make(chan struct{}, 1),
		printerDoneCh: make(chan struct{}, 1),
	}
}

// printResult is what print learned about a job that was printed.
type printResult struct {
	JobID        uint32
	PagesPrinted int64
	Detail       string
}

// print sends a job to the printer and follows the resulting spooler job.
// submit does the sending. It returns the spooler job id if it knows it, or 0
// when the job has to be found in the queue by its document name. A non-nil
// error means the job is known not to have been printed.
func (s *server) print(printerName, docName string, submit func() (uint32, error)) (printResult, error) {
	if !s.SkipPreflight {
		pi, err := s.spool.Printer(printerName)
		if err != nil {
			return printResult{}, err
		}
		log.Infof("Printer %q: driver %q, status: %s", printerName, pi.Driver, describeBits(pi.Status, printerBits))
		if problem := printerProblem(pi); problem != "" {
			return printResult{}, fmt.Errorf("not sending job to %q: %s", printerName, problem)
		}
	}

	s.alerts.begin(printerName)
	defer s.alerts.end(printerName)

	baseline, err := s.spool.Jobs(printerName)
	if err != nil {
		return printResult{}, err
	}
	timeout := defaultJobTimeout
	if s.JobTimeoutSeconds > 0 {
		timeout = time.Duration(s.JobTimeoutSeconds) * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	// Until submit returns, we don't know whether it will tell us the job id,
	// so look for the job by name in the meantime.
	var submitted atomic.Bool
	watcher := newJobWatcher(baseline, docName)
	result := make(chan jobOutcome, 1)
	go func() {
		result <- watchJob(ctx, s.spool, printerName, watcher, &submitted, pollInterval)
	}()

	id, err := submit()
	if err != nil {
		cancel()
		<-result
		return printResult{JobID: id}, err
	}
	if id != 0 {
		watcher.know(id, docName)
	}
	submitted.Store(true)

	out := <-result
	if !out.Printed {
		return printResult{JobID: out.JobID}, fmt.Errorf("%s", out.Message)
	}
	log.Infof("Spooler job %d finished, %d pages printed", out.JobID, out.PagesPrinted)
	return printResult{
		JobID:        out.JobID,
		PagesPrinted: int64(out.PagesPrinted),
		Detail:       fmt.Sprintf("spooler job %d finished", out.JobID),
	}, nil
}

// printPDF renders a PDF through the printer driver with PDFium. The spooler
// tells us the job id.
func (s *server) printPDF(printerName, sourceName string, pdf []byte) (printResult, error) {
	pp, err := s.pdfPrinter()
	if err != nil {
		return printResult{}, err
	}
	return s.print(printerName, sourceName, func() (uint32, error) {
		id, pages, err := pp.Print(printerName, sourceName, pdf)
		log.Infof("Sent %d pages to %q as spooler job %d", pages, printerName, id)
		return id, err
	})
}

func (s *server) pdfPrinter() (pdfPrinter, error) {
	s.pdfOnce.Do(func() {
		if s.pdf != nil {
			return
		}
		dll := s.Pdfium
		if dll == "" {
			dll = "pdfium.dll"
		}
		s.pdf, s.pdfErr = newPDFPrinter(dll, s.PdfRasterDPI, s.PdfRasterMono)
	})
	return s.pdf, s.pdfErr
}

func (s *server) idlePrinters() []string {
	s.printersMu.Lock()
	defer s.printersMu.Unlock()
	idle := make([]string, 0, len(s.knownPrinters))
	for _, p := range s.knownPrinters {
		if !s.busyPrinters[p] {
			idle = append(idle, p)
		}
	}
	return idle
}

func (s *server) tryMarkBusy(printer string) bool {
	s.printersMu.Lock()
	defer s.printersMu.Unlock()
	if s.busyPrinters == nil {
		s.busyPrinters = make(map[string]bool)
	}
	if s.busyPrinters[printer] {
		return false
	}
	s.busyPrinters[printer] = true
	return true
}

func (s *server) markIdle(printer string) {
	s.printersMu.Lock()
	delete(s.busyPrinters, printer)
	s.printersMu.Unlock()
	signalChan(s.printerDoneCh)
}

func removeString(list []string, target string) []string {
	for i, s := range list {
		if s == target {
			return append(list[:i], list[i+1:]...)
		}
	}
	return list
}

func (s *server) drainClaims(ctx context.Context) {
	leaseSec := s.leaseSeconds()
	idle := s.idlePrinters()
	for len(idle) > 0 {
		if ctx.Err() != nil {
			return
		}
		job, ok, err := s.client.claimJob(ctx, idle, leaseSec)
		if err != nil {
			if ctx.Err() == nil {
				log.Warnf("Claim failed: %v", err)
			}
			return
		}
		if !ok {
			return
		}
		if job.Printer == "" {
			log.Warnf("Claimed attempt %d with empty printer name", job.AttemptID)
			return
		}
		if !s.tryMarkBusy(job.Printer) {
			log.Errorf("Server returned busy printer %q for attempt %d; stopping drain", job.Printer, job.AttemptID)
			return
		}
		idle = removeString(idle, job.Printer)
		s.wg.Add(1)
		go func(j claimedJob) {
			defer s.wg.Done()
			defer s.markIdle(j.Printer)
			s.handleClaimedJob(ctx, j)
		}(*job)
	}
}

func (s *server) runClaimLoop(ctx context.Context) {
	ticker := time.NewTicker(s.pollInterval())
	defer ticker.Stop()
	// Attempt an immediate drain at startup once knownPrinters is populated.
	s.drainClaims(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.wakeCh:
			s.drainClaims(ctx)
		case <-s.printerDoneCh:
			s.drainClaims(ctx)
		case <-ticker.C:
			s.drainClaims(ctx)
		}
	}
}

func (s *server) hbInterval() time.Duration {
	if s.heartbeatInterval > 0 {
		return s.heartbeatInterval
	}
	return time.Duration(s.leaseSeconds()) * time.Second / 3
}

func (s *server) handleClaimedJob(ctx context.Context, job claimedJob) {
	leaseSec := s.leaseSeconds()
	jobCtx, cancelJob := context.WithCancel(ctx)
	defer cancelJob()

	var (
		stateMu      sync.Mutex
		printStarted bool
		leaseLost    bool
	)

	hbCtx, cancelHB := context.WithCancel(ctx)
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		ticker := time.NewTicker(s.hbInterval())
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				err := s.client.heartbeat(hbCtx, job.AttemptID, leaseSec)
				if errors.Is(err, errLeaseLost) {
					stateMu.Lock()
					leaseLost = true
					prePrint := !printStarted
					stateMu.Unlock()
					if prePrint {
						log.Warnf("Attempt %d: lease lost before print started, aborting", job.AttemptID)
						cancelJob()
					} else {
						log.Warnf("Attempt %d: lease lost while printing", job.AttemptID)
					}
					return
				}
				if err != nil && hbCtx.Err() == nil {
					log.Warnf("Attempt %d: heartbeat failed: %v", job.AttemptID, err)
				}
			}
		}
	}()
	stopHB := func() {
		cancelHB()
		<-hbDone
	}
	defer stopHB()

	pdf, headerSHA, err := s.client.fetchPDF(jobCtx, job.AttemptID)
	if err != nil {
		if errors.Is(err, errLeaseLost) || jobCtx.Err() != nil {
			log.Warnf("Attempt %d: PDF fetch aborted: %v", job.AttemptID, err)
			return
		}
		log.Errorf("Attempt %d: PDF fetch failed: %v", job.AttemptID, err)
		stopHB()
		if ackErr := s.client.ackJob(context.WithoutCancel(ctx), job.AttemptID, ackRequest{
			Agent:  s.agentName(),
			Status: "failed",
			Error:  fmt.Sprintf("fetch pdf: %v", err),
		}); ackErr != nil {
			log.Errorf("Attempt %d: failed to ack fetch error: %v", job.AttemptID, ackErr)
		}
		return
	}

	if err := verifyPDFSHA256(pdf, job.SHA256, headerSHA); err != nil {
		log.Errorf("Attempt %d: %v", job.AttemptID, err)
		stopHB()
		if ackErr := s.client.ackJob(context.WithoutCancel(ctx), job.AttemptID, ackRequest{
			Agent:  s.agentName(),
			Status: "failed",
			Error:  err.Error(),
		}); ackErr != nil {
			log.Errorf("Attempt %d: failed to ack checksum mismatch: %v", job.AttemptID, ackErr)
		}
		return
	}

	sourceName := fmt.Sprintf("%s-a-%d.pdf", time.Now().Format("2006-01-02T15-04-05"), job.AttemptID)
	if s.Workdir != "" {
		sourceFullName := filepath.Join(s.Workdir, sourceName)
		if err := os.WriteFile(sourceFullName, pdf, 0o644); err != nil {
			log.Warnf("Attempt %d: can't write debug PDF copy %q: %v", job.AttemptID, sourceFullName, err)
		}
	}

	stateMu.Lock()
	if leaseLost || jobCtx.Err() != nil {
		stateMu.Unlock()
		log.Warnf("Attempt %d: aborted before print (lease lost or shutdown)", job.AttemptID)
		return
	}
	printStarted = true
	stateMu.Unlock()

	log.Infof("Sending attempt %d (job %d, %d bytes) to printer %s", job.AttemptID, job.JobID, len(pdf), job.Printer)
	var res printResult
	var printErr error
	if s.dryRun {
		log.Infof("Would print %q (%d bytes) on %q", sourceName, len(pdf), job.Printer)
		res.Detail = "dry run"
	} else {
		res, printErr = s.printPDF(job.Printer, sourceName, pdf)
	}

	ack := ackRequest{
		Agent:        s.agentName(),
		Status:       "printed",
		PagesPrinted: res.PagesPrinted,
		SpoolerJobID: res.JobID,
		Detail:       res.Detail,
	}
	if printErr != nil {
		log.Errorf("Attempt %d: error printing: %v", job.AttemptID, printErr)
		ack.Status = "failed"
		ack.Error = printErr.Error()
	}

	stopHB()
	if ackErr := s.client.ackJob(context.WithoutCancel(ctx), job.AttemptID, ack); ackErr != nil {
		log.Errorf("Attempt %d: ack failed: %v", job.AttemptID, ackErr)
	}
}

func (s *server) run(ctx context.Context) {
	s.startAlerts(ctx, s.client)
	s.syncPrinters(ctx)
	go s.publishPrinters(ctx)
	go s.client.runSSE(ctx, s.wakeCh)
	s.runClaimLoop(ctx)
	log.Info("Shutting down; waiting for in-flight print jobs to finish")
	s.wg.Wait()
}

type sconfig struct {
	// ServerURL is the base URL of the contest web server (required).
	ServerURL string
	// Token is the Bearer token used on every agent HTTP request (required).
	Token string
	// LeaseSeconds is how long a claimed job lease lasts. Default 60.
	LeaseSeconds int
	// PollIntervalSeconds is how often to fall back to polling for jobs. Default 15.
	PollIntervalSeconds int

	// Workdir, if set, receives a debug copy (<timestamp>-a-<attempt_id>.pdf) of each PDF.
	Workdir string
	// Pdfium is the path to pdfium.dll, used for PDF jobs. A relative path
	// is looked up next to the executable. Default pdfium.dll.
	Pdfium string
	// PdfRasterDPI, if above 0, makes the agent render every PDF page into a
	// bitmap of this resolution (not finer than the printer) and send that as
	// an image, instead of letting PDFium draw on the printer. For drivers that
	// crash on the drawing. 300 is a good value. Default 0.
	PdfRasterDPI int
	// PdfRasterMono sends the bitmaps as 1 bit images that the agent dithers
	// itself, even to printers that don't say they are black and white.
	// Printers that say they have 1 bit per pixel always get them.
	PdfRasterMono bool

	// JobTimeoutSeconds is how long to wait for a job to leave the print
	// queue. Default 300.
	JobTimeoutSeconds int
	// SkipPreflight disables the check of the printer status before printing.
	SkipPreflight bool

	// AgentName tells this agent from others in the printer list and requests
	// sent to the web application. Default is the host name.
	AgentName string
	// PrintersIntervalSeconds is how often the list of remote printers is sent. Default 300.
	PrintersIntervalSeconds int
	// AlertGraceSeconds is how long a printer has to be unable to print
	// before anyone is told. Default 20.
	AlertGraceSeconds int
}

func (s *sconfig) validate() error {
	s.ServerURL = strings.TrimRight(strings.TrimSpace(s.ServerURL), "/")
	if s.ServerURL == "" {
		return errors.New("serverurl is required")
	}
	u, err := url.Parse(s.ServerURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid serverurl %q: must be an http or https URL", s.ServerURL)
	}
	s.Token = strings.TrimSpace(s.Token)
	if s.Token == "" {
		return errors.New("token is required")
	}
	return nil
}

func (s *sconfig) leaseSeconds() int {
	if s.LeaseSeconds > 0 {
		return s.LeaseSeconds
	}
	return defaultLeaseSeconds
}

func (s *sconfig) pollInterval() time.Duration {
	if s.PollIntervalSeconds > 0 {
		return time.Duration(s.PollIntervalSeconds) * time.Second
	}
	return defaultPollIntervalSeconds * time.Second
}

var (
	configFile     = flag.String("config", "config.toml", "Config file")
	dryRun         = flag.Bool("dry_run", false, "dry run")
	dryRunPrinters = flag.String("dry_run_printers", "", "comma-separated list of printer UNC/names to mock (requires -dry_run)")
	listOnly       = flag.Bool("list_printers", false, "print the remote printers this agent would report, and exit")
)

func main() {
	flag.Parse()
	if *dryRunPrinters != "" && !*dryRun {
		log.Fatal("-dry_run_printers requires -dry_run")
	}
	var cfg sconfig
	if _, err := toml.DecodeFile(*configFile, &cfg); err != nil {
		log.Fatal(err)
	}

	sp := newSpooler()
	if *dryRunPrinters != "" {
		sp = newDryRunSpooler(*dryRunPrinters)
	}
	srv := newServer(cfg, sp)
	srv.dryRun = *dryRun

	if *listOnly {
		printers, err := srv.spool.RemotePrinters()
		if err != nil {
			log.Fatal(err)
		}
		for _, p := range printerList(srv.agentName(), printers).Printers {
			fmt.Println(p.UNC)
		}
		return
	}

	if err := srv.sconfig.validate(); err != nil {
		log.Fatal(err)
	}
	srv.client = newAgentClient(srv.ServerURL, srv.Token, srv.agentName())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv.run(ctx)
}
