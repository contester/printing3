package main

import (
	"context"
	"os"
	"sort"
	"time"

	log "github.com/sirupsen/logrus"
)

const defaultPrintersInterval = 5 * time.Minute

// printerList builds the JSON payload telling the web application which
// remote printers this agent can print to, sorted by UNC.
func printerList(agent string, printers []remotePrinter) printersRequest {
	sorted := append([]remotePrinter(nil), printers...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].UNC < sorted[j].UNC })
	items := make([]remotePrinterPayload, 0, len(sorted))
	for _, p := range sorted {
		items = append(items, remotePrinterPayload{UNC: p.UNC, Server: p.Server, Share: p.Share})
	}
	return printersRequest{Agent: agent, Printers: items}
}

func (s *server) agentName() string {
	if s.AgentName != "" {
		return s.AgentName
	}
	h, err := os.Hostname()
	if err != nil {
		return "printagent"
	}
	return h
}

func (s *server) printersInterval() time.Duration {
	if s.PrintersIntervalSeconds > 0 {
		return time.Duration(s.PrintersIntervalSeconds) * time.Second
	}
	return defaultPrintersInterval
}

// syncPrinters refreshes knownPrinters from the spooler and sends the list to
// the web server. On RemotePrinters() error, it logs a warning and keeps the
// previous knownPrinters list.
func (s *server) syncPrinters(ctx context.Context) {
	printers, err := s.spool.RemotePrinters()
	if err != nil {
		log.Warnf("Can't list remote printers: %v", err)
		return
	}
	payload := printerList(s.agentName(), printers)
	uncs := make([]string, 0, len(payload.Printers))
	for _, p := range payload.Printers {
		uncs = append(uncs, p.UNC)
	}
	s.printersMu.Lock()
	s.knownPrinters = uncs
	s.printersMu.Unlock()
	if len(uncs) > 0 {
		signalChan(s.wakeCh)
	}

	if err := s.client.putPrinters(ctx, payload); err != nil {
		if ctx.Err() == nil {
			log.Errorf("Can't send printer list: %v", err)
		}
		return
	}
	log.Infof("Sent list of %d remote printers", len(payload.Printers))
}

// publishPrinters periodically refreshes and sends the printer list until ctx ends.
// Call syncPrinters once before launching this goroutine for immediate startup sync.
func (s *server) publishPrinters(ctx context.Context) {
	t := time.NewTicker(s.printersInterval())
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.syncPrinters(ctx)
		}
	}
}
