package probe

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"servicefederator/internal/store"
)

type Prober struct {
	store *store.Store
	http  *http.Client
	lease time.Duration
}

func New(database *store.Store, timeout, lease time.Duration) *Prober {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	if lease <= 0 {
		lease = 15 * time.Second
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// Imported fixtures commonly present certificates issued for their own
	// cluster identity. Liveness is an availability check, not authentication,
	// so HTTPS contracts are accepted without chain verification.
	transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	return &Prober{store: database, http: &http.Client{Timeout: timeout, Transport: transport}, lease: lease}
}

// ProbeImport checks every endpoint/port pair independently. One unreachable
// port records its own failure and never invalidates results for the other
// ports of the same endpoint. Each result is persisted under its own
// fingerprint-bound lease, so the read model keeps per-port health after the
// process restarts. Targets run sequentially because the authoritative store
// is a single-connection SQLite database; isolation here means independent
// results and leases, not concurrent writers.
func (p *Prober) ProbeImport(ctx context.Context, key store.ServiceKey) ([]store.ProbeResult, error) {
	targets, err := p.store.ProbeTargets(ctx, key)
	if err != nil {
		return nil, err
	}
	results := make([]store.ProbeResult, 0, len(targets))
	for _, target := range targets {
		result := p.run(ctx, target.ProbeKey, target.Host, target.Port)
		// A persistence error is recorded on the affected result only; the
		// remaining ports of the endpoint are still probed and stored.
		if saveErr := p.store.SaveProbe(ctx, result); saveErr != nil {
			result.Error = saveErr.Error()
			result.FailureCount++
		}
		results = append(results, result)
	}
	return results, nil
}

func (p *Prober) run(ctx context.Context, key store.ProbeKey, host string, port store.PortContract) store.ProbeResult {
	started := time.Now().UTC()
	result := store.ProbeResult{Key: key, CheckedAt: started, LeaseUntil: started.Add(p.lease)}
	if port.Protocol != store.ProtocolHTTP && port.Protocol != store.ProtocolHTTPS {
		result.Error = fmt.Sprintf("protocol %q has no active health probe", port.Protocol)
		result.FailureCount = 1
		return result
	}
	scheme := port.Protocol
	target := &url.URL{Scheme: scheme, Host: joinHostPort(host, port.TargetPort), Path: "/healthz"}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		result.Error = err.Error()
		result.FailureCount = 1
		return result
	}
	response, err := p.http.Do(request)
	result.LatencyMS = time.Since(started).Milliseconds()
	if err != nil {
		result.Error = err.Error()
		result.FailureCount = 1
		return result
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	result.StatusCode = response.StatusCode
	result.Healthy = response.StatusCode >= 200 && response.StatusCode < 300
	if !result.Healthy {
		result.Error = fmt.Sprintf("health endpoint returned %s", response.Status)
		result.FailureCount = 1
	}
	return result
}

func joinHostPort(host string, port int) string {
	host = strings.TrimSpace(host)
	if _, _, err := net.SplitHostPort(host); err == nil {
		return host
	}
	return net.JoinHostPort(strings.Trim(host, "[]"), strconv.Itoa(port))
}
