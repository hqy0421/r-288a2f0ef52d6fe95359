package audit_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"servicefederator/internal/audit"
	"servicefederator/internal/store"
)

func TestAuditDistinguishesLiveSupersededAndOrphanProbes(t *testing.T) {
	ctx := context.Background()
	database, err := store.Open(ctx, filepath.Join(t.TempDir(), "consumer.db"), "consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if _, err := database.PutPeer(ctx, store.Cluster{ID: "east", BaseURL: "http://east:8080"}); err != nil {
		t.Fatal(err)
	}
	httpsPort := store.PortContract{Name: "https", Protocol: store.ProtocolHTTPS, Port: 443, TargetPort: 18443}
	adminV1 := store.PortContract{Name: "admin", Protocol: store.ProtocolHTTP, Port: 9090, TargetPort: 19090}
	record := store.ExportRecord{ID: "east:catalog:1", SourceCluster: "east", ServiceUID: "catalog-east",
		Namespace: "default", Name: "catalog", Epoch: 1, Generation: 1, Ports: []store.PortContract{httpsPort, adminV1},
		Endpoints: []store.Endpoint{{UID: "ep-1", ServiceUID: "catalog-east", Host: "fixture", InstanceGeneration: 1}}}
	record.Digest, _ = record.CalculateDigest()
	if _, err := database.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: 1, Record: record}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := database.ApplyInbox(ctx, "east", 1); err != nil {
		t.Fatal(err)
	}
	targets, err := database.ProbeTargets(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	for _, target := range targets {
		if err := database.SaveProbe(ctx, store.ProbeResult{Key: target.ProbeKey, Healthy: true,
			CheckedAt: now, LeaseUntil: now.Add(time.Hour)}); err != nil {
			t.Fatal(err)
		}
	}
	// A probe for an endpoint nobody owns any more: orphan.
	orphanPort := store.PortContract{Name: "admin", Protocol: store.ProtocolHTTP, Port: 9090, TargetPort: 19090}
	if err := database.SaveProbe(ctx, store.ProbeResult{
		Key: store.ProbeKey{SourceCluster: "east", ServiceUID: "catalog-east", ExportEpoch: 9, EndpointUID: "ghost-ep",
			InstanceGeneration: 1, PortName: "admin", ContractFingerprint: store.PortFingerprint(orphanPort)},
		Healthy: true, CheckedAt: now, LeaseUntil: now.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	// Move admin to a new contract without re-probing; its old unexpired row is superseded.
	adminV2 := adminV1
	adminV2.TargetPort = 19091
	recordV2 := store.ExportRecord{ID: "east:catalog:2", SourceCluster: "east", ServiceUID: "catalog-east",
		Namespace: "default", Name: "catalog", Epoch: 2, Generation: 2, Ports: []store.PortContract{httpsPort, adminV2},
		Endpoints: []store.Endpoint{{UID: "ep-1", ServiceUID: "catalog-east", Host: "fixture", InstanceGeneration: 1}}}
	recordV2.Digest, _ = recordV2.CalculateDigest()
	if _, err := database.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: 2, Record: recordV2}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := database.ApplyInbox(ctx, "east", 2); err != nil {
		t.Fatal(err)
	}
	report, err := audit.New(database).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	codes := map[string]int{}
	for _, finding := range report.Findings {
		codes[finding.Code]++
	}
	if codes["ACTIVE_ORPHAN_PROBE"] != 1 {
		t.Fatalf("expected one orphan probe finding, got %+v", report.Findings)
	}
	if codes["SUPERSEDED_PORT_LEASE"] != 1 {
		t.Fatalf("expected one superseded lease finding for the old admin port, got %+v", report.Findings)
	}
	// The unchanged https lease must generate neither finding.
	for _, finding := range report.Findings {
		if strings.Contains(finding.Object, "https") {
			t.Fatalf("unchanged https lease was wrongly flagged: %+v", finding)
		}
	}
	if report.Counts[audit.SeverityError] != 0 {
		t.Fatalf("probe lifecycle findings are warnings, not errors: %+v", report.Findings)
	}
}
