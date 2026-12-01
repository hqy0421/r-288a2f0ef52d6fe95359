package probe_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"servicefederator/internal/probe"
	"servicefederator/internal/store"
)

func portOf(t *testing.T, raw string) int {
	t.Helper()
	parsed, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(parsed.Port())
	if err != nil {
		t.Fatal(err)
	}
	return port
}

func TestProbeSeparatesPortsAndSurvivesUnreachablePort(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	if _, err := database.PutPeer(ctx, store.Cluster{ID: "east", BaseURL: "http://east:8080"}); err != nil {
		t.Fatal(err)
	}
	httpFixture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			t.Errorf("unexpected probe path %q", r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer httpFixture.Close()
	httpsFixture := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer httpsFixture.Close()
	httpPort := portOf(t, httpFixture.URL)
	httpsPort := portOf(t, httpsFixture.URL)
	ports := []store.PortContract{
		{Name: "https", Protocol: store.ProtocolHTTPS, Port: 443, TargetPort: httpsPort},
		{Name: "admin", Protocol: store.ProtocolHTTP, Port: 9090, TargetPort: httpPort},
		// Nothing listens on this port: the admin/https results must still succeed.
		{Name: "broken", Protocol: store.ProtocolHTTP, Port: 9091, TargetPort: 1},
		// TCP contracts carry no HTTP probe and must not fail the run either.
		{Name: "stream", Protocol: store.ProtocolTCP, Port: 5432, TargetPort: 15432},
	}
	record := store.ExportRecord{ID: "east:catalog:1", SourceCluster: "east", ServiceUID: "catalog-east",
		Namespace: "default", Name: "catalog", Epoch: 1, Generation: 1, Ports: ports,
		Endpoints: []store.Endpoint{{UID: "ep-1", ServiceUID: "catalog-east", Host: "127.0.0.1", InstanceGeneration: 1}}}
	record.Digest, _ = record.CalculateDigest()
	if _, err := database.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: 1, Record: record}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := database.ApplyInbox(ctx, "east", 1); err != nil {
		t.Fatal(err)
	}
	prober := probe.New(database, time.Second, time.Minute)
	results, err := prober.ProbeImport(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatalf("one failed port must not fail the probe run: %v", err)
	}
	byPort := make(map[string]store.ProbeResult, len(results))
	for _, result := range results {
		byPort[result.Key.PortName] = result
	}
	if len(byPort) != 4 {
		t.Fatalf("expected one independent result per port, got %d: %+v", len(byPort), results)
	}
	if !byPort["https"].Healthy || byPort["https"].StatusCode != http.StatusOK {
		t.Fatalf("https port did not probe over TLS: %+v", byPort["https"])
	}
	if !byPort["admin"].Healthy {
		t.Fatalf("admin port failed even though its fixture is up: %+v", byPort["admin"])
	}
	if byPort["broken"].Healthy || byPort["broken"].Error == "" || byPort["broken"].FailureCount != 1 {
		t.Fatalf("unreachable port was not isolated as its own failure: %+v", byPort["broken"])
	}
	if byPort["stream"].Healthy || byPort["stream"].FailureCount != 1 {
		t.Fatalf("tcp contract should be a skipped result, not a failure of the others: %+v", byPort["stream"])
	}
	// Persisted view keeps each port separate, including the skipped TCP contract.
	imported, err := database.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	health := imported.Endpoints[0].PortHealth
	if len(health) != 4 {
		t.Fatalf("every port must carry its own result row: %+v", health)
	}
	if !health["https"].Healthy || !health["admin"].Healthy || health["broken"].Healthy || health["stream"].Healthy {
		t.Fatalf("persisted per-port health mixed results together: %+v", health)
	}
	if health["stream"].Error == "" {
		t.Fatalf("tcp contract should explain why it was skipped: %+v", health["stream"])
	}
}

func TestChangedPortLeaseIsReplacedButUnchangedPortStaysLive(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	if _, err := database.PutPeer(ctx, store.Cluster{ID: "east", BaseURL: "http://east:8080"}); err != nil {
		t.Fatal(err)
	}
	fixture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer fixture.Close()
	fixturePort := portOf(t, fixture.URL)
	receive := func(epoch int64, ports []store.PortContract) {
		record := store.ExportRecord{ID: "east:catalog:" + strconv.FormatInt(epoch, 10), SourceCluster: "east",
			ServiceUID: "catalog-east", Namespace: "default", Name: "catalog", Epoch: epoch, Generation: epoch,
			Ports: ports, Endpoints: []store.Endpoint{{UID: "ep-1", ServiceUID: "catalog-east", Host: "127.0.0.1", InstanceGeneration: 1}}}
		record.Digest, _ = record.CalculateDigest()
		if _, err := database.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: epoch, Record: record}}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := database.ApplyInbox(ctx, "east", epoch); err != nil {
			t.Fatal(err)
		}
	}
	adminV1 := store.PortContract{Name: "admin", Protocol: store.ProtocolHTTP, Port: 9090, TargetPort: fixturePort}
	httpsPort := store.PortContract{Name: "https", Protocol: store.ProtocolHTTPS, Port: 443, TargetPort: fixturePort}
	receive(1, []store.PortContract{httpsPort, adminV1})
	prober := probe.New(database, time.Second, time.Minute)
	if _, err := prober.ProbeImport(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"}); err != nil {
		t.Fatal(err)
	}
	key := store.ServiceKey{Namespace: "default", Name: "catalog"}
	before, err := database.Import(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	httpsLease := before.Endpoints[0].PortHealth["https"]
	adminLease := before.Endpoints[0].PortHealth["admin"]
	// A new epoch changes only admin; https keeps its exact lease row.
	adminV2 := adminV1
	adminV2.TargetPort = 1
	receive(2, []store.PortContract{httpsPort, adminV2})
	after, err := database.Import(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	health := after.Endpoints[0].PortHealth
	if len(health) != 1 || health["https"].Key.String() != httpsLease.Key.String() {
		t.Fatalf("unchanged https lease must survive the new epoch untouched: %+v", health)
	}
	if _, present := health["admin"]; present {
		t.Fatalf("changed admin port must have no live lease until re-probed: %+v", health)
	}
	history, err := database.PortProbeHistory(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(history["admin"]) != 1 || history["admin"][0].Key.String() != adminLease.Key.String() {
		t.Fatalf("old admin lease should be retained as history, not deleted: %+v", history)
	}
}

func openStore(t *testing.T, cluster string) *store.Store {
	t.Helper()
	database, err := store.Open(context.Background(), filepath.Join(t.TempDir(), cluster+".db"), cluster)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	return database
}
