package store_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"servicefederator/internal/store"

	_ "modernc.org/sqlite"
)

func sqlOpenLegacy(t *testing.T, path string) (*sql.DB, error) {
	t.Helper()
	return sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)")
}

func TestFanoutKeepsSameRecordWithIndependentSequences(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "producer")
	for _, peer := range []string{"consumer-a", "consumer-b"} {
		_, err := database.PutPeer(ctx, store.Cluster{ID: peer, BaseURL: "http://" + peer + ":8080"})
		if err != nil {
			t.Fatalf("put peer %s: %v", peer, err)
		}
	}
	service := putCatalog(t, database, "catalog-uid", 1, "catalog-1", "fixture-a")
	record := recordFrom(service)
	record, envelopes, err := database.QueueExport(ctx, record, []string{"consumer-b", "consumer-a"})
	if err != nil {
		t.Fatal(err)
	}
	if record.Epoch != 1 || len(envelopes) != 2 {
		t.Fatalf("unexpected fanout: epoch=%d envelopes=%d", record.Epoch, len(envelopes))
	}
	if envelopes[0].Record.Digest != envelopes[1].Record.Digest {
		t.Fatal("fanout changed record bytes between peers")
	}
	if envelopes[0].Sequence != 1 || envelopes[1].Sequence != 1 {
		t.Fatalf("each peer needs its own first sequence: %+v", envelopes)
	}
	if err := database.AcknowledgeOutbox(ctx, "consumer-a", 1); err != nil {
		t.Fatal(err)
	}
	pendingA, _ := database.PendingOutbox(ctx, "consumer-a", 10)
	pendingB, _ := database.PendingOutbox(ctx, "consumer-b", 10)
	if len(pendingA) != 0 || len(pendingB) != 1 {
		t.Fatalf("ack leaked across peers: a=%d b=%d", len(pendingA), len(pendingB))
	}
}

func TestGapBlocksNewerContractUntilMissingSequenceArrives(t *testing.T) {
	ctx := context.Background()
	producer := openStore(t, "producer")
	consumer := openStore(t, "consumer")
	_, _ = producer.PutPeer(ctx, store.Cluster{ID: "consumer", BaseURL: "http://consumer:8080"})
	service := putCatalog(t, producer, "orders-uid", 1, "orders-1", "fixture")
	_, first, err := producer.QueueExport(ctx, recordFrom(service), []string{"consumer"})
	if err != nil {
		t.Fatal(err)
	}
	service.Generation = 2
	service.Ports[0].TargetPort = 19091
	service, err = producer.PutService(ctx, service)
	if err != nil {
		t.Fatal(err)
	}
	_, second, err := producer.QueueExport(ctx, recordFrom(service), []string{"consumer"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := consumer.Receive(ctx, "producer", second)
	if !errors.Is(err, store.ErrSequenceGap) {
		t.Fatalf("expected sequence gap, got result=%+v err=%v", result, err)
	}
	if result.BlockedAt != 1 || result.AckSequence != 0 {
		t.Fatalf("wrong gap result: %+v", result)
	}
	if _, err := consumer.Receive(ctx, "producer", append(first, second...)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "producer", 1); err != nil {
		t.Fatal(err)
	}
	_, _, ack, err := consumer.PeerWatermarks(ctx, "producer")
	if err != nil || ack != 1 {
		t.Fatalf("ack after first apply: ack=%d err=%v", ack, err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "producer", 2); err != nil {
		t.Fatal(err)
	}
	imported, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "orders"})
	if err != nil {
		t.Fatal(err)
	}
	if imported.Ports[0].TargetPort != 19091 {
		t.Fatalf("late old contract overwrote new contract: %+v", imported.Ports)
	}
}

func TestSharedEndpointSurvivesOneSourceWithdrawal(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	for _, source := range []string{"east", "west"} {
		_, _ = consumer.PutPeer(ctx, store.Cluster{ID: source, BaseURL: "http://" + source + ":8080", Priority: 100})
		record := store.ExportRecord{ID: source + ":catalog:1", SourceCluster: source, ServiceUID: "catalog-" + source,
			Namespace: "default", Name: "catalog", Epoch: 1, Generation: 1, Ports: []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}},
			Endpoints: []store.Endpoint{{UID: "shared-endpoint", ServiceUID: "catalog-" + source, Host: "fixture", InstanceGeneration: 1}}}
		record.Digest, _ = record.CalculateDigest()
		if _, err := consumer.Receive(ctx, source, []store.Envelope{{PeerID: "consumer", Sequence: 1, Record: record}}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := consumer.ApplyInbox(ctx, source, 1); err != nil {
			t.Fatal(err)
		}
	}
	imported, err := consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	if len(imported.Endpoints) != 1 || len(imported.Endpoints[0].Sources) != 2 {
		t.Fatalf("shared endpoint was not coalesced: %+v", imported)
	}
	withdraw := store.ExportRecord{ID: "east:catalog:2", SourceCluster: "east", ServiceUID: "catalog-east", Namespace: "default", Name: "catalog",
		Epoch: 2, Generation: 1, Withdrawn: true, Ports: []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}}}
	withdraw.Digest, _ = withdraw.CalculateDigest()
	if _, err := consumer.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: 2, Record: withdraw}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "east", 2); err != nil {
		t.Fatal(err)
	}
	imported, err = consumer.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	if len(imported.Endpoints) != 1 || len(imported.Endpoints[0].Sources) != 1 || imported.Endpoints[0].Sources[0] != "west" {
		t.Fatalf("withdrawal deleted another source reference: %+v", imported.Endpoints)
	}
}

func TestProbeIdentityPreventsAddressReuseLeak(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	port := store.PortContract{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}
	oldKey := store.ProbeKey{SourceCluster: "east", ServiceUID: "catalog", ExportEpoch: 1, EndpointUID: "ep-1",
		InstanceGeneration: 1, PortName: "http", ContractFingerprint: store.PortFingerprint(port)}
	newKey := oldKey
	newKey.ExportEpoch = 2
	newKey.InstanceGeneration = 2
	now := time.Now().UTC()
	if err := database.SaveProbe(ctx, store.ProbeResult{Key: oldKey, Healthy: true, CheckedAt: now, LeaseUntil: now.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Probe(ctx, newKey); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("new incarnation reused old health: %v", err)
	}
}

func TestPortFingerprintChangesOnlyWithContract(t *testing.T) {
	base := store.PortContract{Name: "https", Protocol: "https", Port: 443, TargetPort: 18443}
	sameContract := base
	changedTarget := base
	changedTarget.TargetPort = 28443
	changedProtocol := base
	changedProtocol.Protocol = store.ProtocolHTTP
	changedServicePort := base
	changedServicePort.Port = 8443
	if store.PortFingerprint(base) != store.PortFingerprint(sameContract) {
		t.Fatal("identical contract produced different fingerprints")
	}
	if store.PortFingerprint(base) == store.PortFingerprint(changedTarget) {
		t.Fatal("target port change did not rotate fingerprint")
	}
	if store.PortFingerprint(base) == store.PortFingerprint(changedProtocol) {
		t.Fatal("protocol change did not rotate fingerprint")
	}
	if store.PortFingerprint(base) == store.PortFingerprint(changedServicePort) {
		t.Fatal("service port change did not rotate fingerprint")
	}
}

func TestUnchangedPortLeaseSurvivesNewEpochAndChangedPortIsReplaced(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	for _, peer := range []string{"east"} {
		if _, err := database.PutPeer(ctx, store.Cluster{ID: peer, BaseURL: "http://east:8080"}); err != nil {
			t.Fatal(err)
		}
	}
	receive := func(epoch int64, ports []store.PortContract) {
		record := store.ExportRecord{ID: fmt.Sprintf("east:catalog:%d", epoch), SourceCluster: "east", ServiceUID: "catalog-east",
			Namespace: "default", Name: "catalog", Epoch: epoch, Generation: epoch, Ports: ports,
			Endpoints: []store.Endpoint{{UID: "ep-1", ServiceUID: "catalog-east", Host: "fixture", InstanceGeneration: 1}}}
		record.Digest, _ = record.CalculateDigest()
		if _, err := database.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: epoch, Record: record}}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := database.ApplyInbox(ctx, "east", epoch); err != nil {
			t.Fatal(err)
		}
	}
	httpsPort := store.PortContract{Name: "https", Protocol: "https", Port: 443, TargetPort: 18443}
	adminPort := store.PortContract{Name: "admin", Protocol: "http", Port: 9090, TargetPort: 19090}
	receive(1, []store.PortContract{httpsPort, adminPort})
	key := store.ServiceKey{Namespace: "default", Name: "catalog"}
	targets, err := database.ProbeTargets(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 2 {
		t.Fatalf("expected one target per port, got %d: %+v", len(targets), targets)
	}
	now := time.Now().UTC()
	for _, target := range targets {
		if err := database.SaveProbe(ctx, store.ProbeResult{Key: target.ProbeKey, Healthy: true, CheckedAt: now,
			LeaseUntil: now.Add(time.Hour)}); err != nil {
			t.Fatal(err)
		}
	}
	// Only the admin port contract changes; the HTTPS port is byte-identical.
	adminV2 := adminPort
	adminV2.TargetPort = 19091
	receive(2, []store.PortContract{httpsPort, adminV2})
	imported, err := database.Import(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(imported.Endpoints) != 1 {
		t.Fatalf("missing endpoint: %+v", imported.Endpoints)
	}
	health := imported.Endpoints[0].PortHealth
	if len(health) != 1 {
		t.Fatalf("changed admin port must have no live result, unchanged https port must keep its lease: %+v", health)
	}
	httpsResult, ok := health["https"]
	if !ok {
		t.Fatalf("unchanged port lost its lease after new epoch: %+v", health)
	}
	if !httpsResult.Healthy || httpsResult.Key.ExportEpoch != 1 {
		t.Fatalf("surviving lease is not the original epoch-1 result: %+v", httpsResult)
	}
	// The superseded admin result remains stored as history.
	history, err := database.PortProbeHistory(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if len(history["admin"]) != 1 || history["admin"][0].Key.ContractFingerprint == store.PortFingerprint(adminV2) {
		t.Fatalf("superseded admin lease was not retained as history: %+v", history)
	}
	// Re-probing the changed port establishes a fresh lease without touching https.
	targets, _ = database.ProbeTargets(ctx, key)
	var adminTarget store.ProbeTarget
	for _, target := range targets {
		if target.ProbeKey.PortName == "admin" {
			adminTarget = target
		}
	}
	if adminTarget.ProbeKey.ContractFingerprint != store.PortFingerprint(adminV2) {
		t.Fatalf("new admin target does not carry the new fingerprint: %+v", adminTarget)
	}
	if err := database.SaveProbe(ctx, store.ProbeResult{Key: adminTarget.ProbeKey, Healthy: true,
		CheckedAt: now.Add(time.Minute), LeaseUntil: now.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	imported, _ = database.Import(ctx, key)
	health = imported.Endpoints[0].PortHealth
	if len(health) != 2 {
		t.Fatalf("both ports should now have live per-port results: %+v", health)
	}
}

func TestPerPortHealthPersistsAcrossReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "persist.db")
	database, err := store.Open(ctx, path, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.PutPeer(ctx, store.Cluster{ID: "east", BaseURL: "http://east:8080"}); err != nil {
		t.Fatal(err)
	}
	ports := []store.PortContract{
		{Name: "https", Protocol: "https", Port: 443, TargetPort: 18443},
		{Name: "admin", Protocol: "http", Port: 9090, TargetPort: 19090},
	}
	record := store.ExportRecord{ID: "east:catalog:1", SourceCluster: "east", ServiceUID: "catalog-east",
		Namespace: "default", Name: "catalog", Epoch: 1, Generation: 1, Ports: ports,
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
		result := store.ProbeResult{Key: target.ProbeKey, CheckedAt: now, LeaseUntil: now.Add(time.Hour)}
		if target.Port.Name == "admin" {
			result.Error = "connection refused"
			result.FailureCount = 1
		} else {
			result.Healthy = true
			result.StatusCode = 200
		}
		if err := database.SaveProbe(ctx, result); err != nil {
			t.Fatal(err)
		}
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := store.Open(ctx, path, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	imported, err := reopened.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	health := imported.Endpoints[0].PortHealth
	if len(health) != 2 {
		t.Fatalf("per-port health did not survive restart: %+v", health)
	}
	if !health["https"].Healthy || health["admin"].Healthy {
		t.Fatalf("restart mixed up per-port results: %+v", health)
	}
	summary, err := reopened.Summary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if summary.HealthyPorts != 1 || summary.TotalPorts != 2 || summary.HealthyEndpoints != 1 {
		t.Fatalf("summary did not separate port health: %+v", summary)
	}
}

func TestLegacyV1MigrationPreservesSourcesAndReceipts(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "legacy.db")
	records := []store.LegacyImport{
		{SourceCluster: "east", Namespace: "default", Name: "catalog", ServiceUID: "catalog-east", EndpointUID: "catalog-1", EndpointHost: "127.0.0.1", EndpointPort: 18081, ServicePort: 80},
		{SourceCluster: "west", Namespace: "default", Name: "catalog", ServiceUID: "catalog-west", EndpointUID: "catalog-2", EndpointHost: "127.0.0.1", EndpointPort: 18081, ServicePort: 80},
	}
	if err := store.CreateLegacyV1(ctx, path, "consumer", records); err != nil {
		t.Fatal(err)
	}
	database, err := store.Open(ctx, path, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	version, _ := database.SchemaVersion(ctx)
	if version != 4 {
		t.Fatalf("legacy schema did not reach current version: %d", version)
	}
	imported, err := database.Import(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	if len(imported.Sources) != 2 || len(imported.Endpoints) != 2 {
		t.Fatalf("legacy import lost ownership: %+v", imported)
	}
	receipts, err := database.Receipts(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(receipts) != 2 || receipts[0].Kind != "legacy_migrated" {
		t.Fatalf("missing migration receipts: %+v", receipts)
	}
}

func TestClusterIdentityCannotOpenAnotherClustersDatabase(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	database, err := store.Open(ctx, path, "cluster-a")
	if err != nil {
		t.Fatal(err)
	}
	database.Close()
	if _, err := store.Open(ctx, path, "cluster-b"); err == nil {
		t.Fatal("opened database with wrong cluster identity")
	}
}

func TestSummaryCountsOnlyNewestLeasePerPortAcrossEpochs(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	if _, err := database.PutPeer(ctx, store.Cluster{ID: "east", BaseURL: "http://east:8080"}); err != nil {
		t.Fatal(err)
	}
	port := store.PortContract{Name: "https", Protocol: store.ProtocolHTTPS, Port: 443, TargetPort: 18443}
	receive := func(epoch int64) {
		record := store.ExportRecord{ID: fmt.Sprintf("east:catalog:%d", epoch), SourceCluster: "east", ServiceUID: "catalog-east",
			Namespace: "default", Name: "catalog", Epoch: epoch, Generation: epoch, Ports: []store.PortContract{port},
			Endpoints: []store.Endpoint{{UID: "ep-1", ServiceUID: "catalog-east", Host: "fixture", InstanceGeneration: 1}}}
		record.Digest, _ = record.CalculateDigest()
		if _, err := database.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: epoch, Record: record}}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := database.ApplyInbox(ctx, "east", epoch); err != nil {
			t.Fatal(err)
		}
	}
	receive(1)
	targets, err := database.ProbeTargets(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	// Epoch 1 probe is healthy, then the same unchanged contract is re-probed
	// unhealthy at epoch 2. The summary must count one port, currently unhealthy.
	if err := database.SaveProbe(ctx, store.ProbeResult{Key: targets[0].ProbeKey, Healthy: true,
		CheckedAt: now, LeaseUntil: now.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	receive(2)
	targets, err = database.ProbeTargets(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err != nil {
		t.Fatal(err)
	}
	if err := database.SaveProbe(ctx, store.ProbeResult{Key: targets[0].ProbeKey, Healthy: false, FailureCount: 1,
		CheckedAt: now.Add(time.Minute), LeaseUntil: now.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	summary, err := database.Summary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if summary.TotalPorts != 1 || summary.HealthyPorts != 0 || summary.HealthyEndpoints != 0 {
		t.Fatalf("duplicate epochs inflated the lease counts: %+v", summary)
	}
	// A healthy re-probe at epoch 3 flips the single port back to healthy.
	receive(3)
	targets, _ = database.ProbeTargets(ctx, store.ServiceKey{Namespace: "default", Name: "catalog"})
	if err := database.SaveProbe(ctx, store.ProbeResult{Key: targets[0].ProbeKey, Healthy: true,
		CheckedAt: now.Add(2 * time.Minute), LeaseUntil: now.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	summary, err = database.Summary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if summary.TotalPorts != 1 || summary.HealthyPorts != 1 || summary.HealthyEndpoints != 1 {
		t.Fatalf("single port should report one healthy lease: %+v", summary)
	}
}

func TestV3ToV4MigrationRebuildsProbeTableWithFingerprint(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "v3.db")
	// Hand-build a version-3 database with the pre-fingerprint probes table so
	// the upgrade path itself, not only the fresh-schema path, is exercised.
	db, err := sqlOpenLegacy(t, path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO metadata(key,value) VALUES('cluster_id','consumer')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE probes (
		probe_key TEXT PRIMARY KEY, source_cluster TEXT NOT NULL, service_uid TEXT NOT NULL,
		export_epoch INTEGER NOT NULL, endpoint_uid TEXT NOT NULL, instance_generation INTEGER NOT NULL,
		port_name TEXT NOT NULL, result_json TEXT NOT NULL, healthy INTEGER NOT NULL,
		checked_at TEXT NOT NULL, lease_until TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`PRAGMA user_version=3`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	database, err := store.Open(ctx, path, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	version, err := database.SchemaVersion(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if version != 4 {
		t.Fatalf("v3 database did not reach version 4: %d", version)
	}
	// Fresh probes on the rebuilt table require and persist a fingerprint.
	port := store.PortContract{Name: "https", Protocol: store.ProtocolHTTPS, Port: 443, TargetPort: 18443}
	key := store.ProbeKey{SourceCluster: "east", ServiceUID: "svc", ExportEpoch: 1, EndpointUID: "ep",
		InstanceGeneration: 1, PortName: "https", ContractFingerprint: store.PortFingerprint(port)}
	now := time.Now().UTC()
	if err := database.SaveProbe(ctx, store.ProbeResult{Key: key, Healthy: true, CheckedAt: now, LeaseUntil: now.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	stored, err := database.Probe(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Key.ContractFingerprint != store.PortFingerprint(port) {
		t.Fatalf("fingerprint did not survive the rebuilt table: %+v", stored.Key)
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
func putCatalog(t *testing.T, database *store.Store, uid string, generation int64, endpointUID, host string) store.Service {
	t.Helper()
	service := store.Service{UID: uid, ClusterID: database.ClusterID(), Namespace: "default", Name: "orders", Generation: generation,
		Ports: []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}}, Endpoints: []store.Endpoint{{UID: endpointUID, ServiceUID: uid, Host: host, InstanceGeneration: generation}}}
	value, err := database.PutService(context.Background(), service)
	if err != nil {
		t.Fatal(err)
	}
	return value
}
func recordFrom(service store.Service) store.ExportRecord {
	return store.ExportRecord{SourceCluster: service.ClusterID, ServiceUID: service.UID, Namespace: service.Namespace, Name: service.Name, Generation: service.Generation, Ports: service.Ports, Endpoints: service.Endpoints}
}
