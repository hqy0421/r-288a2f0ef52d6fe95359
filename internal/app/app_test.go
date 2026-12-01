package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"servicefederator/internal/app"
	"servicefederator/internal/store"
)

func TestTwoProcessPublishSyncProjectAndWithdraw(t *testing.T) {
	ctx := context.Background()
	producerStore := openStore(t, "producer")
	consumerStore := openStore(t, "consumer")
	producer := app.New(app.Config{Store: producerStore})
	consumer := app.New(app.Config{Store: consumerStore})
	consumerServer := httptest.NewServer(consumer.Handler())
	defer consumerServer.Close()
	putJSON(t, producer.Handler(), "/v1/peers/consumer", map[string]any{"base_url": consumerServer.URL, "priority": 100}, http.StatusOK)
	service := map[string]any{"uid": "catalog-uid", "namespace": "default", "name": "catalog", "generation": 1,
		"ports":     []map[string]any{{"name": "http", "protocol": "http", "port": 80, "target_port": 18081}},
		"endpoints": []map[string]any{{"uid": "catalog-1", "host": "127.0.0.1", "instance_generation": 1}}}
	postJSON(t, producer.Handler(), "/v1/services", service, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exports/catalog-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	response := getJSON(t, consumer.Handler(), "/v1/imports/default/catalog", http.StatusOK)
	var imported store.Import
	if err := json.Unmarshal(response, &imported); err != nil {
		t.Fatal(err)
	}
	if len(imported.Endpoints) != 1 || imported.Endpoints[0].UID != "catalog-1" {
		t.Fatalf("missing projected endpoint: %+v", imported)
	}
	deleteJSON(t, producer.Handler(), "/v1/exports/catalog-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusOK)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	getJSON(t, consumer.Handler(), "/v1/imports/default/catalog", http.StatusNotFound)
	receipts := getJSON(t, consumer.Handler(), "/v1/receipts", http.StatusOK)
	var values []store.Receipt
	if err := json.Unmarshal(receipts, &values); err != nil {
		t.Fatal(err)
	}
	if len(values) < 2 || values[0].Kind != "withdrawn" {
		t.Fatalf("withdrawal receipt missing: %+v", values)
	}
	_, outboundAck, _, err := producerStore.PeerWatermarks(ctx, "consumer")
	if err != nil || outboundAck != 2 {
		t.Fatalf("producer ack=%d err=%v", outboundAck, err)
	}
}

func TestProjectionFailureDoesNotAcknowledgeMessage(t *testing.T) {
	producerStore := openStore(t, "producer")
	consumerStore := openStore(t, "consumer")
	producer := app.New(app.Config{Store: producerStore})
	faults := app.NewFaults()
	faults.Replace(map[string]bool{"projection-failure": true})
	consumer := app.New(app.Config{Store: consumerStore, Faults: faults})
	consumerServer := httptest.NewServer(consumer.Handler())
	defer consumerServer.Close()
	putJSON(t, producer.Handler(), "/v1/peers/consumer", map[string]any{"base_url": consumerServer.URL}, http.StatusOK)
	postJSON(t, producer.Handler(), "/v1/services", map[string]any{"uid": "api-uid", "namespace": "default", "name": "api", "generation": 1,
		"ports":     []map[string]any{{"name": "http", "protocol": "http", "port": 80, "target_port": 18081}},
		"endpoints": []map[string]any{{"uid": "api-1", "host": "127.0.0.1", "instance_generation": 1}}}, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exports/api-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	pending, err := producerStore.PendingOutbox(context.Background(), "consumer", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 {
		t.Fatalf("receive-only message was incorrectly acknowledged: %d", len(pending))
	}
	faults.Replace(map[string]bool{})
	postJSON(t, consumer.Handler(), "/v1/reconcile", map[string]any{}, http.StatusOK)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	pending, err = producerStore.PendingOutbox(context.Background(), "consumer", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("reconciled message did not acknowledge: %d", len(pending))
	}
}

func TestMultiPortProbeKeepsPerPortHealthAndHistory(t *testing.T) {
	ctx := context.Background()
	producerStore := openStore(t, "producer")
	consumerStore := openStore(t, "consumer")
	producer := app.New(app.Config{Store: producerStore})
	consumer := app.New(app.Config{Store: consumerStore, ProbeLease: time.Minute})
	consumerServer := httptest.NewServer(consumer.Handler())
	defer consumerServer.Close()
	putJSON(t, producer.Handler(), "/v1/peers/consumer", map[string]any{"base_url": consumerServer.URL, "priority": 100}, http.StatusOK)
	service := map[string]any{"uid": "catalog-uid", "namespace": "default", "name": "catalog", "generation": 1,
		"ports": []map[string]any{
			{"name": "https", "protocol": "https", "port": 443, "target_port": 1},
			{"name": "admin", "protocol": "http", "port": 9090, "target_port": 1},
		},
		"endpoints": []map[string]any{{"uid": "catalog-1", "host": "127.0.0.1", "instance_generation": 1}}}
	postJSON(t, producer.Handler(), "/v1/services", service, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exports/catalog-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	probeResponse := postJSON(t, consumer.Handler(), "/v1/imports/default/catalog/probe", map[string]any{}, http.StatusOK)
	var results []store.ProbeResult
	if err := json.Unmarshal(probeResponse, &results); err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 {
		t.Fatalf("expected one result per port, got %d: %+v", len(results), results)
	}
	for _, result := range results {
		if result.Healthy || result.Error == "" {
			t.Fatalf("nothing listens on port 1, each port should hold its own failure: %+v", result)
		}
	}
	importBody := getJSON(t, consumer.Handler(), "/v1/imports/default/catalog", http.StatusOK)
	var imported store.Import
	if err := json.Unmarshal(importBody, &imported); err != nil {
		t.Fatal(err)
	}
	health := imported.Endpoints[0].PortHealth
	if len(health) != 2 || health["https"].Healthy || health["admin"].Healthy {
		t.Fatalf("per-port failures must stay separated: %+v", health)
	}
	// Change only the admin contract in generation 2 and republish.
	serviceV2 := map[string]any{"uid": "catalog-uid", "namespace": "default", "name": "catalog", "generation": 2,
		"ports": []map[string]any{
			{"name": "https", "protocol": "https", "port": 443, "target_port": 1},
			{"name": "admin", "protocol": "http", "port": 9090, "target_port": 2},
		},
		"endpoints": []map[string]any{{"uid": "catalog-1", "host": "127.0.0.1", "instance_generation": 1}}}
	postJSON(t, producer.Handler(), "/v1/services", serviceV2, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exports/catalog-uid", map[string]any{"peers": []string{"consumer"}}, http.StatusCreated)
	postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	importBody = getJSON(t, consumer.Handler(), "/v1/imports/default/catalog", http.StatusOK)
	var importedV2 store.Import
	if err := json.Unmarshal(importBody, &importedV2); err != nil {
		t.Fatal(err)
	}
	health = importedV2.Endpoints[0].PortHealth
	if len(health) != 1 {
		t.Fatalf("changed admin port dropped out, unchanged https lease remains: %+v", health)
	}
	if _, ok := health["https"]; !ok {
		t.Fatalf("unchanged https port lost its lease after the admin contract changed: %+v", health)
	}
	historyBody := getJSON(t, consumer.Handler(), "/v1/imports/default/catalog/probe-history", http.StatusOK)
	var history map[string][]store.ProbeResult
	if err := json.Unmarshal(historyBody, &history); err != nil {
		t.Fatal(err)
	}
	if len(history["admin"]) != 1 {
		t.Fatalf("superseded admin lease must remain queryable as history: %+v", history)
	}
	// Audit must not mistake the retained history for an active orphan.
	auditBody := getJSON(t, consumer.Handler(), "/v1/audit", http.StatusOK)
	var report auditReport
	if err := json.Unmarshal(auditBody, &report); err != nil {
		t.Fatal(err)
	}
	for _, finding := range report.Findings {
		if finding.Code == "ACTIVE_ORPHAN_PROBE" {
			t.Fatalf("fingerprint-bound history was flagged as an orphan: %+v", finding)
		}
	}
	if err := consumerStore.Close(); err != nil {
		t.Fatal(err)
	}
	reopenedStore, err := store.Open(ctx, consumerStore.Path(), "consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedStore.Close()
	reopened := app.New(app.Config{Store: reopenedStore, ProbeLease: time.Minute})
	importBody = getJSON(t, reopened.Handler(), "/v1/imports/default/catalog", http.StatusOK)
	var restarted store.Import
	if err := json.Unmarshal(importBody, &restarted); err != nil {
		t.Fatal(err)
	}
	if len(restarted.Endpoints[0].PortHealth) != 1 {
		t.Fatalf("per-port health did not survive a process restart: %+v", restarted.Endpoints[0].PortHealth)
	}
}

type auditReport struct {
	Findings []struct {
		Code     string `json:"code"`
		Severity string `json:"severity"`
		Object   string `json:"object"`
		Detail   string `json:"detail"`
	} `json:"findings"`
}

func openStore(t *testing.T, cluster string) *store.Store {
	t.Helper()
	value, err := store.Open(context.Background(), filepath.Join(t.TempDir(), cluster+".db"), cluster)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { value.Close() })
	return value
}
func putJSON(t *testing.T, handler http.Handler, path string, value any, status int) []byte {
	return requestJSON(t, handler, http.MethodPut, path, value, status)
}
func postJSON(t *testing.T, handler http.Handler, path string, value any, status int) []byte {
	return requestJSON(t, handler, http.MethodPost, path, value, status)
}
func deleteJSON(t *testing.T, handler http.Handler, path string, value any, status int) []byte {
	return requestJSON(t, handler, http.MethodDelete, path, value, status)
}
func getJSON(t *testing.T, handler http.Handler, path string, status int) []byte {
	return requestJSON(t, handler, http.MethodGet, path, nil, status)
}
func requestJSON(t *testing.T, handler http.Handler, method, path string, value any, status int) []byte {
	t.Helper()
	var body bytes.Buffer
	if value != nil {
		if err := json.NewEncoder(&body).Encode(value); err != nil {
			t.Fatal(err)
		}
	}
	request := httptest.NewRequest(method, path, &body)
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != status {
		t.Fatalf("%s %s: status=%d want=%d body=%s", method, path, recorder.Code, status, recorder.Body.String())
	}
	return recorder.Body.Bytes()
}
