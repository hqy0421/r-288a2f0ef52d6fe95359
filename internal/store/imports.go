package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"time"
)

func (s *Store) Import(ctx context.Context, key ServiceKey) (Import, error) {
	if err := key.Validate(); err != nil {
		return Import{}, err
	}
	var imported Import
	var portsJSON, sourcesJSON, createdText, updatedText string
	err := s.db.QueryRowContext(ctx, `SELECT id,namespace,name,decision_revision,ports_json,sources_json,created_at,updated_at
		FROM imports WHERE namespace=? AND name=?`, key.Namespace, key.Name).Scan(&imported.ID, &imported.Key.Namespace,
		&imported.Key.Name, &imported.DecisionRevision, &portsJSON, &sourcesJSON, &createdText, &updatedText)
	if errors.Is(err, sql.ErrNoRows) {
		return Import{}, ErrNotFound
	}
	if err != nil {
		return Import{}, fmt.Errorf("read import: %w", err)
	}
	if err := unmarshalJSON(portsJSON, &imported.Ports); err != nil {
		return Import{}, err
	}
	if err := unmarshalJSON(sourcesJSON, &imported.Sources); err != nil {
		return Import{}, err
	}
	imported.CreatedAt, err = parseDBTime(createdText)
	if err != nil {
		return Import{}, err
	}
	imported.UpdatedAt, err = parseDBTime(updatedText)
	if err != nil {
		return Import{}, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT uid,host,instance_generation FROM import_endpoints WHERE import_id=? ORDER BY uid`, imported.ID)
	if err != nil {
		return Import{}, fmt.Errorf("read import endpoints: %w", err)
	}
	var endpoints []ImportedEndpoint
	for rows.Next() {
		var endpoint ImportedEndpoint
		if err := rows.Scan(&endpoint.UID, &endpoint.Host, &endpoint.InstanceGeneration); err != nil {
			rows.Close()
			return Import{}, fmt.Errorf("scan import endpoint: %w", err)
		}
		endpoints = append(endpoints, endpoint)
	}
	if err := rows.Close(); err != nil {
		return Import{}, fmt.Errorf("close import endpoints: %w", err)
	}
	if err := rows.Err(); err != nil {
		return Import{}, fmt.Errorf("iterate import endpoints: %w", err)
	}
	for _, endpoint := range endpoints {
		sourceRows, err := s.db.QueryContext(ctx, `SELECT source_cluster FROM endpoint_sources WHERE import_id=? AND endpoint_uid=? ORDER BY source_cluster`, imported.ID, endpoint.UID)
		if err != nil {
			return Import{}, fmt.Errorf("read endpoint sources: %w", err)
		}
		for sourceRows.Next() {
			var source string
			if err := sourceRows.Scan(&source); err != nil {
				sourceRows.Close()
				return Import{}, err
			}
			endpoint.Sources = append(endpoint.Sources, source)
		}
		if err := sourceRows.Close(); err != nil {
			return Import{}, err
		}
		if err := sourceRows.Err(); err != nil {
			return Import{}, err
		}
		health, err := s.endpointPortHealth(ctx, imported.ID, endpoint.UID, endpoint.InstanceGeneration, imported.Ports)
		if err != nil {
			return Import{}, err
		}
		endpoint.PortHealth = health
		endpoint.Health = latestHealthyPort(health)
		imported.Endpoints = append(imported.Endpoints, endpoint)
	}
	return imported, nil
}

func (s *Store) ListImports(ctx context.Context) ([]Import, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT namespace,name FROM imports ORDER BY namespace,name`)
	if err != nil {
		return nil, fmt.Errorf("list imports: %w", err)
	}
	defer rows.Close()
	var keys []ServiceKey
	for rows.Next() {
		var key ServiceKey
		if err := rows.Scan(&key.Namespace, &key.Name); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	imports := make([]Import, 0, len(keys))
	for _, key := range keys {
		imported, err := s.Import(ctx, key)
		if err != nil {
			return nil, err
		}
		imports = append(imports, imported)
	}
	return imports, nil
}

func (s *Store) SaveProbe(ctx context.Context, result ProbeResult) error {
	if result.Key.SourceCluster == "" || result.Key.ServiceUID == "" || result.Key.EndpointUID == "" || result.Key.PortName == "" {
		return fmt.Errorf("probe identity is incomplete")
	}
	if result.Key.ExportEpoch < 1 || result.Key.InstanceGeneration < 1 {
		return fmt.Errorf("probe epoch and instance generation must be positive")
	}
	if result.Key.ContractFingerprint == "" {
		return fmt.Errorf("probe contract fingerprint is required")
	}
	if result.CheckedAt.IsZero() {
		result.CheckedAt = time.Now().UTC()
	}
	if result.LeaseUntil.Before(result.CheckedAt) {
		return fmt.Errorf("probe lease expires before check")
	}
	encoded, err := marshalJSON(result)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO probes(probe_key,source_cluster,service_uid,export_epoch,endpoint_uid,
		instance_generation,port_name,contract_fingerprint,result_json,healthy,checked_at,lease_until) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(probe_key) DO UPDATE SET result_json=excluded.result_json,healthy=excluded.healthy,
		checked_at=excluded.checked_at,lease_until=excluded.lease_until`, result.Key.String(), result.Key.SourceCluster,
		result.Key.ServiceUID, result.Key.ExportEpoch, result.Key.EndpointUID, result.Key.InstanceGeneration, result.Key.PortName,
		result.Key.ContractFingerprint, encoded, boolInt(result.Healthy), dbTime(result.CheckedAt), dbTime(result.LeaseUntil))
	if err != nil {
		return fmt.Errorf("save probe: %w", err)
	}
	return nil
}

func (s *Store) Probe(ctx context.Context, key ProbeKey) (ProbeResult, error) {
	var encoded string
	err := s.db.QueryRowContext(ctx, `SELECT result_json FROM probes WHERE probe_key=?`, key.String()).Scan(&encoded)
	if errors.Is(err, sql.ErrNoRows) {
		return ProbeResult{}, ErrNotFound
	}
	if err != nil {
		return ProbeResult{}, fmt.Errorf("read probe: %w", err)
	}
	var result ProbeResult
	if err := unmarshalJSON(encoded, &result); err != nil {
		return ProbeResult{}, err
	}
	return result, nil
}

// PortProbeHistory returns stored probe results for one imported service that
// no longer match a current port contract, grouped by port name and newest
// first. Ownership is matched without the export epoch so superseded epochs
// remain visible; fingerprint and port-name mismatches are exactly what makes
// a row historical rather than current. Nothing is deleted, so replaced ports,
// endpoints and source epochs remain auditable after a restart.
func (s *Store) PortProbeHistory(ctx context.Context, key ServiceKey) (map[string][]ProbeResult, error) {
	imported, err := s.Import(ctx, key)
	if err != nil {
		return nil, err
	}
	currentFingerprints := make(map[string]string, len(imported.Ports))
	for _, port := range imported.Ports {
		currentFingerprints[port.Name] = PortFingerprint(port)
	}
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT p.result_json FROM probes p
		JOIN endpoint_sources es ON es.source_cluster=p.source_cluster AND es.service_uid=p.service_uid
			AND es.endpoint_uid=p.endpoint_uid
		WHERE es.import_id=?
		ORDER BY p.port_name,p.checked_at DESC`, imported.ID)
	if err != nil {
		return nil, fmt.Errorf("read probe history: %w", err)
	}
	defer rows.Close()
	history := make(map[string][]ProbeResult)
	for rows.Next() {
		var encoded string
		if err := rows.Scan(&encoded); err != nil {
			return nil, err
		}
		var result ProbeResult
		if err := unmarshalJSON(encoded, &result); err != nil {
			return nil, err
		}
		if fingerprint, ok := currentFingerprints[result.Key.PortName]; ok && fingerprint == result.Key.ContractFingerprint {
			continue
		}
		history[result.Key.PortName] = append(history[result.Key.PortName], result)
	}
	return history, rows.Err()
}

// endpointPortHealth returns the newest lease-bound result for every current
// port of an endpoint. The ownership join deliberately excludes the export
// epoch: a lease is bound to the source, endpoint incarnation, port name and
// contract fingerprint, so an unchanged port stays live across a new epoch.
// The latest row is chosen inside the same fingerprint so a newer probe for a
// superseded contract can never shadow the current one. A replaced contract or
// endpoint incarnation still fails the fingerprint or generation predicate and
// is retained only as history. Each port is resolved independently; a missing
// result for one port cannot blank out the others.
func (s *Store) endpointPortHealth(ctx context.Context, importID, endpointUID string, generation int64, ports []PortContract) (map[string]ProbeResult, error) {
	health := make(map[string]ProbeResult, len(ports))
	for _, port := range ports {
		wantFP := PortFingerprint(port)
		var encoded string
		err := s.db.QueryRowContext(ctx, `SELECT p.result_json FROM probes p
			JOIN endpoint_sources es ON es.source_cluster=p.source_cluster AND es.service_uid=p.service_uid
				AND es.endpoint_uid=p.endpoint_uid
			WHERE es.import_id=? AND p.endpoint_uid=? AND p.instance_generation=? AND p.port_name=?
				AND p.contract_fingerprint=?
			ORDER BY p.checked_at DESC, p.id DESC LIMIT 1`,
			importID, endpointUID, generation, port.Name, wantFP).Scan(&encoded)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read endpoint port probe: %w", err)
		}
		var result ProbeResult
		if err := unmarshalJSON(encoded, &result); err != nil {
			return nil, err
		}
		health[port.Name] = result
	}
	return health, nil
}

// latestHealthyPort preserves the single-result endpoint view: the most recent
// currently-bound probe, preferring a healthy one. It is nil when no port has
// a stored result.
func latestHealthyPort(health map[string]ProbeResult) *ProbeResult {
	var latest *ProbeResult
	var latestHealthy *ProbeResult
	for index := range health {
		result := health[index]
		candidate := result
		if latest == nil || candidate.CheckedAt.After(latest.CheckedAt) {
			latest = &candidate
		}
		if candidate.Healthy && (latestHealthy == nil || candidate.CheckedAt.After(latestHealthy.CheckedAt)) {
			latestHealthy = &candidate
		}
	}
	if latestHealthy != nil {
		return latestHealthy
	}
	return latest
}

// ProbeTarget is one endpoint/port pair owned by one live source. Every port
// contract of the import becomes its own target with its own lease identity.
type ProbeTarget struct {
	ProbeKey ProbeKey
	Host     string
	Port     PortContract
}

// ProbeTargets expands every imported endpoint across every current port
// contract. Each target carries the port's contract fingerprint, so a changed
// port produces a new lease identity while unchanged ports keep theirs.
func (s *Store) ProbeTargets(ctx context.Context, key ServiceKey) ([]ProbeTarget, error) {
	imported, err := s.Import(ctx, key)
	if err != nil {
		return nil, err
	}
	if len(imported.Ports) == 0 {
		return nil, fmt.Errorf("import has no port contract")
	}
	targets := make([]ProbeTarget, 0, len(imported.Endpoints)*len(imported.Ports))
	for _, endpoint := range imported.Endpoints {
		rows, err := s.db.QueryContext(ctx, `SELECT source_cluster,service_uid,export_epoch FROM endpoint_sources
			WHERE import_id=? AND endpoint_uid=? ORDER BY source_cluster`, imported.ID, endpoint.UID)
		if err != nil {
			return nil, err
		}
		type sourceRef struct {
			cluster    string
			serviceUID string
			epoch      int64
		}
		var refs []sourceRef
		for rows.Next() {
			var ref sourceRef
			if err := rows.Scan(&ref.cluster, &ref.serviceUID, &ref.epoch); err != nil {
				rows.Close()
				return nil, err
			}
			refs = append(refs, ref)
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		for _, port := range imported.Ports {
			fingerprint := PortFingerprint(port)
			for _, ref := range refs {
				targets = append(targets, ProbeTarget{
					ProbeKey: ProbeKey{SourceCluster: ref.cluster, ServiceUID: ref.serviceUID, ExportEpoch: ref.epoch,
						EndpointUID: endpoint.UID, InstanceGeneration: endpoint.InstanceGeneration, PortName: port.Name,
						ContractFingerprint: fingerprint},
					Host: endpoint.Host, Port: port,
				})
			}
		}
	}
	return targets, nil
}

func (s *Store) Receipts(ctx context.Context, limit int) ([]Receipt, error) {
	if limit < 1 || limit > 1000 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id,kind,source_cluster,service_uid,epoch,sequence,namespace,name,detail,created_at
		FROM receipts ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("list receipts: %w", err)
	}
	defer rows.Close()
	var receipts []Receipt
	for rows.Next() {
		var receipt Receipt
		var createdText string
		if err := rows.Scan(&receipt.ID, &receipt.Kind, &receipt.SourceCluster, &receipt.ServiceUID, &receipt.Epoch,
			&receipt.Sequence, &receipt.ImportKey.Namespace, &receipt.ImportKey.Name, &receipt.Detail, &createdText); err != nil {
			return nil, err
		}
		receipt.CreatedAt, err = parseDBTime(createdText)
		if err != nil {
			return nil, err
		}
		receipts = append(receipts, receipt)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return receipts, nil
}

func (s *Store) Summary(ctx context.Context) (StateSummary, error) {
	version, err := s.SchemaVersion(ctx)
	if err != nil {
		return StateSummary{}, err
	}
	summary := StateSummary{ClusterID: s.clusterID, SchemaVersion: version, PendingOutbox: make(map[string]int), GeneratedAt: time.Now().UTC()}
	baseQueries := []struct {
		query  string
		target *int
	}{
		{`SELECT COUNT(*) FROM services`, &summary.Services},
		{`SELECT COUNT(*) FROM peers`, &summary.Peers},
		{`SELECT COUNT(*) FROM inbox WHERE status='received'`, &summary.PendingInbox},
		{`SELECT COUNT(*) FROM imports`, &summary.Imports},
	}
	for _, item := range baseQueries {
		if err := s.db.QueryRowContext(ctx, item.query).Scan(item.target); err != nil {
			return StateSummary{}, fmt.Errorf("build state summary: %w", err)
		}
	}
	healthyEndpoints, healthyPorts, totalPorts, err := s.currentLeaseCounts(ctx)
	if err != nil {
		return StateSummary{}, err
	}
	summary.HealthyEndpoints, summary.HealthyPorts, summary.TotalPorts = healthyEndpoints, healthyPorts, totalPorts
	rows, err := s.db.QueryContext(ctx, `SELECT peer_id,COUNT(*) FROM outbox WHERE acked_at IS NULL GROUP BY peer_id ORDER BY peer_id`)
	if err != nil {
		return StateSummary{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var peer string
		var count int
		if err := rows.Scan(&peer, &count); err != nil {
			return StateSummary{}, err
		}
		summary.PendingOutbox[peer] = count
	}
	return summary, rows.Err()
}

// currentLeaseCounts summarizes only live, currently-contracted port leases.
// Historical rows kept after a contract or endpoint change are excluded by the
// fingerprint match against each import's projected ports, so a superseded
// lease can never inflate the health totals.
func (s *Store) currentLeaseCounts(ctx context.Context) (healthyEndpoints, healthyPorts, totalPorts int, err error) {
	importRows, err := s.db.QueryContext(ctx, `SELECT id,ports_json FROM imports`)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("read imports for lease counts: %w", err)
	}
	type importPorts struct {
		id    string
		ports map[string]string
	}
	var imports []importPorts
	for importRows.Next() {
		var id, portsJSON string
		if err := importRows.Scan(&id, &portsJSON); err != nil {
			importRows.Close()
			return 0, 0, 0, err
		}
		var ports []PortContract
		if err := unmarshalJSON(portsJSON, &ports); err != nil {
			importRows.Close()
			return 0, 0, 0, err
		}
		entry := importPorts{id: id, ports: make(map[string]string, len(ports))}
		for _, port := range ports {
			entry.ports[port.Name] = PortFingerprint(port)
		}
		imports = append(imports, entry)
	}
	if err := importRows.Close(); err != nil {
		return 0, 0, 0, err
	}
	if err := importRows.Err(); err != nil {
		return 0, 0, 0, err
	}
	now := dbTime(time.Now().UTC())
	healthyEndpointSet := make(map[string]struct{})
	// One live lease per endpoint/port/fingerprint, mirroring endpointPortHealth
	// which keeps the newest row. Repeated probes across epochs can leave several
	// rows with the same fingerprint, so they must collapse to a single count.
	type leaseIdentity struct {
		endpoint     string
		generation   int64
		port         string
		fingerprint  string
	}
	latest := make(map[leaseIdentity]leaseState)
	for _, entry := range imports {
		rows, queryErr := s.db.QueryContext(ctx, `SELECT p.endpoint_uid,p.instance_generation,p.port_name,
			p.contract_fingerprint,p.healthy,p.checked_at FROM probes p
			JOIN endpoint_sources es ON es.source_cluster=p.source_cluster AND es.service_uid=p.service_uid
				AND es.endpoint_uid=p.endpoint_uid
			WHERE es.import_id=? AND p.lease_until>?
			ORDER BY p.checked_at DESC, p.id DESC`, entry.id, now)
		if queryErr != nil {
			return 0, 0, 0, fmt.Errorf("read live leases: %w", queryErr)
		}
		for rows.Next() {
			var endpointUID, portName, fingerprint, checkedText string
			var generation int64
			var healthy int
			if scanErr := rows.Scan(&endpointUID, &generation, &portName, &fingerprint, &healthy, &checkedText); scanErr != nil {
				rows.Close()
				return 0, 0, 0, scanErr
			}
			if entry.ports[portName] != fingerprint {
				continue
			}
			identity := leaseIdentity{endpoint: endpointUID, generation: generation, port: portName, fingerprint: fingerprint}
			checkedAt, parseErr := parseDBTime(checkedText)
			if parseErr != nil {
				rows.Close()
				return 0, 0, 0, parseErr
			}
			// Rows are newest-first, so the first match wins.
			if _, seen := latest[identity]; seen {
				continue
			}
			latest[identity] = leaseState{endpointUID: endpointUID, generation: generation, healthy: healthy == 1, checkedAt: checkedAt}
		}
		if closeErr := rows.Close(); closeErr != nil {
			return 0, 0, 0, closeErr
		}
		if rowsErr := rows.Err(); rowsErr != nil {
			return 0, 0, 0, rowsErr
		}
	}
	for _, state := range latest {
		totalPorts++
		if state.healthy {
			healthyPorts++
			healthyEndpointSet[state.endpointUID+":"+strconv.FormatInt(state.generation, 10)] = struct{}{}
		}
	}
	return len(healthyEndpointSet), healthyPorts, totalPorts, nil
}

type leaseState struct {
	endpointUID string
	generation  int64
	healthy     bool
	checkedAt   time.Time
}
