package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// ProbeTarget is one schedulable health check. It joins the live projection
// (which endpoint, which contract port) with the persisted lease of its last
// probe, so scheduling priority survives a process restart.
type ProbeTarget struct {
	Key        ProbeKey
	ImportKey  ServiceKey
	Host       string
	Port       PortContract
	Probed     bool
	LeaseUntil time.Time
}

// ProbeScheduleTargets lists every probe identity the current projection
// considers alive, each carrying its persisted lease. Targets that were never
// probed report Probed=false and a zero LeaseUntil, which sorts them ahead of
// every expired lease.
func (s *Store) ProbeScheduleTargets(ctx context.Context) ([]ProbeTarget, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT es.source_cluster,es.service_uid,es.export_epoch,
		ie.uid,ie.instance_generation,ie.host,i.namespace,i.name,i.ports_json,p.port_name,p.lease_until
		FROM endpoint_sources es
		JOIN import_endpoints ie ON ie.import_id=es.import_id AND ie.uid=es.endpoint_uid
		JOIN imports i ON i.id=es.import_id
		LEFT JOIN probes p ON p.source_cluster=es.source_cluster AND p.service_uid=es.service_uid
			AND p.export_epoch=es.export_epoch AND p.endpoint_uid=ie.uid AND p.instance_generation=ie.instance_generation
		ORDER BY i.namespace,i.name,es.source_cluster,es.service_uid,ie.uid`)
	if err != nil {
		return nil, fmt.Errorf("list probe schedule targets: %w", err)
	}
	defer rows.Close()
	targets := make([]ProbeTarget, 0)
	index := make(map[string]int)
	for rows.Next() {
		var target ProbeTarget
		var portsJSON string
		var probePort, leaseText sql.NullString
		if err := rows.Scan(&target.Key.SourceCluster, &target.Key.ServiceUID, &target.Key.ExportEpoch,
			&target.Key.EndpointUID, &target.Key.InstanceGeneration, &target.Host,
			&target.ImportKey.Namespace, &target.ImportKey.Name, &portsJSON, &probePort, &leaseText); err != nil {
			return nil, fmt.Errorf("scan probe schedule target: %w", err)
		}
		var ports []PortContract
		if err := unmarshalJSON(portsJSON, &ports); err != nil {
			return nil, err
		}
		canonical := CanonicalPorts(ports)
		if len(canonical) == 0 {
			continue
		}
		target.Port = canonical[0]
		target.Key.PortName = canonical[0].Name
		if probePort.Valid && probePort.String == target.Key.PortName && leaseText.Valid {
			lease, err := parseDBTime(leaseText.String)
			if err != nil {
				return nil, err
			}
			target.Probed = true
			target.LeaseUntil = lease
		}
		key := target.Key.String()
		if at, ok := index[key]; ok {
			// Several persisted probe rows can share one identity when the
			// contract's first port moved; keep the row that matches it.
			if !targets[at].Probed && target.Probed {
				targets[at] = target
			}
			continue
		}
		index[key] = len(targets)
		targets = append(targets, target)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate probe schedule targets: %w", err)
	}
	return targets, nil
}

// SaveProbe persists a probe result. A failed result never extends the lease
// its predecessor granted: the stored LeaseUntil is clamped to the previous
// lease (or to the check time when none exists), so a failing endpoint stays
// due for renewal instead of hiding behind a fresh lease.
func (s *Store) SaveProbe(ctx context.Context, result ProbeResult) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin probe save: %w", err)
	}
	defer tx.Rollback()
	if err := saveProbeTx(ctx, tx, result); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit probe save: %w", err)
	}
	return nil
}

// SaveProbeIfCurrent persists a probe result only while its identity still
// matches the live projection. A contract or instance generation change
// replaces the endpoint source rows, and the stale result is discarded
// instead of certifying a superseded incarnation. It reports whether the
// result was stored.
func (s *Store) SaveProbeIfCurrent(ctx context.Context, result ProbeResult) (bool, error) {
	if err := s.ensureOpen(); err != nil {
		return false, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin probe save: %w", err)
	}
	defer tx.Rollback()
	current, err := probeKeyCurrentTx(ctx, tx, result.Key)
	if err != nil {
		return false, err
	}
	if !current {
		return false, nil
	}
	if err := saveProbeTx(ctx, tx, result); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit probe save: %w", err)
	}
	return true, nil
}

func saveProbeTx(ctx context.Context, tx *sql.Tx, result ProbeResult) error {
	if result.Key.SourceCluster == "" || result.Key.ServiceUID == "" || result.Key.EndpointUID == "" || result.Key.PortName == "" {
		return fmt.Errorf("probe identity is incomplete")
	}
	if result.Key.ExportEpoch < 1 || result.Key.InstanceGeneration < 1 {
		return fmt.Errorf("probe epoch and instance generation must be positive")
	}
	if result.CheckedAt.IsZero() {
		result.CheckedAt = time.Now().UTC()
	}
	if result.Healthy {
		if result.LeaseUntil.Before(result.CheckedAt) {
			return fmt.Errorf("probe lease expires before check")
		}
		result.FailureCount = 0
	} else {
		var encoded string
		err := tx.QueryRowContext(ctx, `SELECT result_json FROM probes WHERE probe_key=?`, result.Key.String()).Scan(&encoded)
		switch {
		case err == nil:
			var previous ProbeResult
			if err := unmarshalJSON(encoded, &previous); err != nil {
				return err
			}
			if previous.LeaseUntil.Before(result.LeaseUntil) {
				result.LeaseUntil = previous.LeaseUntil
			}
			result.FailureCount = previous.FailureCount + 1
		case errors.Is(err, sql.ErrNoRows):
			if result.CheckedAt.Before(result.LeaseUntil) {
				result.LeaseUntil = result.CheckedAt
			}
			if result.FailureCount < 1 {
				result.FailureCount = 1
			}
		default:
			return fmt.Errorf("read previous probe: %w", err)
		}
	}
	encoded, err := marshalJSON(result)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO probes(probe_key,source_cluster,service_uid,export_epoch,endpoint_uid,
		instance_generation,port_name,result_json,healthy,checked_at,lease_until) VALUES(?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(probe_key) DO UPDATE SET result_json=excluded.result_json,healthy=excluded.healthy,
		checked_at=excluded.checked_at,lease_until=excluded.lease_until`, result.Key.String(), result.Key.SourceCluster,
		result.Key.ServiceUID, result.Key.ExportEpoch, result.Key.EndpointUID, result.Key.InstanceGeneration, result.Key.PortName,
		encoded, boolInt(result.Healthy), dbTime(result.CheckedAt), dbTime(result.LeaseUntil))
	if err != nil {
		return fmt.Errorf("save probe: %w", err)
	}
	return nil
}

// probeKeyCurrentTx reports whether the probe identity still names a live
// endpoint source: same export epoch, same instance generation, and the
// import's current first contract port.
func probeKeyCurrentTx(ctx context.Context, tx *sql.Tx, key ProbeKey) (bool, error) {
	rows, err := tx.QueryContext(ctx, `SELECT i.ports_json,ie.instance_generation FROM endpoint_sources es
		JOIN import_endpoints ie ON ie.import_id=es.import_id AND ie.uid=es.endpoint_uid
		JOIN imports i ON i.id=es.import_id
		WHERE es.source_cluster=? AND es.service_uid=? AND es.export_epoch=? AND es.endpoint_uid=?`,
		key.SourceCluster, key.ServiceUID, key.ExportEpoch, key.EndpointUID)
	if err != nil {
		return false, fmt.Errorf("check probe currency: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var portsJSON string
		var generation int64
		if err := rows.Scan(&portsJSON, &generation); err != nil {
			return false, fmt.Errorf("scan probe currency: %w", err)
		}
		if generation != key.InstanceGeneration {
			continue
		}
		var ports []PortContract
		if err := unmarshalJSON(portsJSON, &ports); err != nil {
			return false, err
		}
		canonical := CanonicalPorts(ports)
		if len(canonical) > 0 && canonical[0].Name == key.PortName {
			return true, nil
		}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("iterate probe currency: %w", err)
	}
	return false, nil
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

func (s *Store) latestProbeForEndpoint(ctx context.Context, importID, endpointUID string, generation int64) (*ProbeResult, error) {
	var encoded string
	err := s.db.QueryRowContext(ctx, `SELECT p.result_json FROM probes p
		JOIN endpoint_sources es ON es.source_cluster=p.source_cluster AND es.service_uid=p.service_uid AND es.export_epoch=p.export_epoch
		WHERE es.import_id=? AND es.endpoint_uid=? AND p.endpoint_uid=? AND p.instance_generation=?
		ORDER BY p.checked_at DESC LIMIT 1`, importID, endpointUID, endpointUID, generation).Scan(&encoded)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read endpoint probe: %w", err)
	}
	var result ProbeResult
	if err := unmarshalJSON(encoded, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func (s *Store) ProbeTargets(ctx context.Context, key ServiceKey) ([]struct {
	ProbeKey ProbeKey
	Host     string
	Port     PortContract
}, error) {
	imported, err := s.Import(ctx, key)
	if err != nil {
		return nil, err
	}
	if len(imported.Ports) == 0 {
		return nil, fmt.Errorf("import has no port contract")
	}
	port := imported.Ports[0]
	targets := make([]struct {
		ProbeKey ProbeKey
		Host     string
		Port     PortContract
	}, 0)
	for _, endpoint := range imported.Endpoints {
		rows, err := s.db.QueryContext(ctx, `SELECT source_cluster,service_uid,export_epoch FROM endpoint_sources
			WHERE import_id=? AND endpoint_uid=? ORDER BY source_cluster`, imported.ID, endpoint.UID)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var source, serviceUID string
			var epoch int64
			if err := rows.Scan(&source, &serviceUID, &epoch); err != nil {
				rows.Close()
				return nil, err
			}
			targets = append(targets, struct {
				ProbeKey ProbeKey
				Host     string
				Port     PortContract
			}{
				ProbeKey: ProbeKey{SourceCluster: source, ServiceUID: serviceUID, ExportEpoch: epoch,
					EndpointUID: endpoint.UID, InstanceGeneration: endpoint.InstanceGeneration, PortName: port.Name},
				Host: endpoint.Host, Port: port,
			})
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return targets, nil
}
