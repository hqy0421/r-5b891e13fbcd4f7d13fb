package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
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
		endpoint.Health, err = s.latestProbeForEndpoint(ctx, imported.ID, endpoint.UID, endpoint.InstanceGeneration)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return Import{}, err
		}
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
	queries := []struct {
		query  string
		target *int
	}{
		{`SELECT COUNT(*) FROM services`, &summary.Services},
		{`SELECT COUNT(*) FROM peers`, &summary.Peers},
		{`SELECT COUNT(*) FROM inbox WHERE status='received'`, &summary.PendingInbox},
		{`SELECT COUNT(*) FROM imports`, &summary.Imports},
		{`SELECT COUNT(DISTINCT endpoint_uid || ':' || instance_generation) FROM probes WHERE healthy=1 AND lease_until>?`, &summary.HealthyEndpoints},
	}
	for index, item := range queries {
		var err error
		if index == len(queries)-1 {
			err = s.db.QueryRowContext(ctx, item.query, dbTime(time.Now().UTC())).Scan(item.target)
		} else {
			err = s.db.QueryRowContext(ctx, item.query).Scan(item.target)
		}
		if err != nil {
			return StateSummary{}, fmt.Errorf("build state summary: %w", err)
		}
	}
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
