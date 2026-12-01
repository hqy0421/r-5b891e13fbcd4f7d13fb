package store_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"servicefederator/internal/store"
)

func TestFailedProbeDoesNotExtendLease(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	key := store.ProbeKey{SourceCluster: "east", ServiceUID: "catalog", ExportEpoch: 1, EndpointUID: "ep-1", InstanceGeneration: 1, PortName: "http"}
	start := time.Now().UTC().Truncate(time.Millisecond)
	healthy := store.ProbeResult{Key: key, Healthy: true, StatusCode: 200, CheckedAt: start, LeaseUntil: start.Add(15 * time.Second)}
	if err := database.SaveProbe(ctx, healthy); err != nil {
		t.Fatal(err)
	}
	failed := store.ProbeResult{Key: key, Healthy: false, Error: "connection refused", CheckedAt: start.Add(20 * time.Second), LeaseUntil: start.Add(35 * time.Second), FailureCount: 1}
	if err := database.SaveProbe(ctx, failed); err != nil {
		t.Fatal(err)
	}
	stored, err := database.Probe(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Healthy || stored.FailureCount != 1 {
		t.Fatalf("failure not recorded: %+v", stored)
	}
	if !stored.LeaseUntil.Equal(healthy.LeaseUntil) {
		t.Fatalf("failure extended the old lease: got %s want %s", stored.LeaseUntil, healthy.LeaseUntil)
	}
	failedAgain := store.ProbeResult{Key: key, Healthy: false, Error: "connection refused", CheckedAt: start.Add(25 * time.Second), LeaseUntil: start.Add(40 * time.Second), FailureCount: 1}
	if err := database.SaveProbe(ctx, failedAgain); err != nil {
		t.Fatal(err)
	}
	stored, err = database.Probe(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if stored.FailureCount != 2 || !stored.LeaseUntil.Equal(healthy.LeaseUntil) {
		t.Fatalf("consecutive failure changed the lease: %+v", stored)
	}
	recovered := store.ProbeResult{Key: key, Healthy: true, StatusCode: 200, CheckedAt: start.Add(30 * time.Second), LeaseUntil: start.Add(45 * time.Second)}
	if err := database.SaveProbe(ctx, recovered); err != nil {
		t.Fatal(err)
	}
	stored, err = database.Probe(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if !stored.Healthy || stored.FailureCount != 0 || !stored.LeaseUntil.Equal(recovered.LeaseUntil) {
		t.Fatalf("recovery did not reset the lease: %+v", stored)
	}
}

func TestFirstFailedProbeStaysDue(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	key := store.ProbeKey{SourceCluster: "east", ServiceUID: "catalog", ExportEpoch: 1, EndpointUID: "ep-1", InstanceGeneration: 1, PortName: "http"}
	checked := time.Now().UTC()
	failed := store.ProbeResult{Key: key, Healthy: false, Error: "timeout", CheckedAt: checked, LeaseUntil: checked.Add(15 * time.Second), FailureCount: 1}
	if err := database.SaveProbe(ctx, failed); err != nil {
		t.Fatal(err)
	}
	stored, err := database.Probe(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if stored.LeaseUntil.After(stored.CheckedAt) {
		t.Fatalf("first failure granted a fresh lease: %+v", stored)
	}
}

func TestSaveProbeIfCurrentRejectsStaleGeneration(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	applyExport(t, database, "east", "catalog-east", 1, 1, 18081, store.Endpoint{UID: "ep-1", ServiceUID: "catalog-east", Host: "127.0.0.1", InstanceGeneration: 1})
	now := time.Now().UTC()
	current := store.ProbeKey{SourceCluster: "east", ServiceUID: "catalog-east", ExportEpoch: 1, EndpointUID: "ep-1", InstanceGeneration: 1, PortName: "http"}
	saved, err := database.SaveProbeIfCurrent(ctx, store.ProbeResult{Key: current, Healthy: true, CheckedAt: now, LeaseUntil: now.Add(15 * time.Second)})
	if err != nil || !saved {
		t.Fatalf("current probe rejected: saved=%v err=%v", saved, err)
	}
	stale := current
	stale.InstanceGeneration = 2
	saved, err = database.SaveProbeIfCurrent(ctx, store.ProbeResult{Key: stale, Healthy: true, CheckedAt: now, LeaseUntil: now.Add(15 * time.Second)})
	if err != nil || saved {
		t.Fatalf("stale instance generation persisted: saved=%v err=%v", saved, err)
	}
	if _, err := database.Probe(ctx, stale); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("stale probe row exists: %v", err)
	}
	applyExport(t, database, "east", "catalog-east", 2, 2, 19091, store.Endpoint{UID: "ep-1", ServiceUID: "catalog-east", Host: "127.0.0.1", InstanceGeneration: 2})
	saved, err = database.SaveProbeIfCurrent(ctx, store.ProbeResult{Key: current, Healthy: true, CheckedAt: now, LeaseUntil: now.Add(15 * time.Second)})
	if err != nil || saved {
		t.Fatalf("superseded epoch persisted after reprojection: saved=%v err=%v", saved, err)
	}
	next := store.ProbeKey{SourceCluster: "east", ServiceUID: "catalog-east", ExportEpoch: 2, EndpointUID: "ep-1", InstanceGeneration: 2, PortName: "http"}
	saved, err = database.SaveProbeIfCurrent(ctx, store.ProbeResult{Key: next, Healthy: true, CheckedAt: now, LeaseUntil: now.Add(15 * time.Second)})
	if err != nil || !saved {
		t.Fatalf("new incarnation rejected: saved=%v err=%v", saved, err)
	}
}

func TestProbeScheduleTargetsRestorePersistedLeases(t *testing.T) {
	ctx := context.Background()
	path := newDBPath(t)
	database := openStoreAt(t, path, "consumer")
	applyExport(t, database, "east", "catalog-east", 1, 1, 18081,
		store.Endpoint{UID: "ep-1", ServiceUID: "catalog-east", Host: "127.0.0.1", InstanceGeneration: 1},
		store.Endpoint{UID: "ep-2", ServiceUID: "catalog-east", Host: "127.0.0.1", InstanceGeneration: 1})
	lease := time.Now().UTC().Add(-time.Minute).Truncate(time.Millisecond)
	key := store.ProbeKey{SourceCluster: "east", ServiceUID: "catalog-east", ExportEpoch: 1, EndpointUID: "ep-1", InstanceGeneration: 1, PortName: "http"}
	if err := database.SaveProbe(ctx, store.ProbeResult{Key: key, Healthy: true, CheckedAt: lease.Add(-15 * time.Second), LeaseUntil: lease}); err != nil {
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openStoreAt(t, path, "consumer")
	targets, err := reopened.ProbeScheduleTargets(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 2 {
		t.Fatalf("expected 2 schedule targets, got %+v", targets)
	}
	byEndpoint := make(map[string]store.ProbeTarget)
	for _, target := range targets {
		if target.ImportKey != (store.ServiceKey{Namespace: "default", Name: "catalog"}) {
			t.Fatalf("wrong import key: %+v", target)
		}
		if target.Port.TargetPort != 18081 || target.Key.PortName != "http" {
			t.Fatalf("wrong contract port: %+v", target)
		}
		byEndpoint[target.Key.EndpointUID] = target
	}
	if !byEndpoint["ep-1"].Probed || !byEndpoint["ep-1"].LeaseUntil.Equal(lease) {
		t.Fatalf("persisted lease lost across restart: %+v", byEndpoint["ep-1"])
	}
	if byEndpoint["ep-2"].Probed || !byEndpoint["ep-2"].LeaseUntil.IsZero() {
		t.Fatalf("unprobed endpoint gained a lease: %+v", byEndpoint["ep-2"])
	}
}

func applyExport(t *testing.T, database *store.Store, source, serviceUID string, epoch, generation int64, targetPort int, endpoints ...store.Endpoint) {
	t.Helper()
	record := store.ExportRecord{ID: fmt.Sprintf("%s:%s:%d", source, serviceUID, epoch), SourceCluster: source, ServiceUID: serviceUID,
		Namespace: "default", Name: "catalog", Epoch: epoch, Generation: generation,
		Ports:     []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: targetPort}},
		Endpoints: endpoints}
	var err error
	record.Digest, err = record.CalculateDigest()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Receive(context.Background(), source, []store.Envelope{{PeerID: database.ClusterID(), Sequence: epoch, Record: record}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := database.ApplyInbox(context.Background(), source, epoch); err != nil {
		t.Fatal(err)
	}
}
