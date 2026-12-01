package probe_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"servicefederator/internal/probe"
	"servicefederator/internal/store"
)

func TestPlanBatchPrefersOldestLeaseAndRotatesServices(t *testing.T) {
	now := time.Now().UTC()
	keyA := store.ServiceKey{Namespace: "default", Name: "alpha"}
	keyB := store.ServiceKey{Namespace: "default", Name: "beta"}
	keyC := store.ServiceKey{Namespace: "default", Name: "gamma"}
	target := func(key store.ServiceKey, uid string, probed bool, lease time.Time) store.ProbeTarget {
		return store.ProbeTarget{ImportKey: key, Probed: probed, LeaseUntil: lease,
			Key: store.ProbeKey{SourceCluster: "east", ServiceUID: key.Name + "-uid", ExportEpoch: 1, EndpointUID: uid, InstanceGeneration: 1, PortName: "http"}}
	}
	targets := []store.ProbeTarget{
		target(keyA, "a1", true, now.Add(-50*time.Second)),
		target(keyA, "a2", true, now.Add(-40*time.Second)),
		target(keyA, "a3", true, now.Add(-30*time.Second)),
		target(keyB, "b1", false, time.Time{}),
		target(keyB, "b2", true, now.Add(-10*time.Second)),
		target(keyC, "c1", true, now.Add(time.Minute)),
	}
	batch := probe.PlanBatch(targets, now, 4)
	var order []string
	for _, item := range batch {
		order = append(order, item.Key.EndpointUID)
	}
	want := []string{"b1", "a1", "a2", "b2"}
	if strings.Join(order, ",") != strings.Join(want, ",") {
		t.Fatalf("batch order=%v want=%v", order, want)
	}
	if batch := probe.PlanBatch(targets, now, 0); batch != nil {
		t.Fatalf("zero batch size produced work: %v", batch)
	}
	if batch := probe.PlanBatch(targets, now, 100); len(batch) != 5 {
		t.Fatalf("oversized batch should contain every due target, got %d", len(batch))
	}
}

func TestPlanBatchGivesEveryServiceAShare(t *testing.T) {
	now := time.Now().UTC()
	keyA := store.ServiceKey{Namespace: "default", Name: "alpha"}
	keyB := store.ServiceKey{Namespace: "default", Name: "beta"}
	var targets []store.ProbeTarget
	for i := 0; i < 50; i++ {
		targets = append(targets, store.ProbeTarget{ImportKey: keyA, Probed: true, LeaseUntil: now.Add(time.Duration(-100+i) * time.Second),
			Key: store.ProbeKey{SourceCluster: "east", ServiceUID: "alpha-uid", ExportEpoch: 1, EndpointUID: fmt.Sprintf("a-%d", i), InstanceGeneration: 1, PortName: "http"}})
	}
	targets = append(targets, store.ProbeTarget{ImportKey: keyB, Probed: true, LeaseUntil: now.Add(-time.Second),
		Key: store.ProbeKey{SourceCluster: "east", ServiceUID: "beta-uid", ExportEpoch: 1, EndpointUID: "b-1", InstanceGeneration: 1, PortName: "http"}})
	batch := probe.PlanBatch(targets, now, 10)
	if len(batch) != 10 {
		t.Fatalf("batch size=%d want=10", len(batch))
	}
	var fromA, fromB int
	for _, item := range batch {
		if item.ImportKey == keyA {
			fromA++
		} else {
			fromB++
		}
	}
	if fromB != 1 || fromA != 9 {
		t.Fatalf("late service starved: alpha=%d beta=%d", fromA, fromB)
	}
}

func TestSchedulerBoundsConcurrency(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	var inflight, arrivals atomic.Int32
	var maxSeen atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current := inflight.Add(1)
		for {
			peak := maxSeen.Load()
			if current <= peak || maxSeen.CompareAndSwap(peak, current) {
				break
			}
		}
		time.Sleep(75 * time.Millisecond)
		inflight.Add(-1)
		arrivals.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	endpoints := make([]store.Endpoint, 0, 6)
	for i := 0; i < 6; i++ {
		uid := fmt.Sprintf("ep-%d", i)
		endpoints = append(endpoints, store.Endpoint{UID: uid, ServiceUID: "catalog-uid", Host: "127.0.0.1", InstanceGeneration: 1})
	}
	applyExport(t, database, "east", 1, store.ServiceKey{Namespace: "default", Name: "catalog"}, "catalog-uid", 1, 1, serverPort(t, server), endpoints...)
	scheduler := probe.NewScheduler(database, probe.New(database, time.Second, 15*time.Second),
		probe.SchedulerConfig{Interval: 5 * time.Millisecond, Batch: 64, Workers: 2}, discardLogger())
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		scheduler.Run(runCtx)
		close(done)
	}()
	waitFor(t, 5*time.Second, func() bool { return arrivals.Load() == 6 && probeCount(t, database) == 6 }, "all endpoints probed")
	cancel()
	<-done
	if got := maxSeen.Load(); got != 2 {
		t.Fatalf("concurrent probes=%d want=2", got)
	}
	targets, err := database.ProbeScheduleTargets(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range targets {
		result, err := database.Probe(ctx, target.Key)
		if err != nil || !result.Healthy {
			t.Fatalf("endpoint %s not healthy after scheduling: %+v err=%v", target.Key.EndpointUID, result, err)
		}
	}
}

func TestSchedulerCancelsStaleTaskImmediately(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	entered := make(chan struct{})
	cancelled := make(chan struct{})
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(entered)
			<-r.Context().Done()
			close(cancelled)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	key := store.ServiceKey{Namespace: "default", Name: "catalog"}
	oldEndpoint := store.Endpoint{UID: "ep-1", ServiceUID: "catalog-uid", Host: "127.0.0.1", InstanceGeneration: 1}
	applyExport(t, database, "east", 1, key, "catalog-uid", 1, 1, serverPort(t, server), oldEndpoint)
	scheduler := probe.NewScheduler(database, probe.New(database, time.Second, 15*time.Second),
		probe.SchedulerConfig{Interval: 5 * time.Millisecond, Batch: 8, Workers: 4}, discardLogger())
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		scheduler.Run(runCtx)
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("first probe never reached the server")
	}
	newEndpoint := store.Endpoint{UID: "ep-1", ServiceUID: "catalog-uid", Host: "127.0.0.1", InstanceGeneration: 2}
	applyExport(t, database, "east", 2, key, "catalog-uid", 2, 2, serverPort(t, server), newEndpoint)
	select {
	case <-cancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("stale probe task was not cancelled after the generation change")
	}
	oldKey := store.ProbeKey{SourceCluster: "east", ServiceUID: "catalog-uid", ExportEpoch: 1, EndpointUID: "ep-1", InstanceGeneration: 1, PortName: "http"}
	if _, err := database.Probe(ctx, oldKey); err == nil {
		t.Fatal("cancelled task persisted a health result for the old generation")
	}
	newKey := store.ProbeKey{SourceCluster: "east", ServiceUID: "catalog-uid", ExportEpoch: 2, EndpointUID: "ep-1", InstanceGeneration: 2, PortName: "http"}
	waitFor(t, 3*time.Second, func() bool {
		result, err := database.Probe(ctx, newKey)
		return err == nil && result.Healthy
	}, "new generation probed and healthy")
}

func TestSchedulerRestoresPrioritiesAfterRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	database := openStoreAt(t, path, "consumer")
	var mu sync.Mutex
	var arrivals []string
	serverFor := func(name string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			arrivals = append(arrivals, name)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		}))
	}
	alphaServer := serverFor("alpha")
	defer alphaServer.Close()
	betaServer := serverFor("beta")
	defer betaServer.Close()
	gammaServer := serverFor("gamma")
	defer gammaServer.Close()
	now := time.Now().UTC()
	services := []struct {
		name       string
		sequence   int64
		server     *httptest.Server
		leaseUntil time.Time
	}{
		{"alpha", 1, alphaServer, now.Add(-time.Hour)},
		{"beta", 2, betaServer, now.Add(-10 * time.Second)},
		{"gamma", 3, gammaServer, now.Add(time.Hour)},
	}
	for _, service := range services {
		key := store.ServiceKey{Namespace: "default", Name: service.name}
		endpoint := store.Endpoint{UID: service.name + "-1", ServiceUID: service.name + "-uid", Host: "127.0.0.1", InstanceGeneration: 1}
		applyExport(t, database, "east", service.sequence, key, service.name+"-uid", 1, 1, serverPort(t, service.server), endpoint)
		probeKey := store.ProbeKey{SourceCluster: "east", ServiceUID: service.name + "-uid", ExportEpoch: 1, EndpointUID: service.name + "-1", InstanceGeneration: 1, PortName: "http"}
		if err := database.SaveProbe(ctx, store.ProbeResult{Key: probeKey, Healthy: true, CheckedAt: service.leaseUntil.Add(-15 * time.Second), LeaseUntil: service.leaseUntil}); err != nil {
			t.Fatal(err)
		}
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openStoreAt(t, path, "consumer")
	scheduler := probe.NewScheduler(reopened, probe.New(reopened, time.Second, 15*time.Second),
		probe.SchedulerConfig{Interval: 5 * time.Millisecond, Batch: 1, Workers: 1}, discardLogger())
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		scheduler.Run(runCtx)
		close(done)
	}()
	waitFor(t, 5*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(arrivals) >= 2
	}, "expired leases re-probed in deadline order")
	cancel()
	<-done
	mu.Lock()
	defer mu.Unlock()
	if len(arrivals) != 2 || arrivals[0] != "alpha" || arrivals[1] != "beta" {
		t.Fatalf("restart did not restore persisted priorities: %v", arrivals)
	}
}

func openStore(t *testing.T, cluster string) *store.Store {
	t.Helper()
	return openStoreAt(t, filepath.Join(t.TempDir(), "state.db"), cluster)
}

func openStoreAt(t *testing.T, path, cluster string) *store.Store {
	t.Helper()
	database, err := store.Open(context.Background(), path, cluster)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	return database
}

func applyExport(t *testing.T, database *store.Store, source string, sequence int64, key store.ServiceKey, serviceUID string, epoch, generation int64, targetPort int, endpoints ...store.Endpoint) {
	t.Helper()
	record := store.ExportRecord{ID: fmt.Sprintf("%s:%s:%d", source, serviceUID, epoch), SourceCluster: source, ServiceUID: serviceUID,
		Namespace: key.Namespace, Name: key.Name, Epoch: epoch, Generation: generation,
		Ports:     []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: targetPort}},
		Endpoints: endpoints}
	var err error
	record.Digest, err = record.CalculateDigest()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Receive(context.Background(), source, []store.Envelope{{PeerID: database.ClusterID(), Sequence: sequence, Record: record}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := database.ApplyInbox(context.Background(), source, sequence); err != nil {
		t.Fatal(err)
	}
}

func serverPort(t *testing.T, server *httptest.Server) int {
	t.Helper()
	_, portText, err := net.SplitHostPort(strings.TrimPrefix(server.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	return port
}

func probeCount(t *testing.T, database *store.Store) int {
	t.Helper()
	var count int
	if err := database.DB().QueryRowContext(context.Background(), `SELECT COUNT(*) FROM probes`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func waitFor(t *testing.T, timeout time.Duration, condition func() bool, message string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s: %s", timeout, message)
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
