package probe

import (
	"context"
	"log/slog"
	"sort"
	"sync"
	"time"

	"servicefederator/internal/store"
)

// SchedulerConfig bounds the renewal load the scheduler may create.
type SchedulerConfig struct {
	// Interval is the planning cycle length. Due work is admitted at most once
	// per cycle, which also paces retries of failing endpoints.
	Interval time.Duration
	// Batch is the maximum number of new probe tasks admitted per cycle.
	Batch int
	// Workers is the maximum number of probes in flight at any moment.
	Workers int
}

// Scheduler renews health leases in bounded batches. Every cycle re-derives
// the due set from the persisted leases, so a restart loses no priority
// information, and a projection change (new export epoch, new instance
// generation, withdrawal) removes stale identities from the plan while their
// in-flight tasks are cancelled.
type Scheduler struct {
	store    *store.Store
	prober   *Prober
	logger   *slog.Logger
	interval time.Duration
	batch    int
	workers  int
	refresh  chan struct{}
	done     chan string
}

func NewScheduler(database *store.Store, prober *Prober, config SchedulerConfig, logger *slog.Logger) *Scheduler {
	if config.Interval <= 0 {
		config.Interval = time.Second
	}
	if config.Batch <= 0 {
		config.Batch = 64
	}
	if config.Workers <= 0 {
		config.Workers = 8
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Scheduler{store: database, prober: prober, logger: logger, interval: config.Interval,
		batch: config.Batch, workers: config.Workers, refresh: make(chan struct{}, 1), done: make(chan string)}
}

// Notify asks the scheduler to replan immediately, for example after a
// reconcile replaced the projection. It never blocks.
func (s *Scheduler) Notify() {
	select {
	case s.refresh <- struct{}{}:
	default:
	}
}

// Run drives planning cycles until the context ends. On return every
// in-flight probe has been cancelled and awaited.
func (s *Scheduler) Run(ctx context.Context) {
	slots := make(chan struct{}, s.workers)
	inflight := make(map[string]context.CancelFunc)
	var wg sync.WaitGroup
	defer func() {
		for _, cancel := range inflight {
			cancel()
		}
		wg.Wait()
	}()
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		s.dispatch(ctx, slots, inflight, &wg)
		select {
		case <-ctx.Done():
			return
		case key := <-s.done:
			delete(inflight, key)
		case <-s.refresh:
		case <-ticker.C:
		}
	}
}

func (s *Scheduler) dispatch(ctx context.Context, slots chan struct{}, inflight map[string]context.CancelFunc, wg *sync.WaitGroup) {
	targets, err := s.store.ProbeScheduleTargets(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.Warn("probe schedule scan failed", "error", err)
		}
		return
	}
	current := make(map[string]struct{}, len(targets))
	for _, target := range targets {
		current[target.Key.String()] = struct{}{}
	}
	for key, cancel := range inflight {
		if _, ok := current[key]; !ok {
			cancel()
			delete(inflight, key)
		}
	}
	candidates := make([]store.ProbeTarget, 0, len(targets))
	for _, target := range targets {
		if _, running := inflight[target.Key.String()]; !running {
			candidates = append(candidates, target)
		}
	}
	for _, target := range PlanBatch(candidates, time.Now().UTC(), s.batch) {
		key := target.Key.String()
		taskCtx, cancel := context.WithCancel(ctx)
		inflight[key] = cancel
		wg.Add(1)
		go func(target store.ProbeTarget) {
			defer wg.Done()
			defer func() {
				select {
				case s.done <- key:
				case <-ctx.Done():
				}
			}()
			s.execute(taskCtx, slots, target)
		}(target)
	}
}

func (s *Scheduler) execute(ctx context.Context, slots chan struct{}, target store.ProbeTarget) {
	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
	case <-ctx.Done():
		return
	}
	result := s.prober.run(ctx, target.Key, target.Host, target.Port)
	if ctx.Err() != nil {
		// Cancelled because the projection superseded this identity or the
		// process is stopping; a cancelled attempt is never a health verdict.
		return
	}
	saved, err := s.store.SaveProbeIfCurrent(context.WithoutCancel(ctx), result)
	if err != nil {
		s.logger.Warn("probe result save failed", "probe", target.Key.String(), "error", err)
		return
	}
	if !saved {
		s.logger.Debug("probe result discarded as stale", "probe", target.Key.String())
	}
}

// PlanBatch selects up to maxBatch due targets. A target is due when it was
// never probed or its persisted lease has expired by now. Selection walks
// services round-robin so one large service cannot starve the others; within
// a service the oldest lease (never probed sorts first) goes first.
func PlanBatch(targets []store.ProbeTarget, now time.Time, maxBatch int) []store.ProbeTarget {
	if maxBatch < 1 {
		return nil
	}
	groups := make(map[store.ServiceKey][]store.ProbeTarget)
	for _, target := range targets {
		if target.Probed && target.LeaseUntil.After(now) {
			continue
		}
		groups[target.ImportKey] = append(groups[target.ImportKey], target)
	}
	for key := range groups {
		sort.Slice(groups[key], func(i, j int) bool {
			left, right := groups[key][i], groups[key][j]
			if !left.LeaseUntil.Equal(right.LeaseUntil) {
				return left.LeaseUntil.Before(right.LeaseUntil)
			}
			return left.Key.String() < right.Key.String()
		})
	}
	var batch []store.ProbeTarget
	for len(batch) < maxBatch && len(groups) > 0 {
		keys := make([]store.ServiceKey, 0, len(groups))
		for key := range groups {
			keys = append(keys, key)
		}
		sort.Slice(keys, func(i, j int) bool {
			left, right := groups[keys[i]][0], groups[keys[j]][0]
			if !left.LeaseUntil.Equal(right.LeaseUntil) {
				return left.LeaseUntil.Before(right.LeaseUntil)
			}
			if keys[i].Namespace != keys[j].Namespace {
				return keys[i].Namespace < keys[j].Namespace
			}
			return keys[i].Name < keys[j].Name
		})
		for _, key := range keys {
			group := groups[key]
			batch = append(batch, group[0])
			if len(group) == 1 {
				delete(groups, key)
			} else {
				groups[key] = group[1:]
			}
			if len(batch) == maxBatch {
				break
			}
		}
	}
	return batch
}
