// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/snapshot/bootstrap"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/writelease"
	"github.com/pingcap/tidb/pkg/kv"
)

const ServiceName = "snapshot"

type Repository interface {
	bootstrap.Repository
	Bind(context.Context, common.ChangeFeedID, uint64, *protocol.State, string) error
}

// StorageGetter borrows server-owned storage; snapshot execution must never close it.
type StorageGetter func(context.Context, string) (kv.Storage, error)

type execution struct {
	epoch  uint64
	cancel context.CancelFunc
	done   chan struct{}
}

// Service ties each local snapshot to the maintainer epoch and joins it on shutdown.
type Service struct {
	localAddr string
	repo      Repository
	storage   StorageGetter
	mu        sync.Mutex
	closed    bool
	jobs      map[common.ChangeFeedID]*execution
}

func NewService(localAddr string, repo Repository, storage StorageGetter) *Service {
	return &Service{
		localAddr: localAddr,
		repo:      repo,
		storage:   storage,
		jobs:      make(map[common.ChangeFeedID]*execution),
	}
}

func (s *Service) Name() string { return ServiceName }

func (s *Service) Run(ctx context.Context) error {
	<-ctx.Done()
	s.stop()
	return nil
}

func (s *Service) stop() []*execution {
	s.mu.Lock()
	s.closed = true
	jobs := make([]*execution, 0, len(s.jobs))
	for _, j := range s.jobs {
		j.cancel()
		jobs = append(jobs, j)
	}
	s.mu.Unlock()
	return jobs
}

func (s *Service) Close(ctx context.Context) error {
	for _, j := range s.stop() {
		select {
		case <-j.done:
		case <-ctx.Done():
			return protocol.Wrap(ctx.Err())
		}
	}
	return nil
}

// Short retries absorb transient etcd outages. Ownership errors fence immediately.
func retryMetadata(ctx context.Context, op func() error) error {
	for attempt := 0; ; attempt++ {
		err := op()
		if attempt == 2 || (!errors.IsRetryableEtcdError(err) && !errors.Is(err, context.DeadlineExceeded)) {
			return err
		}
		select {
		case <-ctx.Done():
			return protocol.Wrap(ctx.Err())
		case <-time.After(time.Duration(attempt+1) * 200 * time.Millisecond):
		}
	}
}

func (s *Service) load(ctx context.Context, cfg *config.ChangefeedConfig) (state *protocol.State, err error) {
	err = retryMetadata(ctx, func() error {
		var e error
		state, e = s.repo.LoadSnapshot(ctx, cfg.ChangefeedID, cfg.Epoch)
		return e
	})
	return
}

// Admit only one writer per changefeed. A new epoch can cancel its
// predecessor, but must wait for it to drain before reusing the local files.
func (s *Service) register(ctx context.Context, id common.ChangeFeedID, next *execution) error {
	for {
		if err := ctx.Err(); err != nil {
			return protocol.Wrap(err)
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return protocol.Invalid("snapshot service stopped")
		}
		previous := s.jobs[id]
		if previous == nil {
			s.jobs[id] = next
			s.mu.Unlock()
			return nil
		}
		s.mu.Unlock()
		if previous.epoch > next.epoch {
			return protocol.Invalid("stale snapshot owner")
		}
		if previous.epoch < next.epoch {
			previous.cancel()
		}
		select {
		case <-previous.done:
		case <-ctx.Done():
			return protocol.Wrap(ctx.Err())
		}
	}
}

// Bootstrap binds each snapshot to the local maintainer. Preserve the frozen
// source and SQL receipts across a move, but never trust another node's disk.
func (s *Service) Bootstrap(ctx context.Context, cfg *config.ChangefeedConfig, keyspace uint32) error {
	ctx, cancel := context.WithCancel(ctx)
	job := &execution{epoch: cfg.Epoch, cancel: cancel, done: make(chan struct{})}
	if err := s.register(ctx, cfg.ChangefeedID, job); err != nil {
		cancel()
		return err
	}
	var watcher sync.WaitGroup
	defer func() {
		cancel()
		watcher.Wait()
		s.mu.Lock()
		delete(s.jobs, cfg.ChangefeedID)
		close(job.done)
		s.mu.Unlock()
	}()
	state, err := s.load(ctx, cfg)
	if err != nil {
		return err
	}
	if state != nil && state.Phase == "SNAPSHOT_COMMITTED" {
		return nil
	}
	// After commit only incremental replication uses the current configuration.
	if err := Validate(cfg); err != nil {
		return err
	}
	if state == nil {
		id := uuid.NewString()
		state = &protocol.State{Generation: id, SnapshotID: id, SnapshotTS: cfg.StartTS, Phase: "PREPARING"}
	}
	if previous := state.Executor; previous != s.localAddr {
		state.Executor = s.localAddr
		state.SpecRef = protocol.ObjectRef{}
		state.PlanRef = protocol.ObjectRef{}
		state.Cursor = ""
		state.Applied, state.Total, state.Phase = 0, 0, "PREPARING"
		if err = retryMetadata(ctx, func() error { return s.repo.Bind(ctx, cfg.ChangefeedID, cfg.Epoch, state, previous) }); err != nil {
			return err
		}
	}
	watcher.Go(func() { s.watch(ctx, cfg, cancel) })
	return s.execute(ctx, cfg, keyspace)
}

// The maintainer context covers ordinary shutdown. Check durable ownership
// independently in case the coordinator has fenced this node.
func (s *Service) watch(ctx context.Context, cfg *config.ChangefeedConfig, stop context.CancelFunc) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			check, cancel := context.WithTimeout(ctx, 5*time.Second)
			state, err := s.load(check, cfg)
			cancel()
			if err != nil || state == nil || state.Executor != s.localAddr {
				stop()
				return
			}
		}
	}
}

func (s *Service) execute(ctx context.Context, cfg *config.ChangefeedConfig, keyspace uint32) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	server := config.GetGlobalServerConfig()
	dir := snapshotDir(server.DataDir, cfg.ChangefeedID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return protocol.Wrap(err)
	}
	statistics := metrics.NewSnapshotStatistics(cfg.ChangefeedID.Keyspace(), cfg.ChangefeedID.Name())
	statistics.Start("overall")
	defer statistics.Finish("overall")
	bundle, spans, err := s.freezeSchema(ctx, cfg)
	if err != nil {
		return err
	}
	destination, err := json.Marshal(struct {
		URI           string
		Sink          *config.SinkConfig
		TimeZone      string
		CaseSensitive bool
	}{destinationIdentity(cfg.SinkURI), cfg.SinkConfig, cfg.TimeZone, cfg.CaseSensitive})
	if err != nil {
		return protocol.Wrap(err)
	}
	statistics.Set("inflight_bytes", 0)
	statistics.Set("write_memory_quota_per_worker_bytes", float64(cfg.Snapshot.InflightLimit()))
	statistics.Set("write_memory_quota_bytes", float64(cfg.Snapshot.InflightLimit())*float64(cfg.Snapshot.ApplyConcurrency()))
	statistics.Set("disk_quota_bytes", float64(cfg.Snapshot.DiskLimit()))
	uri, err := url.Parse(cfg.SinkURI)
	if err != nil {
		return protocol.Invalid("invalid snapshot sink URI")
	}
	gate, _ := appcontext.TryGetService[*writelease.Gate](appcontext.CaptureWriteGate)
	var writer *Writer
	var mysqlTarget *mysqlTarget
	scheme := config.GetScheme(uri)
	if scheme == config.KafkaScheme || scheme == config.KafkaSSLScheme {
		writer, err = newKafkaWriter(ctx, cfg, uri, gate, statistics)
	} else if config.IsMySQLCompatibleScheme(scheme) {
		writer, mysqlTarget, err = newMySQLWriter(ctx, cfg, uri, gate, statistics)
	} else {
		writer, err = newStorageWriter(ctx, cfg, keyspace, gate, statistics)
	}
	if err != nil {
		statistics.Error("overall")
		return err
	}
	defer writer.Close()
	go func() {
		select {
		case <-ctx.Done():
		case <-writer.sinkStopped:
			if writer.sinkErr != nil {
				cancel()
			}
		}
	}()
	ctl := bootstrap.Controller{
		Statistics:        statistics,
		DestinationDigest: protocol.Digest(destination),
		ID:                cfg.ChangefeedID,
		Epoch:             cfg.Epoch,
		TS:                cfg.StartTS,
		Keyspace:          keyspace,
		Config:            cfg.Snapshot,
		ArtifactDir:       dir,
		CSEBinary:         server.SnapshotCSEBinary,
		MinFreeBytes:      server.SnapshotMinFreeBytes,
		Repository:        s.repo,
		Executor:          s.localAddr,
		Capture:           writer,
		PublishSchema:     writer.publishSchema,
		Freeze: func() (bootstrap.SchemaBundle, []protocol.Span, error) {
			return bundle, spans, nil
		},
	}
	if mysqlTarget != nil {
		ctl.CheckTarget, ctl.PrepareTarget = mysqlTarget.checkEmpty, mysqlTarget.prepare
	}
	err = ctl.Run(ctx)
	if err != nil {
		statistics.Error("overall")
	}
	select {
	case <-writer.sinkStopped:
		if writer.sinkErr != nil {
			return writer.sinkErr
		}
	default:
	}
	return err
}

func (s *Service) freezeSchema(ctx context.Context, cfg *config.ChangefeedConfig) (bootstrap.SchemaBundle, []protocol.Span, error) {
	storage, err := s.storage(ctx, cfg.ChangefeedID.Keyspace())
	if err != nil {
		return bootstrap.SchemaBundle{}, nil, err
	}
	// TiDB's driver caches clients across OpenWithOptions calls. Their lifetime
	// belongs to KeyspaceManager, including after this snapshot has completed.
	return FreezeSchema(ctx, storage, cfg.StartTS, cfg)
}

func snapshotDir(dataDir string, id common.ChangeFeedID) string {
	return filepath.Join(dataDir, "snapshot", id.ID().String())
}

// TryStop participates in the existing cascade-close handshake. An old
// maintainer must not interrupt a job adopted by a newer owner.
func (s *Service) TryStop(id common.ChangeFeedID, epoch uint64, removed bool) bool {
	s.mu.Lock()
	job := s.jobs[id]
	s.mu.Unlock()
	if job != nil {
		if job.epoch > epoch {
			return true
		}
		job.cancel()
		// Bootstrap unregisters the job only after all workers exit.
		return false
	}
	if removed {
		metrics.RemoveSnapshotMetrics(id.Keyspace(), id.Name())
		// Removal is permanent. Include artifacts left by previous processes,
		// and let the close handshake retry failed cleanup.
		if err := os.RemoveAll(snapshotDir(config.GetGlobalServerConfig().DataDir, id)); err != nil {
			return false
		}
	}
	return true
}

// Keep the destination and output options frozen across password rotations.
// In particular, do not erase the endpoint or topic when masking credentials.
func destinationIdentity(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	if u.User != nil {
		u.User = url.User(u.User.Username())
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return raw
	}
	for _, key := range []string{
		"password", "sasl-password", "access-key", "secret-access-key", "access-key-id",
		"secret-key", "session-token", "sig", "sas-token", "account-key",
	} {
		q.Del(key)
	}
	u.RawQuery = q.Encode()
	return u.String()
}
