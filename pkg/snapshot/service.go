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
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/snapshot/bootstrap"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/writelease"
	"github.com/pingcap/tidb/pkg/kv"
)

const (
	ServiceName  = "snapshot"
	controlTopic = "snapshot-control"
)

type (
	Nodes      interface{ GetAliveNodes() map[node.ID]*node.Info }
	Repository interface {
		bootstrap.Repository
		Bind(context.Context, common.ChangeFeedID, uint64, *protocol.State, string) error
	}
)

// StorageGetter borrows server-owned storage; snapshot execution must never close it.
type (
	StorageGetter func(context.Context, string) (kv.Storage, error)
	request       struct {
		Config   *config.ChangefeedConfig
		Keyspace uint32
	}
)

type response struct {
	Done  bool
	Error string
}
type execution struct {
	epoch  uint64
	cancel context.CancelFunc
	done   chan struct{}
	err    error
	seen   time.Time
}

// Service is CDC-owned: MessageCenter only transports start/status heartbeats.
// Data and task pages stay on the executor; no external management process runs.
type Service struct {
	ctx     context.Context
	self    *node.Info
	nodes   Nodes
	repo    Repository
	mc      messaging.MessageCenter
	storage StorageGetter
	mu      sync.Mutex
	closed  bool
	jobs    map[common.ChangeFeedID]*execution
	waiters map[string]chan response
}

func NewService(
	ctx context.Context,
	self *node.Info,
	nodes Nodes,
	repo Repository,
	mc messaging.MessageCenter,
	storage StorageGetter,
) *Service {
	s := &Service{
		ctx:     ctx,
		self:    self,
		nodes:   nodes,
		repo:    repo,
		mc:      mc,
		storage: storage,
		jobs:    make(map[common.ChangeFeedID]*execution),
		waiters: make(map[string]chan response),
	}
	mc.RegisterHandler(controlTopic, s.handle)
	return s
}
func (s *Service) Name() string                  { return ServiceName }
func (s *Service) Run(ctx context.Context) error { <-ctx.Done(); return nil }
func (s *Service) Close(ctx context.Context) error {
	s.mc.DeRegisterHandler(controlTopic)
	s.mu.Lock()
	s.closed = true
	jobs := make([]*execution, 0, len(s.jobs))
	for _, j := range s.jobs {
		j.cancel()
		jobs = append(jobs, j)
	}
	s.mu.Unlock()
	for _, j := range jobs {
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

// Bootstrap is the only maintainer entry point. It waits for the original executor
// through node-manager's grace period and only then rebinds to this CDC.
func (s *Service) Bootstrap(ctx context.Context, cfg *config.ChangefeedConfig, keyspace uint32) error {
	if err := Validate(cfg); err != nil {
		return err
	}
	var placement Placement
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		state, err := s.load(ctx, cfg)
		if err != nil {
			return err
		}
		if state != nil && state.Phase == "SNAPSHOT_COMMITTED" {
			return nil
		}
		if state == nil {
			id := uuid.NewString()
			state = &protocol.State{Generation: id, SnapshotID: id, SnapshotTS: cfg.StartTS, Phase: "PREPARING"}
		}
		target, bind := placement.Select(time.Now(), state.Executor, s.self, s.nodes.GetAliveNodes())
		if target != nil {
			if bind {
				old := state.Executor
				state.Executor = target.AdvertiseAddr
				// Local receipts cannot be read on another node. Re-export the same frozen
				// snapshot there, allowing duplicates, with no dependency on the lost disk.
				if old != "" && old != state.Executor {
					state.SpecRef = protocol.ObjectRef{}
					state.PlanRef = protocol.ObjectRef{}
					state.Cursor = ""
					state.Applied = 0
					state.Total = 0
					state.Phase = "PREPARING"
				}
				if err = retryMetadata(ctx, func() error { return s.repo.Bind(ctx, cfg.ChangefeedID, cfg.Epoch, state, old) }); err != nil {
					return err
				}
			}
			res, err := s.poll(ctx, target.ID, request{cfg, keyspace})
			if err == nil {
				if res.Error != "" {
					return protocol.Invalid("%s", res.Error)
				}
				if res.Done {
					return nil
				}
			}
			// A transient transport failure doesn't change executor ownership. If the
			// node disappears, NodeManager starts the 60-second relocation timer.
		}
		select {
		case <-ctx.Done():
			return protocol.Wrap(ctx.Err())
		case <-ticker.C:
		}
	}
}

func (s *Service) poll(ctx context.Context, target node.ID, req request) (response, error) {
	if target == s.self.ID {
		return s.status(req), nil
	}
	id := uuid.NewString()
	ch := make(chan response, 1)
	s.mu.Lock()
	s.waiters[id] = ch
	s.mu.Unlock()
	defer func() { s.mu.Lock(); delete(s.waiters, id); s.mu.Unlock() }()
	payload, err := json.Marshal(req)
	if err != nil {
		return response{}, protocol.Wrap(err)
	}
	if err = s.mc.SendCommand(messaging.NewSingleTargetMessage(target, controlTopic, &protocol.Message{
		RequestID: id,
		Payload:   payload,
	})); err != nil {
		return response{}, err
	}
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case r := <-ch:
		return r, nil
	case <-ctx.Done():
		return response{}, protocol.Wrap(ctx.Err())
	case <-timer.C:
		return response{}, protocol.Invalid("snapshot status timeout")
	}
}

func (s *Service) handle(_ context.Context, msg *messaging.TargetMessage) error {
	if msg == nil || msg.Type != messaging.TypeSnapshot || len(msg.Message) != 1 {
		return protocol.Invalid("invalid snapshot control envelope")
	}
	m, ok := msg.Message[0].(*protocol.Message)
	if !ok || m == nil {
		return protocol.Invalid("invalid snapshot control payload")
	}
	if m.Response {
		var r response
		if err := json.Unmarshal(m.Payload, &r); err != nil {
			return protocol.Wrap(err)
		}
		s.mu.Lock()
		if ch := s.waiters[m.RequestID]; ch != nil {
			select {
			case ch <- r:
			default:
			}
		}
		s.mu.Unlock()
		return nil
	}
	var req request
	if err := json.Unmarshal(m.Payload, &req); err != nil {
		return protocol.Wrap(err)
	}
	if req.Config == nil {
		return protocol.Invalid("missing snapshot configuration")
	}
	r := s.status(req)
	b, err := json.Marshal(r)
	if err != nil {
		return protocol.Wrap(err)
	}
	return s.mc.SendCommand(messaging.NewSingleTargetMessage(msg.From, controlTopic, &protocol.Message{
		RequestID: m.RequestID,
		Response:  true,
		Payload:   b,
	}))
}

func (s *Service) status(req request) response {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return response{Error: "snapshot service stopped"}
	}
	cfg := req.Config
	j := s.jobs[cfg.ChangefeedID]
	if j != nil && j.epoch != cfg.Epoch {
		if j.epoch > cfg.Epoch {
			return response{Error: "stale snapshot owner"}
		}
		j.cancel()
		select {
		case <-j.done:
			delete(s.jobs, cfg.ChangefeedID)
			j = nil
		default:
			return response{}
		}
	}
	if j == nil {
		ctx, cancel := context.WithCancel(s.ctx)
		j = &execution{epoch: cfg.Epoch, cancel: cancel, done: make(chan struct{}), seen: time.Now()}
		s.jobs[cfg.ChangefeedID] = j
		go func() {
			j.err = s.execute(ctx, req)
			close(j.done)
			cancel()
			// Expire unobserved completions when the maintainer leaves or reads the commit directly.
			time.AfterFunc(time.Minute, func() {
				s.mu.Lock()
				defer s.mu.Unlock()
				if s.jobs[cfg.ChangefeedID] == j {
					delete(s.jobs, cfg.ChangefeedID)
				}
			})
		}()
		go s.watch(ctx, cfg, j)
	}
	j.seen = time.Now()
	select {
	case <-j.done:
		delete(s.jobs, cfg.ChangefeedID)
		if errors.Is(j.err, context.Canceled) {
			return response{}
		}
		if j.err != nil {
			return response{Error: j.err.Error()}
		}
		return response{Done: true}
	default:
		return response{}
	}
}

func (s *Service) watch(ctx context.Context, cfg *config.ChangefeedConfig, j *execution) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-j.done:
			return
		case <-ticker.C:
			check, cancel := context.WithTimeout(ctx, 5*time.Second)
			state, err := s.load(check, cfg)
			cancel()
			s.mu.Lock()
			expired := time.Since(j.seen) > 15*time.Second
			if expired || err != nil || state == nil || state.Executor != s.self.AdvertiseAddr {
				j.cancel()
				s.mu.Unlock()
				return
			}
			s.mu.Unlock()
		}
	}
}

func (s *Service) execute(ctx context.Context, req request) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cfg := req.Config
	if err := Validate(cfg); err != nil {
		return err
	}
	state, err := s.load(ctx, cfg)
	if err != nil {
		return err
	}
	if state != nil && state.Phase == "SNAPSHOT_COMMITTED" {
		return nil
	}
	if state == nil || state.Executor != s.self.AdvertiseAddr {
		return protocol.Invalid("snapshot executor fenced")
	}
	server := config.GetGlobalServerConfig()
	dir := snapshotDir(server.DataDir, cfg.ChangefeedID)
	if err = os.MkdirAll(dir, 0o700); err != nil {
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
		writer, err = newStorageWriter(ctx, cfg, req.Keyspace, gate, statistics)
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
		Keyspace:          req.Keyspace,
		Config:            cfg.Snapshot,
		ArtifactDir:       dir,
		CSEBinary:         server.SnapshotCSEBinary,
		MinFreeBytes:      server.SnapshotMinFreeBytes,
		Repository:        s.repo,
		Executor:          s.self.AdvertiseAddr,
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
	if err == nil {
		statistics.Finish("apply")
	} else {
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
	if j := s.jobs[id]; j != nil {
		if j.epoch > epoch {
			s.mu.Unlock()
			return true
		}
		j.cancel()
		select {
		case <-j.done:
			delete(s.jobs, id)
		default:
			s.mu.Unlock()
			return false
		}
	}
	s.mu.Unlock()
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
