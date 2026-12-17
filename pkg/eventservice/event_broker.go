// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package eventservice

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/logservice/eventstore"
	"github.com/pingcap/ticdc/logservice/schemastore"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/ordering"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/utils/notifyqueue"
	"github.com/tikv/client-go/v2/oracle"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"
)

const (
	resolvedTsCacheSize = 512
	basicChannelSize    = 2048

	defaultMaxBatchSize            = 128
	defaultFlushResolvedTsInterval = 25 * time.Millisecond

	defaultReportDispatcherStatToStoreInterval = time.Second * 10
	defaultLargeTxnCleanupRetryInterval        = time.Second * 10

	maxReadyEventIntervalSeconds = 10
	// defaultSendResolvedTsInterval use to control whether to send a resolvedTs event to the dispatcher when its scan is skipped.
	defaultSendResolvedTsInterval           = time.Second * 2
	defaultRefreshMinSentResolvedTsInterval = time.Second * 1
	defaultScanSchemaBlockedInterval        = time.Millisecond * 50

	missingQuotaStateTimeout = 2 * time.Minute
)

type schemaBlockedDispatcherBucket struct {
	dispatchers sync.Map // *dispatcherStat -> struct{}
	dirty       atomic.Bool
}

type missingQuotaChangefeedState struct {
	firstSeen    time.Time
	lastSeen     time.Time
	skippedScans uint64
}

type missingQuotaNodeState struct {
	changefeeds map[common.ChangeFeedID]*missingQuotaChangefeedState
}

type scanTaskQueue struct {
	mu    sync.Mutex
	queue *notifyqueue.Queue[scanTask]
}

func newScanTaskQueue() *scanTaskQueue {
	return &scanTaskQueue{queue: notifyqueue.New[scanTask]()}
}

func (q *scanTaskQueue) push(task scanTask) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.queue.Push(task)
}

func (q *scanTaskQueue) pop() (scanTask, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.queue.TryPop()
}

func (q *scanTaskQueue) ready() <-chan struct{} {
	return q.queue.Ready()
}

func (q *scanTaskQueue) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.queue.Len()
}

// eventBroker get event from the eventStore, and send the event to the dispatchers.
// Every TiDB cluster has a eventBroker.
// All span subscriptions and dispatchers of the TiDB cluster are managed by the eventBroker.
type eventBroker struct {
	// tidbClusterID is the ID of the TiDB cluster this eventStore belongs to.
	tidbClusterID uint64
	// eventStore is the source of the events, eventBroker get the events from the eventStore.
	eventStore  eventstore.EventStore
	schemaStore schemastore.SchemaStore
	tz          *time.Location
	timezone    string
	// msgSender is used to send the events to the dispatchers.
	msgSender messaging.MessageSender
	pdClock   pdutil.Clock

	// changefeedMap is used to track the changefeed status.
	changefeedMap sync.Map // common.ChangeFeedID -> *changefeedStatus

	// All the dispatchers that register to the eventBroker. Registration, reset
	// and removal (including timeout cleanup) are serialized by EventService.Run.
	dispatchers sync.Map
	// Count published registrations, including table trigger dispatchers.
	// Removals decrement after store cleanup. EventService.registering covers
	// the gap between removing an old registration and publishing its replacement.
	dispatcherCount atomic.Int64
	// stopping enables cleanup of abandoned registrations that never handshaked.
	stopping atomic.Bool

	// dispatcherID -> dispatcherStat map, track all table trigger dispatchers.
	tableTriggerDispatchers sync.Map

	// dispatcherStat -> struct{}, retains removed/replaced dispatchers whose
	// large transaction spill cleanup needs another attempt.
	pendingLargeTxnCleanup sync.Map

	// scanTaskQueues are unbounded so scheduling never waits for worker capacity.
	scanTaskQueues []*scanTaskQueue

	// messageCh is used to receive message from the scanWorker,
	// and a goroutine is responsible for sending the message to the dispatchers.
	messageCh     []chan *wrapEvent
	redoMessageCh []chan *wrapEvent

	// cancel is used to cancel the goroutines spawned by the eventBroker.
	ctx    context.Context
	cancel context.CancelFunc
	g      *errgroup.Group

	// metricsCollector handles all metrics collection and reporting
	metricsCollector *metricsCollector

	scanRateLimiter  *rate.Limiter
	scanLimitInBytes uint64

	schemaBlockedByKeyspace sync.Map // common.KeyspaceMeta -> *schemaBlockedDispatcherBucket
	// schemaBlockedRetryCh enables the retry ticker lazily. A throughput-only
	// broker should not pay for the low-latency retry loop.
	schemaBlockedRetryCh chan struct{}

	missingQuotaMu  sync.Mutex
	missingQuota    map[node.ID]*missingQuotaNodeState
	hasMissingQuota atomic.Bool
}

func newEventBroker(
	ctx context.Context,
	id uint64,
	eventStore eventstore.EventStore,
	schemaStore schemastore.SchemaStore,
	mc messaging.MessageSender,
	tz *time.Location,
) *eventBroker {
	// These numbers are define by real test result.
	// We noted that:
	// 1. When the number of send message workers is too small, the lag of the resolvedTs keep in a high level.
	// 2. When the number of send message workers is too large, the lag of the resolvedTs has spikes.
	// And when the number of send message workers is x, the lag of the resolvedTs is stable.
	sendMessageWorkerCount := config.DefaultBasicEventHandlerConcurrency
	scanWorkerCount := config.DefaultBasicEventHandlerConcurrency * 4

	sendMessageQueueSize := basicChannelSize * 4

	scanLimitInBytes := config.GetGlobalServerConfig().Debug.EventService.ScanLimitInBytes

	g, ctx := errgroup.WithContext(ctx)
	ctx, cancel := context.WithCancel(ctx)

	// TODO: Retrieve the correct pdClock from the context once multiple upstreams are supported.
	// For now, since there is only one upstream, using the default pdClock is sufficient.
	pdClock := appcontext.GetService[pdutil.Clock](appcontext.DefaultPDClock)
	c := &eventBroker{
		ctx:                     ctx,
		tidbClusterID:           id,
		eventStore:              eventStore,
		pdClock:                 pdClock,
		tz:                      tz,
		timezone:                tz.String(),
		schemaStore:             schemaStore,
		changefeedMap:           sync.Map{},
		dispatchers:             sync.Map{},
		tableTriggerDispatchers: sync.Map{},
		msgSender:               mc,
		scanTaskQueues:          make([]*scanTaskQueue, scanWorkerCount),
		messageCh:               make([]chan *wrapEvent, sendMessageWorkerCount),
		redoMessageCh:           make([]chan *wrapEvent, sendMessageWorkerCount),
		cancel:                  cancel,
		g:                       g,
		scanRateLimiter:         rate.NewLimiter(rate.Limit(scanLimitInBytes), scanLimitInBytes),
		scanLimitInBytes:        uint64(scanLimitInBytes),
		schemaBlockedRetryCh:    make(chan struct{}, 1),
	}

	// Initialize metrics collector
	c.metricsCollector = newMetricsCollector(c)

	for i := 0; i < sendMessageWorkerCount; i++ {
		c.messageCh[i] = make(chan *wrapEvent, sendMessageQueueSize)
		g.Go(func() error {
			return c.runSendMessageWorker(ctx, i, messaging.EventCollectorTopic)
		})
		c.redoMessageCh[i] = make(chan *wrapEvent, sendMessageQueueSize)
		g.Go(func() error {
			return c.runSendMessageWorker(ctx, i, messaging.RedoEventCollectorTopic)
		})
	}

	for i := 0; i < scanWorkerCount; i++ {
		c.scanTaskQueues[i] = newScanTaskQueue()
		g.Go(func() error {
			return c.runScanWorker(ctx, i)
		})
	}

	g.Go(func() error {
		return c.tickTableTriggerDispatchers(ctx)
	})

	g.Go(func() error {
		return c.logUninitializedDispatchers(ctx)
	})

	g.Go(func() error {
		return c.reportDispatcherStatToStore(ctx, defaultReportDispatcherStatToStoreInterval)
	})

	g.Go(func() error {
		return c.metricsCollector.Run(ctx)
	})

	g.Go(func() error {
		return c.refreshMinSentResolvedTs(ctx)
	})

	g.Go(func() error {
		return c.runScanSchemaBlockedDispatchers(ctx)
	})

	g.Go(func() error {
		return c.runLargeTxnCleanupWorker(ctx, defaultLargeTxnCleanupRetryInterval)
	})

	log.Info("new event broker created", zap.Uint64("id", id), zap.Uint64("scanLimitInBytes", c.scanLimitInBytes))
	return c
}

func (c *eventBroker) sendDML(remoteID node.ID, batchEvent *event.BatchDMLEvent, d *dispatcherStat) {
	doSendDML := func(e *event.BatchDMLEvent) {
		// Send the DML event
		if e != nil && len(e.DMLEvents) > 0 {
			c.getMessageCh(d.messageWorkerIndex, common.IsRedoMode(d.info.GetMode())) <- newWrapBatchDMLEvent(remoteID, e)
			updateMetricEventServiceSendKvCount(d.info.GetMode(), float64(e.Len()))
		}
	}

	var (
		idx          int
		lastStartTs  uint64
		lastCommitTs uint64
	)
	for idx < len(batchEvent.DMLEvents) {

		dml := batchEvent.DMLEvents[idx]
		if c.hasSyncPointEventsBeforeTs(dml.GetCommitTs(), d) {
			events := batchEvent.PopHeadDMLEvents(idx)
			doSendDML(events)
			// Reset the index to 1 to process the next event after `dml` in next loop
			idx = 1
			// Emit sync point event if needed
			c.emitSyncPointEventIfNeeded(dml.GetCommitTs(), d, remoteID, false)
		} else {
			idx++
		}
		// Set sequence number for the event
		dml.Seq = d.seq.Add(1)
		dml.Epoch = d.epoch

		lastStartTs = dml.GetStartTs()
		lastCommitTs = dml.GetCommitTs()
	}
	if lastCommitTs != 0 {
		d.updateScanRange(lastCommitTs, lastStartTs)
	}
	doSendDML(batchEvent)
}

func (c *eventBroker) sendDDL(ctx context.Context, remoteID node.ID, e *event.DDLEvent, d *dispatcherStat) {
	if e.Err == "" {
		c.emitSyncPointEventIfNeeded(e.FinishedTs, d, remoteID, false)
	}
	e.DispatcherID = d.id
	e.Seq = d.seq.Add(1)
	e.Epoch = d.epoch
	ddlEvent := newWrapDDLEvent(remoteID, e)
	select {
	case <-ctx.Done():
		log.Error("send ddl event failed", zap.Error(ctx.Err()))
		return
	case c.getMessageCh(d.messageWorkerIndex, common.IsRedoMode(d.info.GetMode())) <- ddlEvent:
		updateMetricEventServiceSendDDLCount(d.info.GetMode())
	}
}

func (c *eventBroker) refreshMinSentResolvedTs(ctx context.Context) error {
	ticker := time.NewTicker(defaultRefreshMinSentResolvedTsInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ticker.C:
			c.changefeedMap.Range(func(key, value interface{}) bool {
				status := value.(*changefeedStatus)
				status.refreshMinSentResolvedTs()
				return true
			})
		}
	}
}

func (c *eventBroker) sendSignalResolvedTs(d *dispatcherStat) {
	// Can't send resolvedTs if there was a interrupted scan task happened before.
	// A non-zero scan-progress start-ts indicates that there was an interrupted scan task before.
	if time.Since(d.lastSentResolvedTsTime.Load()) < defaultSendResolvedTsInterval ||
		d.loadScanProgress().txnStartTs != 0 {
		return
	}
	watermark := d.sentResolvedTs.Load()
	c.sendResolvedTs(d, watermark)
}

func (c *eventBroker) sendResolvedTs(d *dispatcherStat, watermark uint64) {
	remoteID := node.ID(d.info.GetServerID())
	c.emitSyncPointEventIfNeeded(watermark, d, remoteID, true)
	re := event.NewResolvedEvent(watermark, d.id, d.epoch)
	re.Seq = d.seq.Load()
	resolvedEvent := newWrapResolvedEvent(remoteID, re)
	c.getMessageCh(d.messageWorkerIndex, common.IsRedoMode(d.info.GetMode())) <- resolvedEvent
	d.updateSentResolvedTs(watermark)
	updateMetricEventServiceSendResolvedTsCount(d.info.GetMode())
}

func (c *eventBroker) sendNotReusableEvent(
	server node.ID,
	d *dispatcherStat,
) {
	event := event.NewNotReusableEvent(d.info.GetID())
	wrapEvent := newWrapNotReusableEvent(server, event)

	// must success unless we can do retry later
	c.getMessageCh(d.messageWorkerIndex, common.IsRedoMode(d.info.GetMode())) <- wrapEvent
	updateMetricEventServiceSendCommandCount(d.info.GetMode())
}

func (c *eventBroker) getMessageCh(workerIndex int, isRedo bool) chan *wrapEvent {
	if isRedo {
		return c.redoMessageCh[workerIndex]
	}
	return c.messageCh[workerIndex]
}

func (c *eventBroker) runScanWorker(ctx context.Context, workerIndex int) error {
	queue := c.scanTaskQueues[workerIndex]
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		default:
		}
		if task, ok := queue.pop(); ok {
			c.doScan(ctx, task)
			continue
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-queue.ready():
		}
	}
}

// TODO: maybe event driven model is better. It is coupled with the detail implementation of
// the schemaStore, we will refactor it later.
func (c *eventBroker) tickTableTriggerDispatchers(ctx context.Context) error {
	ticker := time.NewTicker(time.Millisecond * 50)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ticker.C:
			c.tableTriggerDispatchers.Range(func(_, value any) bool {
				c.sendTableTriggerEvents(ctx, value.(*atomic.Pointer[dispatcherStat]).Load())
				return true
			})
		}
	}
}

func (c *eventBroker) sendTableTriggerEvents(ctx context.Context, stat *dispatcherStat) {
	if !c.checkAndSendReady(stat) {
		return
	}
	c.sendHandshakeIfNeed(stat)
	startTs := stat.sentResolvedTs.Load()
	targetTs := stat.info.GetTargetTs()
	if targetTs != 0 && startTs >= targetTs {
		if startTs == targetTs {
			c.sendSignalResolvedTs(stat)
		}
		return
	}
	remoteID := node.ID(stat.info.GetServerID())
	keyspaceMeta := common.KeyspaceMeta{
		ID:   stat.info.GetTableSpan().KeyspaceID,
		Name: stat.info.GetChangefeedID().Keyspace(),
	}
	ddlEvents, endTs, err := c.schemaStore.FetchTableTriggerDDLEvents(
		keyspaceMeta, stat.id, stat.filter, stat.txnOrderMatcher, startTs, targetTs, 100)
	if err != nil {
		log.Error("table trigger ddl events fetch failed",
			zap.Uint32("keyspaceID", stat.info.GetTableSpan().KeyspaceID),
			zap.Stringer("dispatcherID", stat.id), zap.Error(err))
		return
	}
	stat.receivedResolvedTs.Store(endTs)
	for _, e := range ddlEvents {
		if targetTs != 0 && e.FinishedTs > targetTs {
			break
		}
		ep := &e
		c.sendDDL(ctx, remoteID, ep, stat)
	}
	if targetTs != 0 {
		endTs = min(endTs, targetTs)
	}
	if endTs > startTs {
		// Only advance over the interval covered by this page.
		c.sendResolvedTs(stat, endTs)
	}
}

func (c *eventBroker) recordMissingQuota(remoteID node.ID, changefeedID common.ChangeFeedID, now time.Time) {
	c.missingQuotaMu.Lock()
	if c.missingQuota == nil {
		c.missingQuota = make(map[node.ID]*missingQuotaNodeState)
	}
	nodeState := c.missingQuota[remoteID]
	if nodeState == nil {
		nodeState = &missingQuotaNodeState{
			changefeeds: make(map[common.ChangeFeedID]*missingQuotaChangefeedState),
		}
		c.missingQuota[remoteID] = nodeState
	}
	state := nodeState.changefeeds[changefeedID]
	firstSeen := false
	if state == nil {
		state = &missingQuotaChangefeedState{firstSeen: now}
		nodeState.changefeeds[changefeedID] = state
		firstSeen = true
	}
	state.lastSeen = now
	state.skippedScans++
	c.hasMissingQuota.Store(true)
	c.missingQuotaMu.Unlock()

	if firstSeen {
		log.Info("available memory quota is not set, skip scan",
			zap.String("changefeed", changefeedID.String()),
			zap.String("remote", remoteID.String()),
			zap.Time("firstSeen", now))
	}
}

func (c *eventBroker) clearMissingQuota(remoteID node.ID, changefeedID common.ChangeFeedID, now time.Time) {
	if !c.hasMissingQuota.Load() {
		return
	}
	var (
		recovered bool
		duration  time.Duration
	)
	c.missingQuotaMu.Lock()
	if nodeState := c.missingQuota[remoteID]; nodeState != nil {
		if state := nodeState.changefeeds[changefeedID]; state != nil {
			recovered = true
			duration = now.Sub(state.firstSeen)
			delete(nodeState.changefeeds, changefeedID)
		}
		if len(nodeState.changefeeds) == 0 {
			delete(c.missingQuota, remoteID)
		}
	}
	if len(c.missingQuota) == 0 {
		c.hasMissingQuota.Store(false)
	}
	c.missingQuotaMu.Unlock()

	if recovered {
		log.Info("available memory quota is set, skip scan recovered",
			zap.String("changefeed", changefeedID.String()),
			zap.String("remote", remoteID.String()),
			zap.Duration("missingDuration", duration))
	}
}

type missingQuotaSummary struct {
	remote       node.ID
	count        int
	maxAge       time.Duration
	avgAge       time.Duration
	firstSeen    time.Time
	skippedScans uint64
}

type missingQuotaRecovery struct {
	remote     node.ID
	changefeed common.ChangeFeedID
	duration   time.Duration
}

func (c *eventBroker) reportMissingQuota(now time.Time) {
	if !c.hasMissingQuota.Load() {
		return
	}
	var (
		summaries  []missingQuotaSummary
		recoveries []missingQuotaRecovery
	)
	c.missingQuotaMu.Lock()
	for remoteID, nodeState := range c.missingQuota {
		summary := missingQuotaSummary{remote: remoteID}
		var totalAge time.Duration
		for changefeedID, state := range nodeState.changefeeds {
			if now.Sub(state.lastSeen) > missingQuotaStateTimeout {
				recoveries = append(recoveries, missingQuotaRecovery{
					remote:     remoteID,
					changefeed: changefeedID,
					duration:   now.Sub(state.firstSeen),
				})
				delete(nodeState.changefeeds, changefeedID)
				continue
			}
			age := now.Sub(state.firstSeen)
			summary.count++
			summary.skippedScans += state.skippedScans
			totalAge += age
			if age > summary.maxAge {
				summary.maxAge = age
			}
			if summary.firstSeen.IsZero() || state.firstSeen.Before(summary.firstSeen) {
				summary.firstSeen = state.firstSeen
			}
		}
		if summary.count == 0 {
			delete(c.missingQuota, remoteID)
			continue
		}
		summary.avgAge = totalAge / time.Duration(summary.count)
		summaries = append(summaries, summary)
	}
	if len(c.missingQuota) == 0 {
		c.hasMissingQuota.Store(false)
	}
	c.missingQuotaMu.Unlock()

	for _, summary := range summaries {
		log.Info("available memory quota is not set, skip scan",
			zap.String("remote", summary.remote.String()),
			zap.Int("count", summary.count),
			zap.Duration("max", summary.maxAge),
			zap.Duration("avg", summary.avgAge),
			zap.Time("firstSeen", summary.firstSeen),
			zap.Uint64("skippedScans", summary.skippedScans))
	}
	for _, recovery := range recoveries {
		log.Info("available memory quota is set, skip scan recovered",
			zap.String("changefeed", recovery.changefeed.String()),
			zap.String("remote", recovery.remote.String()),
			zap.Duration("missingDuration", recovery.duration))
	}
}

func (c *eventBroker) logUninitializedDispatchers(ctx context.Context) error {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()
	isUninitialized := func(d *dispatcherStat) bool {
		return !d.isRemoved.Load() && d.seq.Load() == 0
	}
	type dispatcherSummary struct {
		count     int
		maxAge    time.Duration
		totalAge  time.Duration
		firstSeen time.Time
		sampleID  string
	}
	firstSeen := make(map[common.DispatcherID]time.Time)
	previous := make(map[common.ChangeFeedID]*dispatcherSummary)
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ticker.C:
			now := time.Now()
			currentFirstSeen := make(map[common.DispatcherID]time.Time)
			summaries := make(map[common.ChangeFeedID]*dispatcherSummary)
			collect := func(dispatcher *dispatcherStat) {
				if !isUninitialized(dispatcher) {
					return
				}
				id := dispatcher.id
				seen, ok := firstSeen[id]
				if !ok {
					seen = now
				}
				currentFirstSeen[id] = seen
				cfID := dispatcher.changefeedStat.changefeedID
				summary := summaries[cfID]
				if summary == nil {
					summary = &dispatcherSummary{firstSeen: seen}
					summaries[cfID] = summary
				}
				if seen.Before(summary.firstSeen) {
					summary.firstSeen = seen
				}
				age := now.Sub(seen)
				summary.count++
				summary.totalAge += age
				if age > summary.maxAge {
					summary.maxAge = age
				}
				if summary.sampleID == "" {
					summary.sampleID = id.String()
				}
			}
			c.dispatchers.Range(func(key, value interface{}) bool {
				dispatcher := value.(*atomic.Pointer[dispatcherStat]).Load()
				collect(dispatcher)
				return true
			})
			c.tableTriggerDispatchers.Range(func(key, value interface{}) bool {
				dispatcher := value.(*atomic.Pointer[dispatcherStat]).Load()
				collect(dispatcher)
				return true
			})
			for cfID, summary := range summaries {
				log.Info("dispatcher not reset",
					zap.Stringer("changefeedID", cfID),
					zap.Int("count", summary.count),
					zap.Duration("max", summary.maxAge),
					zap.Duration("avg", summary.totalAge/time.Duration(summary.count)),
					zap.Time("firstSeen", summary.firstSeen),
					zap.String("dispatcherID", summary.sampleID))
			}
			for cfID, summary := range previous {
				if _, ok := summaries[cfID]; !ok {
					log.Info("dispatcher not reset recovered",
						zap.Stringer("changefeedID", cfID),
						zap.Duration("duration", now.Sub(summary.firstSeen)),
						zap.Int("lastCount", summary.count))
				}
			}
			firstSeen = currentFirstSeen
			previous = summaries
			c.reportMissingQuota(now)
		}
	}
}

type scanTaskRequestResult struct {
	needScan bool
	request  eventstore.ScanRequest
	// schemaBlocked indicates that the scan is waiting for SchemaStore to advance.
	schemaBlocked bool
	// schemaBlockedUntilTs is the resolved-ts threshold SchemaStore must advance
	// past before retrying the scan.
	schemaBlockedUntilTs uint64
}

func (c *eventBroker) getScanTaskRequest(task scanTask) (bool, eventstore.ScanRequest) {
	result := c.getScanTaskRequestResult(task)
	return result.needScan, result.request
}

// getScanTaskRequestResult determines the valid range and resume cursor for a scan task.
// It also reports when the applied SchemaStore frontier is the effective range
// cap, so low-latency mode can retry the dispatcher after that frontier advances.
func (c *eventBroker) getScanTaskRequestResult(task scanTask) scanTaskRequestResult {
	failpoint.Inject("DelayCursorRoundsUntil", func(value failpoint.Value) {
		if testShouldDelayCursorRound(task, value.(string)) {
			failpoint.Return(scanTaskRequestResult{})
		}
	})
	failpoint.Inject("DelayChangefeedScanUntil", func(value failpoint.Value) {
		if testShouldDelayChangefeedScan(task, value.(string)) {
			failpoint.Return(scanTaskRequestResult{})
		}
	})
	targetTs := task.info.GetTargetTs()
	if targetTs != 0 && task.sentResolvedTs.Load() >= targetTs {
		if task.sentResolvedTs.Load() == targetTs {
			c.sendSignalResolvedTs(task)
		}
		return scanTaskRequestResult{}
	}
	// 1. Get the range and resume cursor of the dispatcher.
	request, needScan := task.getScanRequest()
	if !needScan {
		updateMetricEventServiceSkipResolvedTsCount(task.info.GetMode())
		return scanTaskRequestResult{}
	}
	dataRange := &request.Range
	receivedResolvedTs := dataRange.CommitTsEnd
	if targetTs != 0 {
		receivedResolvedTs = min(receivedResolvedTs, targetTs)
		if dataRange.CommitTsStart > targetTs {
			return scanTaskRequestResult{}
		}
	}

	keyspaceMeta := common.KeyspaceMeta{
		ID:   task.info.GetTableSpan().KeyspaceID,
		Name: task.changefeedStat.changefeedID.Keyspace(),
	}

	// 2. Constrain the data range by the ddl state of the table.
	ddlState, err := c.schemaStore.GetTableDDLEventState(keyspaceMeta, task.info.GetTableSpan().TableID)
	if err != nil {
		log.Error("GetTableDDLEventState failed", zap.Uint32("keyspaceID", task.info.GetTableSpan().KeyspaceID), zap.Int64("tableID", task.info.GetTableSpan().TableID), zap.Error(err))
		return scanTaskRequestResult{}
	}
	dataRange.CommitTsEnd = min(dataRange.CommitTsEnd, ddlState.ResolvedTs)
	commitTsEndBeforeWindow := dataRange.CommitTsEnd
	// If the latest ddl commit ts is in current resolved range and larger than current scan start,
	// this dispatcher still has pending ddl to catch up.
	hasPendingDDLEventInCurrentRange := dataRange.CommitTsStart < ddlState.MaxEventCommitTs &&
		ddlState.MaxEventCommitTs <= commitTsEndBeforeWindow
	nextSyncPointTs := task.nextSyncPoint.Load()
	hasPendingSyncPointEventInCurrentRange := task.enableSyncPoint &&
		(commitTsEndBeforeWindow > nextSyncPointTs ||
			targetTs != 0 && nextSyncPointTs == targetTs && commitTsEndBeforeWindow >= targetTs)
	scanMaxTs := task.changefeedStat.getScanMaxTs()
	if scanMaxTs > 0 {
		dataRange.CommitTsEnd = min(dataRange.CommitTsEnd, scanMaxTs)
		if dataRange.CommitTsEnd < commitTsEndBeforeWindow {
			log.Debug("scan window capped",
				zap.Stringer("changefeedID", task.changefeedStat.changefeedID),
				zap.Stringer("dispatcherID", task.id),
				zap.Uint64("baseTs", task.changefeedStat.minSentTs.Load()),
				zap.Uint64("scanMaxTs", scanMaxTs),
				zap.Uint64("beforeEndTs", commitTsEndBeforeWindow),
				zap.Uint64("afterEndTs", dataRange.CommitTsEnd),
				zap.Duration("scanInterval", time.Duration(task.changefeedStat.scanInterval.Load())),
			)
		}
	}

	if dataRange.CommitTsEnd <= dataRange.CommitTsStart &&
		(hasPendingDDLEventInCurrentRange || hasPendingSyncPointEventInCurrentRange) {
		// Global scan window base can be pinned by other lagging dispatchers.
		// For a table with pending ddl or syncpoint in current range, use a local bounded step
		// to keep this dispatcher making forward progress, so barrier coverage can eventually complete.
		interval := time.Duration(task.changefeedStat.scanInterval.Load())
		if interval <= 0 {
			interval = defaultScanInterval
		}
		localScanMaxTs := oracle.GoTimeToTS(oracle.GetTimeFromTS(dataRange.CommitTsStart).Add(interval))
		if hasPendingSyncPointEventInCurrentRange && nextSyncPointTs >= dataRange.CommitTsStart &&
			localScanMaxTs <= nextSyncPointTs {
			localScanMaxTs = nextSyncPointTs + 1
		}
		dataRange.CommitTsEnd = min(commitTsEndBeforeWindow, localScanMaxTs)
		if dataRange.CommitTsEnd > dataRange.CommitTsStart {
			log.Info("scan window local advance due to pending barrier event",
				zap.Stringer("changefeedID", task.changefeedStat.changefeedID),
				zap.Stringer("dispatcherID", task.id),
				zap.Uint64("startTs", dataRange.CommitTsStart),
				zap.Uint64("globalScanMaxTs", scanMaxTs),
				zap.Uint64("localScanMaxTs", localScanMaxTs),
				zap.Bool("hasPendingDDL", hasPendingDDLEventInCurrentRange),
				zap.Uint64("ddlCommitTs", ddlState.MaxEventCommitTs),
				zap.Bool("hasPendingSyncPoint", hasPendingSyncPointEventInCurrentRange),
				zap.Uint64("nextSyncPointTs", nextSyncPointTs),
				zap.Uint64("newEndTs", dataRange.CommitTsEnd))
		}
	}

	hasResumeCursor := request.Cursor.TxnStartTs != 0 || len(request.Cursor.Position) != 0
	// A published cursor at C came from an earlier scan whose DDL and received
	// resolved-ts bounds had already reached C. Since those bounds do not regress,
	// only the adaptive scan window can move CommitTsEnd behind C. For example, if
	// C=100 and the window caps the end at 80, restore the effective range to
	// [100, 100] so Position can resume rows inside a transaction, or TxnStartTs
	// can resume later transactions sharing commit-ts C.
	if hasResumeCursor && dataRange.CommitTsEnd < dataRange.CommitTsStart {
		dataRange.CommitTsEnd = dataRange.CommitTsStart
	}

	// The adaptive window's local barrier advance and cursor restoration above
	// may enlarge the range. The target is a hard bound on every actual scan,
	// including empty-range progress and same-commit-ts continuations.
	if targetTs != 0 {
		dataRange.CommitTsEnd = min(dataRange.CommitTsEnd, targetTs)
	}

	if dataRange.CommitTsEnd <= dataRange.CommitTsStart {
		// A cursor makes [C, C] meaningful: Position resumes rows inside a
		// transaction, while TxnStartTs resumes later transactions at the same C.
		canResumeAtStart := dataRange.CommitTsEnd == dataRange.CommitTsStart &&
			hasResumeCursor
		if canResumeAtStart || task.hasPendingLargeTxnState() {
			result := scanTaskRequestResult{needScan: true, request: request}
			if task.changefeedStat.lowLatencyMode {
				result.schemaBlocked = ddlState.ResolvedTs < receivedResolvedTs &&
					dataRange.CommitTsEnd == ddlState.ResolvedTs
				result.schemaBlockedUntilTs = ddlState.ResolvedTs
			}
			return result
		}
		updateMetricEventServiceSkipResolvedTsCount(task.info.GetMode())
		// Scan range can become empty after applying capping (for example, scan window).
		// Send a signal resolved-ts event (rate limited) to keep downstream responsive,
		// but do not advance the watermark here.
		c.sendSignalResolvedTs(task)
		result := scanTaskRequestResult{}
		if task.changefeedStat.lowLatencyMode && ddlState.ResolvedTs <= dataRange.CommitTsStart && ddlState.ResolvedTs < receivedResolvedTs {
			result.schemaBlocked = true
			result.schemaBlockedUntilTs = dataRange.CommitTsStart
		}
		return result
	}

	result := scanTaskRequestResult{}
	if task.changefeedStat.lowLatencyMode {
		result.schemaBlocked = ddlState.ResolvedTs < receivedResolvedTs && dataRange.CommitTsEnd == ddlState.ResolvedTs
		result.schemaBlockedUntilTs = ddlState.ResolvedTs
	}

	// 3. Check whether there is any events in the data range
	// Note: target range resumes after request.Cursor inside
	// (dataRange.CommitTsStart, dataRange.CommitTsEnd].
	// when `dataRange.CommitTsStart` equals `task.eventStoreCommitTs.Load()`,
	// it is difficult to determine whether any txn events with a commitTs of `dataRange.CommitTsStart` remain unscanned.
	// because multiple transactions may have the same commit ts.
	// so we take the risk to do a useless scan.
	noDMLEvent := dataRange.CommitTsStart > task.eventStoreCommitTs.Load()
	noDDLEvent := dataRange.CommitTsStart >= ddlState.MaxEventCommitTs
	if noDMLEvent && noDDLEvent {
		// The dispatcher has no new events. In such case, we don't need to scan the event store.
		// We just send the watermark to the dispatcher.
		c.sendResolvedTs(task, dataRange.CommitTsEnd)
		return result
	}
	result.needScan = true
	result.request = request
	return result
}

func (c *eventBroker) checkAndSendReady(task scanTask) bool {
	// only dispatcher with epoch 0 need send ready event.
	if task.epoch == 0 {
		now := time.Now().Unix()
		lastSendTime := task.lastReadySendTime.Load()
		currentInterval := task.readyInterval.Load()
		if now-lastSendTime < currentInterval {
			return false
		}
		remoteID := node.ID(task.info.GetServerID())
		event := event.NewReadyEvent(task.info.GetID(), task.receivedResolvedTs.Load())
		wrapEvent := newWrapReadyEvent(remoteID, event)
		c.getMessageCh(task.messageWorkerIndex, common.IsRedoMode(task.info.GetMode())) <- wrapEvent
		task.lastReadySendTime.Store(now)
		newInterval := currentInterval * 2
		if newInterval > maxReadyEventIntervalSeconds {
			newInterval = maxReadyEventIntervalSeconds
		}
		task.readyInterval.Store(newInterval)
		updateMetricEventServiceSendCommandCount(task.info.GetMode())
		return false
	}
	return true
}

func (c *eventBroker) sendHandshakeIfNeed(task scanTask) {
	// Fast path.
	if task.isHandshaked() {
		return
	}

	task.handshakeLock.Lock()
	defer task.handshakeLock.Unlock()

	if task.isHandshaked() {
		return
	}

	remoteID := node.ID(task.info.GetServerID())
	event := event.NewHandshakeEvent(task.id, task.startTs, task.epoch, task.startTableInfo)
	wrapEvent := newWrapHandshakeEvent(remoteID, event)
	c.getMessageCh(task.messageWorkerIndex, common.IsRedoMode(task.info.GetMode())) <- wrapEvent
	updateMetricEventServiceSendCommandCount(task.info.GetMode())
	// Send handshake event to channel before calling `setHandshaked`
	// This ensures the handshake event precedes any subsequent data events.
	task.setHandshaked()
	if targetTs := task.info.GetTargetTs(); targetTs != 0 && task.startTs == targetTs {
		c.sendResolvedTs(task, targetTs)
	}
}

// hasSyncPointEventBeforeTs checks if there is any sync point events before the given ts.
func (c *eventBroker) hasSyncPointEventsBeforeTs(ts uint64, d *dispatcherStat) bool {
	return d.enableSyncPoint && d.syncPointInterval > 0 && ts > d.nextSyncPoint.Load()
}

// emitSyncPointEventIfNeeded emits a sync point event if the current ts is greater than the next sync point, and updates the next sync point.
// We need call this function every time we send a event(whether dml/ddl/resolvedTs),
// thus to ensure the sync point event is in correct order for each dispatcher.
// A resolved watermark includes its own syncpoint after all data at that timestamp.
func (c *eventBroker) emitSyncPointEventIfNeeded(ts uint64, d *dispatcherStat, remoteID node.ID, inclusive bool) {
	if !d.enableSyncPoint || d.syncPointInterval <= 0 {
		return
	}
	for d.enableSyncPoint && (ts > d.nextSyncPoint.Load() || inclusive && ts == d.nextSyncPoint.Load()) {
		commitTs := d.nextSyncPoint.Load()
		nextTs := oracle.GoTimeToTS(oracle.GetTimeFromTS(commitTs).Add(d.syncPointInterval))
		if nextTs <= commitTs {
			break
		}
		d.nextSyncPoint.Store(nextTs)

		e := event.NewSyncPointEvent(d.id, commitTs, d.seq.Add(1), d.epoch)

		syncPointEvent := newWrapSyncPointEvent(remoteID, e)
		c.getMessageCh(d.messageWorkerIndex, common.IsRedoMode(d.info.GetMode())) <- syncPointEvent
	}
}

func (c *eventBroker) calculateScanLimit(task scanTask) scanLimit {
	return scanLimit{
		maxDMLBytes: task.getCurrentScanLimitInBytes(),
	}
}

func (c *eventBroker) doScan(ctx context.Context, task scanTask) {
	if !task.beginScan() {
		return
	}

	var interrupted bool
	var schemaBlocked bool
	var schemaBlockedUntilTs uint64
	defer func() {
		c.finishScan(task, interrupted, schemaBlocked, schemaBlockedUntilTs)
	}()

	var (
		remoteID     = node.ID(task.info.GetServerID())
		changefeedID = task.info.GetChangefeedID()
	)
	if task.isRemoved.Load() {
		return
	}
	if !c.checkAndSendReady(task) {
		return
	}
	c.sendHandshakeIfNeed(task)

	// If the target is not ready to send, we don't need to scan the event store.
	// To avoid the useless scan task.
	if !c.msgSender.IsReadyToSend(remoteID) {
		log.Info("The remote target is not ready, skip scan",
			zap.Stringer("changefeed", changefeedID),
			zap.Stringer("dispatcherID", task.id),
			zap.Int64("tableID", task.info.GetTableSpan().GetTableID()),
			zap.String("remote", remoteID.String()))
		return
	}

	failpoint.Inject("DelayTableScanUntil", func(value failpoint.Value) {
		if testShouldDelayTableScan(task, value.(string)) {
			time.Sleep(10 * time.Millisecond)
			failpoint.Return()
		}
	})

	requestResult := c.getScanTaskRequestResult(task)
	if !requestResult.needScan {
		schemaBlocked = requestResult.schemaBlocked
		schemaBlockedUntilTs = requestResult.schemaBlockedUntilTs
		return
	}
	request := requestResult.request

	// A consumer waiting for a syncpoint or redo watermark needs no more DML
	// scans. Keep ready, handshake and no-data progress above this gate, without
	// spending scan tokens or reserving shared memory needed by lagging dispatchers.
	if task.availableMemoryQuota.Load() == 0 {
		c.sendSignalResolvedTs(task)
		eventServiceSkipScanCount.WithLabelValues("dispatcher_quota").Inc()
		return
	}

	// TODO: Currently, this rate limit does not take into account the priority of each task, which may lead to situations where certain tasks are starved and cannot be scheduled for a long time.
	// For example, there are 10 dispatchers in the incremental scanning phase, with a large amount of traffic and a continuous stream of tasks, which occupy all the rate limits.
	// At this time, a dispatcher with very little traffic comes in. It cannot apply for the rate limit, resulting in it being starved and unable to be scheduled for a long time.
	// Therefore, we need to consider the priority of each task in the future and allocate rate limits based on priority.
	// My current idea is to divide rate limits into 3 different levels, and decide which rate limit to use according to lastScanBytes.
	if !c.scanRateLimiter.AllowN(time.Now(), int(task.lastScanBytes.Load())) {
		log.Debug("scan rate limit exceeded",
			zap.Stringer("dispatcherID", task.id),
			zap.Int64("lastScanBytes", task.lastScanBytes.Load()),
			zap.Uint64("sentResolvedTs", task.sentResolvedTs.Load()))
		return
	}

	item, ok := c.changefeedMap.Load(changefeedID)
	if !ok {
		log.Info("changefeed status is not found, skip scan",
			zap.Stringer("changefeed", changefeedID),
			zap.Stringer("dispatcherID", task.id),
			zap.Int64("tableID", task.info.GetTableSpan().GetTableID()))
		return
	}

	status := item.(*changefeedStatus)
	item, ok = status.availableMemoryQuota.Load(remoteID)
	if !ok {
		c.recordMissingQuota(remoteID, changefeedID, time.Now())
		return
	}

	available := item.(*atomic.Uint64)
	if available.Load() < c.scanLimitInBytes {
		task.resetScanLimit()
	}

	sl := c.calculateScanLimit(task)
	ok = allocQuota(available, uint64(sl.maxDMLBytes))
	if !ok {
		log.Debug("changefeed available memory quota is not enough, skip scan",
			zap.String("changefeed", changefeedID.String()),
			zap.String("remote", remoteID.String()),
			zap.Uint64("available", available.Load()),
			zap.Uint64("required", uint64(sl.maxDMLBytes)))
		c.sendSignalResolvedTs(task)
		eventServiceSkipScanCount.WithLabelValues("changefeed_quota").Inc()
		return
	}

	if uint64(sl.maxDMLBytes) > task.availableMemoryQuota.Load() {
		releaseQuota(available, uint64(sl.maxDMLBytes))
		log.Debug("dispatcher available memory quota is not enough, skip scan", zap.Stringer("dispatcherID", task.id), zap.Uint64("available", task.availableMemoryQuota.Load()), zap.Int64("required", sl.maxDMLBytes))
		c.sendSignalResolvedTs(task)
		eventServiceSkipScanCount.WithLabelValues("dispatcher_quota").Inc()
		return
	}

	scanner := newEventScanner(c.eventStore, c.schemaStore, task.changefeedStat.mounter, task.info.GetMode())
	scanCtx, finishActiveScan := task.beginActiveScan(ctx)
	defer finishActiveScan()
	scannedBytes, events, progress, interrupted, err := scanner.scan(scanCtx, task, request, sl)
	if interrupted {
		eventServiceInterruptScanCount.Inc()
	}

	if err != nil {
		releaseQuota(available, uint64(sl.maxDMLBytes))
		if task.isRemoved.Load() {
			return
		}
		if errors.ErrInvalidReplicaConfig.Equal(err) {
			// Use the dispatcher error path with this scan's upper bound as the
			// event timestamp. No DML or resolved timestamp from this scan is sent.
			c.sendDDL(ctx, remoteID, &event.DDLEvent{
				Version:    event.DDLEventVersion1,
				FinishedTs: request.Range.CommitTsEnd,
				Err:        errors.WrapChangefeedUnretryableErr(err).Error(),
			}, task)
			return
		}
		log.Error("scan events failed",
			zap.Stringer("changefeedID", task.changefeedStat.changefeedID),
			zap.Stringer("dispatcherID", task.id), zap.Int64("tableID", task.info.GetTableSpan().GetTableID()),
			zap.Uint64("commitTsStart", request.Range.CommitTsStart),
			zap.Uint64("commitTsEnd", request.Range.CommitTsEnd),
			zap.Uint64("cursorTxnStartTs", request.Cursor.TxnStartTs),
			zap.String("cursorPosition", util.RedactKey(request.Cursor.Position)),
			zap.Uint64("receivedResolvedTs", task.receivedResolvedTs.Load()),
			zap.Uint64("sentResolvedTs", task.sentResolvedTs.Load()), zap.Error(err))
		return
	}
	if scannedBytes < 0 {
		releaseQuota(available, uint64(sl.maxDMLBytes))
	} else if scannedBytes < sl.maxDMLBytes {
		releaseQuota(available, uint64(sl.maxDMLBytes-scannedBytes))
	}

	if scannedBytes > int64(c.scanLimitInBytes) {
		log.Info("scan bytes exceeded the limit, there must be a big transaction", zap.Stringer("dispatcherID", task.id), zap.Int64("scannedBytes", scannedBytes), zap.Int64("limit", int64(c.scanLimitInBytes)))
		scannedBytes = int64(c.scanLimitInBytes)
	}
	task.lastScanBytes.Store(scannedBytes)

	for _, e := range events {
		if task.isRemoved.Load() {
			return
		}

		select {
		case <-ctx.Done():
			return
		default:
		}

		switch e.GetType() {
		case event.TypeBatchDMLEvent:
			dmls, ok := e.(*event.BatchDMLEvent)
			if !ok {
				log.Panic("expect a DMLEvent, but got", zap.Any("event", e))
			}
			c.sendDML(remoteID, dmls, task)
		case event.TypeDDLEvent:
			ddl, ok := e.(*event.DDLEvent)
			if !ok {
				log.Panic("expect a DDLEvent, but got", zap.Any("event", e))
			}
			c.sendDDL(ctx, remoteID, ddl, task)
		case event.TypeResolvedEvent:
			re, ok := e.(event.ResolvedEvent)
			if !ok {
				log.Panic("expect a ResolvedEvent, but got", zap.Any("event", e))
			}
			c.sendResolvedTs(task, re.ResolvedTs)
		default:
			log.Panic("unknown event type")
		}
	}
	if progress.valid {
		task.updateScanRangeWithPosition(
			progress.txnCommitTs,
			progress.txnStartTs,
			progress.rowLevelScanPosition,
		)
	}
	schemaBlocked = requestResult.schemaBlocked
	schemaBlockedUntilTs = requestResult.schemaBlockedUntilTs
	// Update metrics
	metricEventBrokerScanTaskCount.Inc()
}

func allocQuota(quota *atomic.Uint64, nBytes uint64) bool {
	for {
		available := quota.Load()
		if available < nBytes {
			return false
		}
		if quota.CompareAndSwap(available, available-nBytes) {
			return true
		}
	}
}

func releaseQuota(quota *atomic.Uint64, nBytes uint64) {
	quota.Add(nBytes)
}

func (c *eventBroker) runSendMessageWorker(ctx context.Context, workerIndex int, topic string) error {
	ticker := time.NewTicker(defaultFlushResolvedTsInterval)
	defer ticker.Stop()

	resolvedTsCacheMap := make(map[node.ID]*resolvedTsCache)
	messageCh := c.getMessageCh(workerIndex, topic == messaging.RedoEventCollectorTopic)
	batchM := make([]*wrapEvent, 0, defaultMaxBatchSize)
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case m := <-messageCh:
			batchM = append(batchM, m)
		LOOP:
			for {
				select {
				case moreM := <-messageCh:
					batchM = append(batchM, moreM)
					if len(batchM) > defaultMaxBatchSize {
						break LOOP
					}
				default:
					break LOOP
				}
			}
			for _, m = range batchM {
				if m.msgType == event.TypeResolvedEvent {
					c.handleResolvedTs(ctx, resolvedTsCacheMap, m, workerIndex, topic)
					continue
				}
				tMsg := messaging.NewSingleTargetMessage(
					m.serverID,
					topic,
					m.e,
					uint64(workerIndex),
				)
				// Note: we need to flush the resolvedTs cache before sending the message
				// to keep the order of the resolvedTs and the message.
				c.flushResolvedTs(ctx, resolvedTsCacheMap[m.serverID], m.serverID, workerIndex, topic)
				c.sendMsg(ctx, tMsg, m.postSendFunc)
				m.reset()
			}
			batchM = batchM[:0]

		case <-ticker.C:
			for serverID, cache := range resolvedTsCacheMap {
				c.flushResolvedTs(ctx, cache, serverID, workerIndex, topic)
			}
		}
	}
}

func (c *eventBroker) handleResolvedTs(ctx context.Context, cacheMap map[node.ID]*resolvedTsCache, m *wrapEvent, workerIndex int, topic string) {
	defer m.reset()
	cache, ok := cacheMap[m.serverID]
	if !ok {
		cache = newResolvedTsCache(resolvedTsCacheSize)
		cacheMap[m.serverID] = cache
	}
	cache.add(m.resolvedTsEvent)
	if cache.isFull() {
		c.flushResolvedTs(ctx, cache, m.serverID, workerIndex, topic)
	}
}

func (c *eventBroker) flushResolvedTs(ctx context.Context, cache *resolvedTsCache, serverID node.ID, workerIndex int, topic string) {
	if cache == nil || cache.len == 0 {
		return
	}
	msg := event.NewBatchResolvedEvent(cache.getAll())
	if len(msg.Events) == 0 {
		return
	}
	tMsg := messaging.NewSingleTargetMessage(
		serverID,
		topic,
		msg,
		uint64(workerIndex),
	)
	c.sendMsg(ctx, tMsg, nil)
}

func (c *eventBroker) sendMsg(ctx context.Context, tMsg *messaging.TargetMessage, postSendMsg func()) {
	start := time.Now()
	congestedRetryInterval := time.Millisecond * 10
	// Send the message to messageCenter. Retry if to send failed.
	for {
		select {
		case <-ctx.Done():
			log.Error("send message failed", zap.Error(ctx.Err()))
			return
		default:
		}
		// Send the message to the dispatcher.
		err := c.msgSender.SendEvent(tMsg)
		if err != nil {
			_, ok := err.(errors.AppError)
			log.Debug("send msg failed, retry it later", zap.Error(err), zap.Stringer("tMsg", tMsg), zap.Bool("castOk", ok))
			if strings.Contains(err.Error(), "congested") {
				log.Debug("send message failed since the message is congested, retry it laster", zap.Error(err))
				// Wait for a while and retry to avoid the dropped message flood.
				time.Sleep(congestedRetryInterval)
				continue
			} else {
				log.Info("send message failed, drop it", zap.Error(err), zap.Stringer("tMsg", tMsg))
				// Drop the message, and return.
				// If the dispatcher finds the events are not continuous, it will send a reset message.
				// And the broker will send the missed events to the dispatcher again.
				return
			}
		}
		if postSendMsg != nil {
			postSendMsg()
		}
		metricEventServiceSendEventDuration.Observe(time.Since(start).Seconds())
		return
	}
}

func (c *eventBroker) reportDispatcherStatToStore(ctx context.Context, tickInterval time.Duration) error {
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	log.Info("update dispatcher send ts goroutine is started")
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ticker.C:
			c.dispatchers.Range(func(key, value interface{}) bool {
				dispatcher := value.(*atomic.Pointer[dispatcherStat]).Load()
				checkpointTs := dispatcher.checkpointTs.Load()
				if checkpointTs > 0 && checkpointTs < dispatcher.sentResolvedTs.Load() {
					c.eventStore.UpdateDispatcherCheckpointTs(dispatcher.id, checkpointTs)
				}
				return true
			})
		}
	}
}

func (c *eventBroker) isInactiveDispatcher(d *dispatcherStat) bool {
	// Pending registrations also receive collector heartbeats. During drain,
	// a lost REMOVE must not keep an unhandshaked registration alive forever.
	// Preserve the initialization behavior of older collectors outside drain.
	return (d.isHandshaked() || c.stopping.Load()) &&
		time.Since(time.Unix(d.lastReceivedHeartbeatTime.Load(), 0)) > heartbeatTimeout
}

// removeInactiveDispatchers runs in EventService.Run alongside dispatcher requests,
// so store cleanup always finishes before a replacement can register the same ID.
func (c *eventBroker) removeInactiveDispatchers() {
	removeInactive := func(_, value any) bool {
		d := value.(*atomic.Pointer[dispatcherStat]).Load()
		if c.isInactiveDispatcher(d) {
			log.Warn("remove in-active dispatcher",
				zap.Stringer("changefeedID", d.changefeedStat.changefeedID),
				zap.Stringer("dispatcherID", d.id), zap.Time("lastReceivedHeartbeatTime", time.Unix(d.lastReceivedHeartbeatTime.Load(), 0)))
			c.removeDispatcher(d.info)
		}
		return true
	}
	c.dispatchers.Range(removeInactive)
	c.tableTriggerDispatchers.Range(removeInactive)
}

func (c *eventBroker) close() {
	c.cancel()
	_ = c.g.Wait()
}

func (c *eventBroker) onNotify(d *dispatcherStat, resolvedTs uint64, commitTs uint64) {
	if d.onResolvedTs(resolvedTs) {
		d.lastReceivedResolvedTsTime.Store(time.Now())
		updateMetricEventStoreOutputResolved(d.info.GetMode())
		d.onLatestCommitTs(commitTs)
		c.requestScanFromNotify(d)
	}
}

func (c *eventBroker) requestScanFromNotify(d *dispatcherStat) {
	span := d.info.GetTableSpan()
	if span.Equal(common.KeyspaceDDLSpan(span.KeyspaceID)) {
		return
	}

	d.scanMu.Lock()
	if d.isRemoved.Load() {
		d.scanMu.Unlock()
		return
	}
	if d.scanState == dispatcherScanIdle {
		// Claim the dispatcher execution ownership before checking the scan range.
		// This keeps the no-event fast path out of the scan worker queue while
		// serializing it with worker scans and low-latency continuations.
		d.scanState = dispatcherScanRunning
		d.scanMu.Unlock()
		c.prepareScanFromNotify(d)
		return
	}
	// Coalesce notifications received while a low-latency scan attempt owns the
	// dispatcher into one continuation, which finishScan enqueues afterward.
	if d.changefeedStat.lowLatencyMode && d.scanState == dispatcherScanRunning {
		d.scanState = dispatcherScanRunningPending
	}
	d.scanMu.Unlock()
}

func (c *eventBroker) prepareScanFromNotify(d *dispatcherStat) {
	if d.isRemoved.Load() {
		c.finishScan(d, false, false, 0)
		return
	}
	if !c.checkAndSendReady(d) {
		c.finishScan(d, false, false, 0)
		return
	}
	c.sendHandshakeIfNeed(d)

	remoteID := node.ID(d.info.GetServerID())
	if !c.msgSender.IsReadyToSend(remoteID) {
		c.finishScan(d, false, false, 0)
		return
	}

	requestResult := c.getScanTaskRequestResult(d)
	if !requestResult.needScan {
		c.finishScan(d, false, requestResult.schemaBlocked, requestResult.schemaBlockedUntilTs)
		return
	}

	d.scanMu.Lock()
	if d.isRemoved.Load() {
		d.schemaBlockedUntilTs = 0
		d.scanMu.Unlock()
		return
	}
	if d.scanState != dispatcherScanRunning && d.scanState != dispatcherScanRunningPending {
		d.scanMu.Unlock()
		return
	}
	d.scanState = dispatcherScanQueued
	d.schemaBlockedUntilTs = 0
	d.scanMu.Unlock()

	c.scanTaskQueues[d.scanWorkerIndex].push(d)
}

func (c *eventBroker) requestScan(d *dispatcherStat) {
	span := d.info.GetTableSpan()
	if span.Equal(common.KeyspaceDDLSpan(span.KeyspaceID)) {
		return
	}

	d.scanMu.Lock()
	defer d.scanMu.Unlock()
	if d.isRemoved.Load() {
		return
	}
	if d.scanState == dispatcherScanIdle {
		c.enqueueScanLocked(d)
	} else if d.changefeedStat.lowLatencyMode && d.scanState == dispatcherScanRunning {
		d.scanState = dispatcherScanRunningPending
	}
}

func (c *eventBroker) enqueueScanLocked(d *dispatcherStat) {
	d.scanState = dispatcherScanQueued
	c.scanTaskQueues[d.scanWorkerIndex].push(d)
}

func (c *eventBroker) finishScan(
	d *dispatcherStat,
	interrupted bool,
	schemaBlocked bool,
	schemaBlockedUntilTs uint64,
) {
	d.scanMu.Lock()
	defer d.scanMu.Unlock()
	if d.isRemoved.Load() {
		d.schemaBlockedUntilTs = 0
		return
	}
	if d.scanState != dispatcherScanRunning && d.scanState != dispatcherScanRunningPending {
		return
	}

	if interrupted {
		d.schemaBlockedUntilTs = 0
		c.enqueueScanLocked(d)
		return
	}
	if d.changefeedStat.lowLatencyMode && schemaBlocked {
		d.scanState = dispatcherScanSchemaBlocked
		d.schemaBlockedUntilTs = schemaBlockedUntilTs
		bucket := c.getSchemaBlockedDispatcherBucket(d)
		bucket.dispatchers.Store(d, struct{}{})
		bucket.dirty.Store(true)
		return
	}
	if d.scanState == dispatcherScanRunningPending {
		d.schemaBlockedUntilTs = 0
		c.enqueueScanLocked(d)
		return
	}

	d.scanState = dispatcherScanIdle
	d.schemaBlockedUntilTs = 0
}

func (c *eventBroker) getSchemaBlockedDispatcherBucket(d *dispatcherStat) *schemaBlockedDispatcherBucket {
	keyspaceMeta := common.KeyspaceMeta{
		ID:   d.info.GetTableSpan().KeyspaceID,
		Name: d.changefeedStat.changefeedID.Keyspace(),
	}
	value, _ := c.schemaBlockedByKeyspace.LoadOrStore(keyspaceMeta, &schemaBlockedDispatcherBucket{})
	return value.(*schemaBlockedDispatcherBucket)
}

func (c *eventBroker) removeSchemaBlockedDispatcher(d *dispatcherStat) {
	keyspaceMeta := common.KeyspaceMeta{
		ID:   d.info.GetTableSpan().KeyspaceID,
		Name: d.changefeedStat.changefeedID.Keyspace(),
	}
	if value, ok := c.schemaBlockedByKeyspace.Load(keyspaceMeta); ok {
		value.(*schemaBlockedDispatcherBucket).dispatchers.Delete(d)
	}
}

func (c *eventBroker) runScanSchemaBlockedDispatchers(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-c.schemaBlockedRetryCh:
	}

	ticker := time.NewTicker(defaultScanSchemaBlockedInterval)
	defer ticker.Stop()
	lastSchemaResolvedTs := make(map[common.KeyspaceMeta]uint64)
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ticker.C:
			c.scanSchemaBlockedDispatchers(lastSchemaResolvedTs)
		}
	}
}

func (c *eventBroker) scanSchemaBlockedDispatchers(lastSchemaResolvedTs map[common.KeyspaceMeta]uint64) {
	c.schemaBlockedByKeyspace.Range(func(key, value any) bool {
		keyspaceMeta := key.(common.KeyspaceMeta)
		bucket := value.(*schemaBlockedDispatcherBucket)
		d := firstSchemaBlockedDispatcher(bucket)
		if d == nil {
			return true
		}

		ddlState, err := c.schemaStore.GetTableDDLEventState(keyspaceMeta, d.info.GetTableSpan().TableID)
		if err != nil {
			bucket.dirty.Store(true)
			return true
		}
		dirty := bucket.dirty.Swap(false)
		lastResolvedTs := lastSchemaResolvedTs[keyspaceMeta]
		if !dirty && ddlState.ResolvedTs <= lastResolvedTs {
			return true
		}
		if ddlState.ResolvedTs > lastResolvedTs {
			lastSchemaResolvedTs[keyspaceMeta] = ddlState.ResolvedTs
		}

		bucket.dispatchers.Range(func(key, _ any) bool {
			d := key.(*dispatcherStat)
			d.scanMu.Lock()
			defer d.scanMu.Unlock()
			if d.isRemoved.Load() || d.scanState != dispatcherScanSchemaBlocked {
				bucket.dispatchers.Delete(d)
				return true
			}
			if ddlState.ResolvedTs <= d.schemaBlockedUntilTs {
				return true
			}
			c.enqueueScanLocked(d)
			d.schemaBlockedUntilTs = 0
			bucket.dispatchers.Delete(d)
			return true
		})
		return true
	})
}

func firstSchemaBlockedDispatcher(bucket *schemaBlockedDispatcherBucket) *dispatcherStat {
	var result *dispatcherStat
	bucket.dispatchers.Range(func(key, _ any) bool {
		d := key.(*dispatcherStat)
		d.scanMu.Lock()
		valid := !d.isRemoved.Load() && d.scanState == dispatcherScanSchemaBlocked
		d.scanMu.Unlock()
		if !valid {
			bucket.dispatchers.Delete(d)
			return true
		}
		result = d
		return false
	})
	return result
}

func (c *eventBroker) getDispatcher(id common.DispatcherID) *atomic.Pointer[dispatcherStat] {
	stat, ok := c.dispatchers.Load(id)
	if ok {
		return stat.(*atomic.Pointer[dispatcherStat])
	}
	stat, ok = c.tableTriggerDispatchers.Load(id)
	if ok {
		return stat.(*atomic.Pointer[dispatcherStat])
	}
	return nil
}

func (c *eventBroker) addDispatcher(info DispatcherInfo) error {
	id := info.GetID()
	span := info.GetTableSpan()
	changefeedID := info.GetChangefeedID()
	start := time.Now()
	status, err := c.tryGetOrSetChangefeedStatus(info)
	if err != nil {
		return err
	}

	if existing := c.getDispatcher(id); existing != nil {
		// REGISTER may be a retry or a recreated collector starting at epoch zero.
		// Release the old store registrations before replacing their ID mappings,
		// then let the new dispatcher follow the normal Ready/RESET handshake.
		c.removeDispatcher(existing.Load().info)
		// Removing the last dispatcher also removes its changefeedStatus. Reacquire
		// it so the replacement is stored in changefeedMap before registration.
		status, err = c.tryGetOrSetChangefeedStatus(info)
		if err != nil {
			return err
		}
	}

	dispatcher := newDispatcherStat(info, uint64(len(c.scanTaskQueues)), uint64(len(c.messageCh)), nil, status)
	dispatcherPtr := &atomic.Pointer[dispatcherStat]{}
	dispatcherPtr.Store(dispatcher)
	status.addDispatcher(id, dispatcherPtr)
	if span.Equal(common.KeyspaceDDLSpan(span.KeyspaceID)) {
		if _, loaded := c.tableTriggerDispatchers.Swap(id, dispatcherPtr); !loaded {
			c.dispatcherCount.Inc()
			c.metricsCollector.metricDispatcherCount.Inc()
		}
		log.Info("register dispatcher",
			zap.Stringer("changefeedID", changefeedID),
			zap.Stringer("dispatcherID", id),
			zap.Int64("tableID", span.GetTableID()),
			zap.Uint64("startTs", info.GetStartTs()),
			zap.Duration("duration", time.Since(start)))
		return nil
	}

	// EventService.registering keeps in-flight registrations visible to drain
	// reports until they are published and counted below.
	success := c.eventStore.RegisterDispatcher(
		changefeedID,
		id,
		span,
		info.GetStartTs(),
		func(resolvedTs uint64, latestCommitTs uint64) {
			d := dispatcherPtr.Load()
			// If the dispatcher is removed, just ignore the notification.
			if d.isRemoved.Load() {
				return
			}
			c.onNotify(d, resolvedTs, latestCommitTs)
		},
		info.IsOnlyReuse(),
		info.GetBdrMode(),
		info.IsLowLatencyMode(),
	)

	if !success {
		if !info.IsOnlyReuse() {
			log.Error("register dispatcher to eventStore failed",
				zap.Stringer("changefeedID", changefeedID),
				zap.Stringer("dispatcherID", id), zap.Int64("tableID", span.GetTableID()),
				zap.Uint64("startTs", info.GetStartTs()))
		}
		status.removeDispatcher(id)
		if status.isEmpty() {
			c.removeChangefeedStatus(status)
		}
		c.sendNotReusableEvent(node.ID(info.GetServerID()), dispatcher)
		return nil
	}

	keyspaceMeta := common.KeyspaceMeta{
		ID:   span.KeyspaceID,
		Name: changefeedID.Keyspace(),
	}
	err = c.schemaStore.RegisterTable(c.ctx, keyspaceMeta, span.GetTableID(), info.GetStartTs())
	if err != nil {
		log.Error("register table to schemaStore failed",
			zap.Uint32("keyspaceID", span.KeyspaceID),
			zap.Stringer("dispatcherID", id), zap.Int64("tableID", span.GetTableID()),
			zap.Uint64("startTs", info.GetStartTs()),
			zap.Error(err),
		)
		// Mark removed to avoid processing notifications before unregister completes.
		dispatcher.markRemoved()
		c.eventStore.UnregisterDispatcher(changefeedID, id)
		status.removeDispatcher(id)
		if status.isEmpty() {
			c.removeChangefeedStatus(status)
		}
		return err
	}
	if _, loaded := c.dispatchers.Swap(id, dispatcherPtr); !loaded {
		c.dispatcherCount.Inc()
		c.metricsCollector.metricDispatcherCount.Inc()
	}
	log.Info("register dispatcher",
		zap.Stringer("changefeedID", changefeedID),
		zap.Stringer("dispatcherID", id),
		zap.Int64("tableID", span.GetTableID()),
		zap.Uint64("startTs", info.GetStartTs()),
		zap.Duration("duration", time.Since(start)))
	return nil
}

func (c *eventBroker) removeDispatcher(dispatcherInfo DispatcherInfo) {
	id := dispatcherInfo.GetID()

	var isTableTriggerDispatcher bool
	statPtr, ok := c.dispatchers.Load(id)
	if !ok {
		statPtr, ok = c.tableTriggerDispatchers.Load(id)
		if !ok {
			return
		}
		isTableTriggerDispatcher = true
	}

	stat := statPtr.(*atomic.Pointer[dispatcherStat]).Load()
	stat.markRemoved()
	c.removeSchemaBlockedDispatcher(stat)
	if err := c.cleanupLargeTxnState(stat); err != nil {
		log.Warn("cleanup large txn state failed when removing dispatcher, scheduled retry",
			zap.Stringer("changefeedID", dispatcherInfo.GetChangefeedID()),
			zap.Stringer("dispatcherID", id),
			zap.Error(err))
	}

	var removed bool
	if isTableTriggerDispatcher {
		removed = c.tableTriggerDispatchers.CompareAndDelete(id, statPtr)
	} else {
		removed = c.dispatchers.CompareAndDelete(id, statPtr)
	}
	if !removed {
		return
	}
	defer c.dispatcherCount.Dec()

	stat.changefeedStat.removeDispatcher(id)
	c.metricsCollector.metricDispatcherCount.Dec()
	changefeedID := dispatcherInfo.GetChangefeedID()

	if stat.changefeedStat.isEmpty() {
		log.Info("All dispatchers for the changefeed are removed, remove the changefeed status",
			zap.Stringer("changefeedID", changefeedID),
		)
		c.removeChangefeedStatus(stat.changefeedStat)
	}

	// Table trigger dispatchers do not register resources in either store.
	if !isTableTriggerDispatcher {
		c.eventStore.UnregisterDispatcher(changefeedID, id)

		span := dispatcherInfo.GetTableSpan()
		keyspaceMeta := common.KeyspaceMeta{
			ID:   span.KeyspaceID,
			Name: changefeedID.Keyspace(),
		}
		_ = c.schemaStore.UnregisterTable(keyspaceMeta, span.TableID)
	}

	log.Info("remove dispatcher",
		zap.Uint64("clusterID", c.tidbClusterID), zap.Stringer("changefeedID", changefeedID),
		zap.Stringer("dispatcherID", id), zap.Int64("tableID", dispatcherInfo.GetTableSpan().GetTableID()),
	)
}

func (c *eventBroker) removeChangefeedStatus(status *changefeedStatus) {
	changefeedID := status.changefeedID
	// SharedFilterStorage is process-global. Only remove the cached filter after we
	// successfully delete this exact changefeedStatus instance, otherwise a newer
	// status for the same changefeed could still be using it.
	if !c.changefeedMap.CompareAndDelete(changefeedID, status) {
		return
	}

	filter.GetSharedFilterStorage().RemoveFilter(changefeedID)
	deleteScanWindowMetrics(changefeedID.String())
}

func (c *eventBroker) resetDispatcher(dispatcherInfo DispatcherInfo) error {
	dispatcherID := dispatcherInfo.GetID()
	start := time.Now()
	statPtr := c.getDispatcher(dispatcherID)
	if statPtr == nil {
		// The dispatcher is not registered, ignore it.
		log.Warn("reset a non-exist dispatcher, ignore it",
			zap.Stringer("changefeedID", dispatcherInfo.GetChangefeedID()),
			zap.Stringer("dispatcherID", dispatcherID),
			zap.Int64("tableID", dispatcherInfo.GetTableSpan().GetTableID()),
			zap.Uint64("startTs", dispatcherInfo.GetStartTs()))
		return nil
	}
	eventServiceResetDispatcherCount.Inc()

	oldStat := statPtr.Load()
	// stale reset request, ignore it.
	if oldStat.epoch >= dispatcherInfo.GetEpoch() {
		return nil
	}
	status, err := c.tryGetOrSetChangefeedStatus(dispatcherInfo)
	if err != nil {
		return err
	}

	// Mark the old dispatcher as removed and cancel its scan before cleaning up
	// resources shared with that scan.
	oldStat.markRemoved()
	c.removeSchemaBlockedDispatcher(oldStat)
	if err := c.cleanupLargeTxnState(oldStat); err != nil {
		log.Warn("cleanup large txn state failed when resetting dispatcher, scheduled retry",
			zap.Stringer("changefeedID", dispatcherInfo.GetChangefeedID()),
			zap.Stringer("dispatcherID", dispatcherID),
			zap.Error(err))
	}

	// Create a new dispatcherStat and replace the old one.
	// The new dispatcherStat will be used for all future operations.
	changefeedID := dispatcherInfo.GetChangefeedID()
	span := dispatcherInfo.GetTableSpan()
	var tableInfo *common.TableInfo
	if !span.Equal(common.KeyspaceDDLSpan(span.KeyspaceID)) {
		var err error
		keyspaceMeta := common.KeyspaceMeta{
			ID:   span.KeyspaceID,
			Name: changefeedID.Keyspace(),
		}
		tableInfo, err = c.schemaStore.GetTableInfo(c.ctx, keyspaceMeta, span.GetTableID(), dispatcherInfo.GetStartTs())
		if err != nil {
			log.Error("get table info from schemaStore failed",
				zap.Stringer("changefeedID", changefeedID),
				zap.Stringer("dispatcherID", dispatcherID),
				zap.Int64("tableID", span.GetTableID()),
				zap.Uint64("startTs", dispatcherInfo.GetStartTs()),
				zap.Error(err))
			return err
		}
	}
	newStat := newDispatcherStat(dispatcherInfo, uint64(len(c.scanTaskQueues)), uint64(len(c.messageCh)), tableInfo, status)
	newStat.copyStatistics(oldStat)

	for {
		if statPtr.CompareAndSwap(oldStat, newStat) {
			status.addDispatcher(dispatcherID, statPtr)
			break
		}
		log.Warn("reset dispatcher failed since the dispatcher is changed concurrently",
			zap.Stringer("changefeedID", changefeedID),
			zap.Stringer("dispatcherID", dispatcherID),
			zap.Int64("tableID", span.GetTableID()),
			zap.Uint64("oldStartTs", oldStat.info.GetStartTs()),
			zap.Uint64("newStartTs", dispatcherInfo.GetStartTs()),
			zap.Uint64("oldEpoch", oldStat.epoch),
			zap.Uint64("newEpoch", newStat.epoch))
		// The dispatcher is changed concurrently, retry it.
		oldStat = statPtr.Load()
		// stale reset request, ignore it.
		if oldStat.epoch >= dispatcherInfo.GetEpoch() {
			return nil
		}
		oldStat.markRemoved()
		c.removeSchemaBlockedDispatcher(oldStat)
		if err := c.cleanupLargeTxnState(oldStat); err != nil {
			log.Warn("cleanup large txn state failed when retrying dispatcher reset, scheduled retry",
				zap.Stringer("changefeedID", changefeedID),
				zap.Stringer("dispatcherID", dispatcherID),
				zap.Error(err))
		}
	}

	log.Info("reset dispatcher",
		zap.Stringer("changefeedID", newStat.changefeedStat.changefeedID),
		zap.Stringer("dispatcherID", newStat.id), zap.Int64("tableID", newStat.info.GetTableSpan().GetTableID()),
		zap.Uint64("originStartTs", oldStat.info.GetStartTs()),
		zap.Uint64("newStartTs", dispatcherInfo.GetStartTs()),
		zap.Uint64("newEpoch", newStat.epoch),
		zap.Duration("resetTime", time.Since(start)))

	c.requestScan(newStat)

	return nil
}

func (c *eventBroker) cleanupLargeTxnState(stat *dispatcherStat) error {
	err := stat.cleanupLargeTxnState()
	if err != nil {
		c.pendingLargeTxnCleanup.Store(stat, struct{}{})
		return err
	}
	c.pendingLargeTxnCleanup.Delete(stat)
	return nil
}

func (c *eventBroker) retryPendingLargeTxnCleanup() {
	c.pendingLargeTxnCleanup.Range(func(key, _ any) bool {
		stat := key.(*dispatcherStat)
		if err := stat.cleanupLargeTxnState(); err == nil {
			c.pendingLargeTxnCleanup.Delete(stat)
		}
		return true
	})
}

func (c *eventBroker) runLargeTxnCleanupWorker(
	ctx context.Context, interval time.Duration,
) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ticker.C:
			c.retryPendingLargeTxnCleanup()
		}
	}
}

func (c *eventBroker) tryGetOrSetChangefeedStatus(info DispatcherInfo) (*changefeedStatus, error) {
	changefeedID := info.GetChangefeedID()
	filterConfig := info.GetFilterConfig()
	if filterConfig == nil || filterConfig.FilterConfig == nil {
		return nil, errors.ErrInvalidReplicaConfig.GenWithStackByArgs(
			"dispatcher filter config is required")
	}
	if stat, ok := c.changefeedMap.Load(changefeedID); ok {
		return stat.(*changefeedStatus), nil
	}

	// Filter config is changefeed scoped. In production, a config change must pause the
	// changefeed first, which closes all related dispatchers and removes the old
	// changefeedStatus before a new one is created. So within one changefeedStatus
	// lifecycle we expect filter config and timezone to stay stable.
	txnOrderMatcher, err := ordering.NewTxnOrderMatcher(filterConfig.TxnOrderTables, filterConfig.CaseSensitive)
	if err != nil {
		return nil, err
	}

	changefeedFilter, err := filter.GetSharedFilterStorage().GetOrSetFilter(
		changefeedID, filterConfig, c.timezone)
	if err != nil {
		return nil, err
	}

	status := newChangefeedStatus(changefeedID, info.GetSyncPointInterval())
	status.lowLatencyMode = info.IsLowLatencyMode()
	status.filter = changefeedFilter
	status.txnOrderMatcher = txnOrderMatcher
	status.mounter = event.NewMounter(c.tz, info.GetIntegrity())
	actual, loaded := c.changefeedMap.LoadOrStore(changefeedID, status)
	if loaded {
		return actual.(*changefeedStatus), nil
	}
	if status.lowLatencyMode {
		select {
		case c.schemaBlockedRetryCh <- struct{}{}:
		default:
		}
	}
	log.Info("new changefeed status", zap.Stringer("changefeedID", changefeedID))
	if status.scanWindowController != nil {
		initializeScanWindowMetrics(changefeedID.String())
	}
	return status, nil
}

func (c *eventBroker) getOrSetChangefeedStatus(info DispatcherInfo) *changefeedStatus {
	status, err := c.tryGetOrSetChangefeedStatus(info)
	if err != nil {
		log.Error("create changefeed status failed",
			zap.Stringer("changefeedID", info.GetChangefeedID()),
			zap.Error(err))
		return nil
	}
	return status
}

func (c *eventBroker) handleDispatcherHeartbeat(heartbeat *DispatcherHeartBeatWithServerID) {
	responseMap := make(map[string]*event.DispatcherHeartbeatResponse)
	changedChangefeeds := make(map[*changefeedStatus]struct{})
	now := time.Now().Unix()
	handleProgress := func(dispatcherID common.DispatcherID, checkpointTs uint64, heartbeatEpoch uint64, checkEpoch bool) {
		dispatcherPtr := c.getDispatcher(dispatcherID)
		// Can't find the dispatcher, it means the dispatcher is removed.
		if dispatcherPtr == nil {
			response, ok := responseMap[heartbeat.serverID]
			if !ok {
				response = event.NewDispatcherHeartbeatResponse()
				responseMap[heartbeat.serverID] = response
			}
			response.Append(event.NewDispatcherState(dispatcherID, event.DSStateRemoved))
			return
		}
		dispatcher := dispatcherPtr.Load()
		if checkEpoch && heartbeatEpoch != dispatcher.epoch {
			fields := []zap.Field{
				zap.Stringer("changefeedID", dispatcher.changefeedStat.changefeedID),
				zap.Stringer("dispatcherID", dispatcher.id),
				zap.Uint64("heartbeatEpoch", heartbeatEpoch),
				zap.Uint64("dispatcherEpoch", dispatcher.epoch),
				zap.Uint64("checkpointTs", checkpointTs),
			}
			if heartbeatEpoch < dispatcher.epoch {
				log.Warn("ignore dispatcher heartbeat from stale epoch", fields...)
			} else {
				// Dispatcher reset requests and heartbeat messages are routed through
				// different EventService queues, so a heartbeat from the next epoch can
				// be handled before the corresponding reset request is applied.
				log.Debug("ignore dispatcher heartbeat before reset is applied", fields...)
			}
			return
		}
		// TODO: Should we check if the dispatcher's serverID is the same as the heartbeat's serverID?
		if dispatcher.checkpointTs.Load() < checkpointTs {
			dispatcher.checkpointTs.Store(checkpointTs)
		}
		// Update the last received heartbeat time to the current time.
		dispatcher.lastReceivedHeartbeatTime.Store(now)
		changedChangefeeds[dispatcher.changefeedStat] = struct{}{}
	}
	if heartbeat.heartbeat.Version >= event.DispatcherHeartbeatVersion2 {
		for _, dp := range heartbeat.heartbeat.DispatcherProgresses {
			handleProgress(dp.DispatcherID, dp.CheckpointTs, dp.Epoch, true)
		}
	} else {
		for _, dp := range heartbeat.heartbeat.DispatcherProgressesLegacy {
			handleProgress(dp.DispatcherID, dp.CheckpointTs, 0, false)
		}
	}
	c.sendDispatcherResponse(responseMap)
}

func (c *eventBroker) handleCongestionControl(from node.ID, m *event.CongestionControl) {
	availables := m.GetAvailables()
	if len(availables) == 0 {
		return
	}

	holder := make(map[common.GID]uint64, len(availables))
	usage := make(map[common.GID]float64, len(availables))
	memoryRelease := make(map[common.GID]uint32, len(availables))
	dispatcherAvailable := make(map[common.DispatcherID]uint64, len(availables))
	for _, item := range availables {
		holder[item.Gid] = item.Available
		if m.HasUsageRatio() {
			usage[item.Gid] = item.UsageRatio
		}
		memoryRelease[item.Gid] = item.MemoryReleaseCount
		for dispatcherID, available := range item.DispatcherAvailable {
			dispatcherAvailable[dispatcherID] = available
		}
	}

	now := time.Now()
	c.changefeedMap.Range(func(k, v interface{}) bool {
		changefeedID := k.(common.ChangeFeedID)
		changefeed := v.(*changefeedStatus)
		availableInMsg, ok := holder[changefeedID.ID()]
		if ok {
			changefeed.availableMemoryQuota.Store(from, atomic.NewUint64(availableInMsg))
			eventServiceAvailableMemoryQuotaGaugeVec.WithLabelValues(changefeedID.String()).Set(float64(availableInMsg))
			c.clearMissingQuota(from, changefeedID, now)
		}
		if m.HasUsageRatio() {
			if ratio, okUsage := usage[changefeedID.ID()]; okUsage && ok {
				changefeed.updateMemoryUsage(now, ratio, memoryRelease[changefeedID.ID()])
			}
		}
		return true
	})

	c.dispatchers.Range(func(k, v interface{}) bool {
		dispatcherID := k.(common.DispatcherID)
		dispatcher := v.(*atomic.Pointer[dispatcherStat]).Load()
		available, ok := dispatcherAvailable[dispatcherID]
		if ok {
			dispatcher.availableMemoryQuota.Store(available)
		}
		return true
	})
}

func (c *eventBroker) sendDispatcherResponse(responseMap map[string]*event.DispatcherHeartbeatResponse) {
	for serverID, response := range responseMap {
		msg := messaging.NewSingleTargetMessage(node.ID(serverID), messaging.EventCollectorTopic, response)
		c.msgSender.SendCommand(msg)
	}
}
