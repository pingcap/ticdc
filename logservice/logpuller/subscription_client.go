// Copyright 2023 PingCAP, Inc.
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

package logpuller

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/logservice/logpuller/regionlock"
	"github.com/pingcap/ticdc/logservice/txnutil"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/security"
	"github.com/pingcap/ticdc/utils/deque"
	"github.com/pingcap/ticdc/utils/dynstream"
	"github.com/tikv/client-go/v2/tikv"
	pd "github.com/tikv/pd/client"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	// Maximum total sleep time(in ms), 20 seconds.
	tikvRequestMaxBackoff = 20000

	// TiCDC always interacts with region leader, every time something goes wrong,
	// failed region will be reloaded via `BatchLoadRegionsWithKeyRange` API. So we
	// don't need to force reload region anymore.
	regionScheduleReload = false

	resolveLockMinInterval  time.Duration = 10 * time.Second
	resolveLockTickInterval time.Duration = 2 * time.Second
	resolveLockFence        time.Duration = 4 * time.Second
)

var (
	metricResolveLockSuccessCounter = subscriptionClientResolveLockCounter.WithLabelValues("success")
	metricResolveLockFailureCounter = subscriptionClientResolveLockCounter.WithLabelValues("failure")

	metricSubscriptionClientDSChannelSize     = dynstream.DynamicStreamEventChanSize.WithLabelValues("event-store")
	metricSubscriptionClientDSPendingQueueLen = dynstream.DynamicStreamPendingQueueLen.WithLabelValues("event-store")
)

// To generate an ID for a new subscription.
var subscriptionIDGen atomic.Uint64

// subscriptionID is a unique identifier for a subscription.
// It is used as `RequestId` in region requests to remote store.
type SubscriptionID uint64

const InvalidSubscriptionID SubscriptionID = 0

type resolveLockTask struct {
	startKey   []byte
	keyspaceID uint32
	regionID   uint64
	targetTs   uint64
	state      *regionlock.LockedRangeState
}

// rangeTask represents a task to subscribe a range span of a table.
// It can be a part of a table or a whole table, it also can be a part of a region.
type rangeTask struct {
	span           heartbeatpb.TableSpan
	subscribedSpan *subscribedSpan
	filterLoop     bool
	priority       ScanPriorityLevel
}

// upstreamHandle contains the stable TiKV and PD dependencies shared by the
// region request pipeline.
type upstreamHandle struct {
	pd          pd.Client
	regionCache *tikv.RegionCache
	pdClock     pdutil.Clock
	credential  *security.Credential
	clusterID   uint64
}

// initialize loads the cluster metadata needed by region request workers. It
// must run before the scheduler starts any workers.
func (u *upstreamHandle) initialize(ctx context.Context) {
	u.clusterID = u.pd.GetClusterID(ctx)
}

// subscriptionClient is used to subscribe events of table ranges from TiKV.
// All exported Methods are thread-safe.
type SubscriptionClient interface {
	common.SubModule
	// allocate a unique id for the subscription
	AllocSubscriptionID() SubscriptionID
	// subscribe a table span. scanPriority is the minimum priority of every
	// Region request in the subscription, including retries.
	Subscribe(
		subID SubscriptionID,
		span heartbeatpb.TableSpan,
		startTs uint64,
		consumeKVEvents func(raw []common.RawKVEntry, wakeCallback func()) bool,
		advanceResolvedTs func(ts uint64),
		advanceInterval int64,
		bdrMode bool,
		scanPriority ScanPriorityLevel,
	)
	// unsubscribe a table span
	Unsubscribe(subID SubscriptionID)
}

type subscriptionClient struct {
	ctx      context.Context
	cancel   context.CancelFunc
	upstream *upstreamHandle

	lockResolver txnutil.DataLockResolver

	// failureHandler handles failed regions and owns reschedule/retry decisions.
	failureHandler *regionFailureHandler
	// eventSink delivers region events and owns dynstream interaction.
	eventSink *regionEventSink
	// spanRegistry tracks spans that receive Region events and runs their
	// background maintenance. A split subscription registers its children here.
	spanRegistry *spanRegistry
	// regionScheduler assigns locked region requests to per-store workers.
	regionScheduler *regionRequestScheduler
	// memoryQuota owns event-memory accounting and initial-scan admission.
	memoryQuota *memoryQuotaController
	// logicalSubscriptions maps each caller-assigned ID to its Subscribe call,
	// whether it is still planning, using one span, or using internal child spans.
	// Unsubscribe looks up this map; entries remain until all Region ranges are
	// released, or are removed immediately if canceled before activation.
	logicalSubscriptions sync.Map // SubscriptionID -> *logicalSubscription
	splitConfig          config.PullerSplitConfig

	// subscriptionCh queues new subscriptions for initialization. Once their
	// spans are selected and registered, they submit ordinary range tasks.
	subscriptionCh chan *logicalSubscription
	// rangeTaskCh queues ranges of registered spans for Region discovery and
	// scheduling in handleRangeTasks, including retries of existing requests.
	rangeTaskCh chan rangeTask
	// resolveLockTaskCh is used to receive resolve lock tasks.
	// The tasks will be handled in `handleResolveLockTasks` goroutine.
	resolveLockTaskCh      chan resolveLockTask
	resolveLockRateLimiter *resolveLockRateLimiter
}

// NewSubscriptionClient creates a client.
func NewSubscriptionClient(
	pd pd.Client,
	lockResolver txnutil.DataLockResolver,
	credential *security.Credential,
) SubscriptionClient {
	subClient := &subscriptionClient{
		upstream: &upstreamHandle{
			pd:          pd,
			regionCache: appcontext.GetService[*tikv.RegionCache](appcontext.RegionCache),
			pdClock:     appcontext.GetService[pdutil.Clock](appcontext.DefaultPDClock),
			credential:  credential,
		},
		lockResolver: lockResolver,

		subscriptionCh:         make(chan *logicalSubscription, 1024),
		rangeTaskCh:            make(chan rangeTask, 1024),
		resolveLockTaskCh:      make(chan resolveLockTask, 1024),
		resolveLockRateLimiter: newResolveLockRateLimiter(),
	}
	subClient.ctx, subClient.cancel = context.WithCancel(context.Background())
	pullerConfig := config.GetGlobalServerConfig().Debug.Puller
	subClient.splitConfig = pullerConfig.SpanSplit
	failpoint.Inject("scaleDownSpanSplitRegionCounts", func() {
		// Let the integration test exercise the minimum settings with 16 Regions.
		const scale = 50000
		subClient.splitConfig.RegionThreshold /= scale
		subClient.splitConfig.RegionCountPerSpan /= scale
	})
	subClient.memoryQuota = newMemoryQuotaController(
		pullerConfig.MemoryQuota, pullerConfig.ScanBaseSize)
	subClient.failureHandler = newRegionFailureHandler(
		subClient.upstream.regionCache,
		subClient.onTableDrained,
		subClient.scheduleRegionRequest,
		subClient.scheduleRangeRequest,
	)
	subClient.eventSink = newRegionEventSink(
		subClient.ctx,
		subClient.failureHandler,
		subClient.memoryQuota,
	)
	subClient.spanRegistry = newSpanRegistry(subClient.upstream.pd, subClient.upstream.pdClock)
	subClient.regionScheduler = newRegionRequestScheduler(
		subClient.upstream,
		subClient.eventSink,
		subClient.failureHandler,
		subClient.memoryQuota,
	)
	return subClient
}

func (s *subscriptionClient) Name() string {
	return appcontext.SubscriptionClient
}

// AllocsubscriptionID gets an ID can be used in `Subscribe`.
func (s *subscriptionClient) AllocSubscriptionID() SubscriptionID {
	return SubscriptionID(subscriptionIDGen.Add(1))
}

func (s *subscriptionClient) updateMetrics(ctx context.Context) error {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			s.regionScheduler.UpdateMetrics()
			s.eventSink.UpdateMetrics()
			s.memoryQuota.UpdateMetrics()
			s.spanRegistry.UpdateMetrics()
		}
	}
}

// Subscribe starts pulling events for a table key range from startTs. TableID
// must be nonzero. The supplied subID identifies the subscription to Unsubscribe.
//
// Initialization runs asynchronously: it selects and registers the spans, then
// submits their Region scheduling tasks. With span splitting enabled, it first
// counts Regions to decide whether to create internal child spans. All children
// use the supplied consumer, and advanceResolvedTs receives their minimum
// consumed progress.
func (s *subscriptionClient) Subscribe(
	subID SubscriptionID,
	span heartbeatpb.TableSpan,
	startTs uint64,
	consumeKVEvents func(raw []common.RawKVEntry, wakeCallback func()) bool,
	advanceResolvedTs func(ts uint64),
	advanceInterval int64,
	bdrMode bool,
	scanPriority ScanPriorityLevel,
) {
	if span.TableID == 0 {
		log.Panic("subscription client subscribe with zero TableID")
		return
	}

	rt := newSubscribedSpan(
		s.ctx,
		s.resolveLockRateLimiter,
		s.resolveLockTaskCh,
		subID,
		span,
		startTs,
		consumeKVEvents,
		advanceResolvedTs,
		advanceInterval,
		bdrMode,
		s.upstream.pdClock,
		time.Duration(config.GetGlobalServerConfig().Debug.Puller.OldStartTsScanLowPriorityThreshold),
	)
	rt.baseScanPriority = normalizeScanPriority(scanPriority)
	sub := &logicalSubscription{span: rt}
	s.logicalSubscriptions.Store(subID, sub)

	select {
	case <-s.ctx.Done():
		log.Warn("subscribes span failed, the subscription client has closed")
	case s.subscriptionCh <- sub:
		log.Info("subscribes span done", zap.Uint64("subscriptionID", uint64(subID)),
			zap.Int64("tableID", span.TableID), zap.Uint64("startTs", startTs))
	}
}

// Unsubscribe cancels the Subscribe call identified by subID, including any
// internal child spans. Active Region requests are deregistered asynchronously;
// a subscription still planning its spans is canceled before requests are made.
func (s *subscriptionClient) Unsubscribe(subID SubscriptionID) {
	value, ok := s.logicalSubscriptions.Load(subID)
	if !ok {
		log.Warn("unknown subscription", zap.Uint64("subscriptionID", uint64(subID)))
		return
	}
	sub := value.(*logicalSubscription)
	sub.mu.Lock()
	if !sub.active {
		// Planning has no registered Region ranges to drain. Mark the original
		// span stopped so a queued task or completed plan cannot activate it.
		sub.span.stopped.Store(true)
		s.logicalSubscriptions.CompareAndDelete(subID, sub)
		sub.mu.Unlock()
		return
	}
	split := sub.split
	sub.mu.Unlock()
	if split != nil {
		split.stop()
	} else {
		s.setTableStopped(sub.span)
	}
}

func (s *subscriptionClient) Run(ctx context.Context) error {
	s.upstream.initialize(ctx)

	g, ctx := errgroup.WithContext(ctx)

	// The goroutines are listed by data flow; errgroup does not guarantee their
	// actual startup order.
	g.Go(func() error { return s.handleSubscriptions(ctx) })
	g.Go(func() error { return s.handleRangeTasks(ctx) })
	g.Go(func() error { return s.regionScheduler.Run(ctx, g) })
	g.Go(func() error { return s.failureHandler.Run(ctx) })
	g.Go(func() error { return s.spanRegistry.Run(ctx) })
	g.Go(func() error { return s.handleResolveLockTasks(ctx) })
	g.Go(func() error { return s.updateMetrics(ctx) })

	log.Info("subscription client starts")
	defer log.Info("subscription client exits")
	return g.Wait()
}

// Close closes the client. Must be called after `Run` returns.
func (s *subscriptionClient) Close(ctx context.Context) error {
	s.cancel()
	s.eventSink.Close()
	s.regionScheduler.Close()
	return nil
}

func (s *subscriptionClient) setTableStopped(rt *subscribedSpan) {
	log.Info("subscription client starts to stop table",
		zap.Uint64("subscriptionID", uint64(rt.subID)))

	// Set stopped to true so we can stop handling region events from the table,
	// then notify every existing worker to deregister the subscription.
	if rt.stopped.CompareAndSwap(false, true) {
		// Wake event receivers and scan admission so they can observe stopped.
		s.memoryQuota.WakeAll()
		s.regionScheduler.BroadcastDeregister(rt.subID, rt.filterLoop)
		if rt.rangeLock.Stop() {
			s.onTableDrained(rt)
		}
	}
}

func (s *subscriptionClient) onTableDrained(rt *subscribedSpan) {
	log.Info("subscription client stop span is finished",
		zap.Uint64("subscriptionID", uint64(rt.subID)))

	err := s.eventSink.RemovePath(rt.subID)
	if err != nil {
		log.Warn("subscription client remove path failed",
			zap.Uint64("subscriptionID", uint64(rt.subID)),
			zap.Error(err))
	}
	s.spanRegistry.Remove(rt.subID)
	if rt.splitSubscription != nil {
		rt.splitSubscription.drained(rt.subID)
	} else {
		s.removeLogicalSubscription(rt)
	}
}

// removeLogicalSubscription removes the original span's caller-assigned ID.
// Checking the span as well as the ID keeps delayed cleanup from removing a
// different Subscribe call that has since registered the same ID.
func (s *subscriptionClient) removeLogicalSubscription(span *subscribedSpan) {
	if value, ok := s.logicalSubscriptions.Load(span.subID); ok && value.(*logicalSubscription).span == span {
		s.logicalSubscriptions.CompareAndDelete(span.subID, value)
	}
}

// activateSubscription registers the spans that will pull Region events. A
// single span keeps the caller's ID; multiple spans each receive an internal ID.
// Activation and cancellation share sub.mu so a stopped subscription cannot
// register paths and cancellation always sees the complete registered set.
func (s *subscriptionClient) activateSubscription(sub *logicalSubscription, spans []heartbeatpb.TableSpan) []*subscribedSpan {
	sub.mu.Lock()
	defer sub.mu.Unlock()
	if sub.span.stopped.Load() {
		return nil
	}
	var subscriptions []*subscribedSpan
	if len(spans) == 1 {
		s.spanRegistry.Add(sub.span)
		s.eventSink.AddPath(sub.span)
		subscriptions = []*subscribedSpan{sub.span}
	} else {
		sub.split = newSplitSubscription(s, sub.span)
		subscriptions = sub.split.prepare(spans)
	}
	sub.active = true
	return subscriptions
}

// handleSubscriptions plans new subscriptions with bounded concurrency, activates
// their selected spans, and submits Region scheduling tasks. All event paths are
// registered before the client queues the first range task for a subscription.
func (s *subscriptionClient) handleSubscriptions(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(1024)
	for {
		select {
		case <-ctx.Done():
			if err := g.Wait(); err != nil {
				return err
			}
			return ctx.Err()
		case sub := <-s.subscriptionCh:
			g.Go(func() error {
				spans, regionCount, err := sub.planSpans(ctx, s.upstream.regionCache, s.splitConfig)
				if err != nil {
					return err
				}
				if len(spans) == 0 {
					return nil
				}
				subscriptions := s.activateSubscription(sub, spans)
				if len(subscriptions) > 1 {
					log.Info("split upstream subscription into internal spans",
						zap.Uint64("subscriptionID", uint64(sub.span.subID)),
						zap.Int64("tableID", sub.span.span.TableID),
						zap.Int("regionCount", regionCount),
						zap.Int("spanCount", len(subscriptions)))
				}
				for _, span := range subscriptions {
					if err := ctx.Err(); err != nil {
						return err
					}
					if sub.span.stopped.Load() {
						return nil
					}
					s.scheduleRangeRequest(ctx, rangeTask{
						span:           span.span,
						subscribedSpan: span,
						filterLoop:     span.filterLoop,
						priority:       span.baseScanPriority,
					})
				}
				return ctx.Err()
			})
		}
	}
}

func (s *subscriptionClient) handleRangeTasks(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	// Limit the concurrent number of goroutines to convert range tasks to region tasks.
	g.SetLimit(1024)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case task := <-s.rangeTaskCh:
			g.Go(func() error {
				return s.divideSpanAndScheduleRegionRequests(ctx, task)
			})
		}
	}
}

// divideSpanAndScheduleRegionRequests processes the specified span by dividing it into
// manageable regions and schedules requests to subscribe to these regions.
// 1. Load regions from PD.
// 2. Find the intersection of each region.span and the subscribedSpan.span.
// 3. Schedule a region request to subscribe the region.
func (s *subscriptionClient) divideSpanAndScheduleRegionRequests(
	ctx context.Context,
	task rangeTask,
) error {
	subscribedSpan := task.subscribedSpan
	return forEachRegionInRange(ctx, s.upstream.regionCache, task.span, subscribedSpan, func(regionMeta *metapb.Region) {
		regionSpan := heartbeatpb.TableSpan{
			StartKey:   regionMeta.StartKey,
			EndKey:     regionMeta.EndKey,
			KeyspaceID: subscribedSpan.span.KeyspaceID,
		}
		// PD uses an empty EndKey for an unbounded Region. Normalize it to
		// the table span representation before intersecting the two ranges.
		regionSpan = common.HackTableSpan(regionSpan)
		intersectSpan := common.GetIntersectSpan(subscribedSpan.span, regionSpan)
		if common.IsEmptySpan(intersectSpan) {
			log.Panic("subscription client check spans intersect shouldn't fail",
				zap.Uint64("subscriptionID", uint64(subscribedSpan.subID)))
		}
		verID := tikv.NewRegionVerID(regionMeta.Id, regionMeta.RegionEpoch.ConfVer, regionMeta.RegionEpoch.Version)
		regionInfo := newRegionInfo(verID, intersectSpan, nil, subscribedSpan, task.filterLoop)
		regionInfo.scanPriority = normalizeScanPriority(task.priority)
		s.scheduleRegionRequestForSpan(ctx, regionInfo, task.span)
	})
}

// A direct Region retry owns the entire range of the failed request.
func (s *subscriptionClient) scheduleRegionRequest(ctx context.Context, region regionInfo) {
	s.scheduleRegionRequestForSpan(ctx, region, region.span)
}

// Lock the full subscribed part of the Region even when a smaller range task
// discovers it after a merge. Only stale retries are limited to the task's span.
func (s *subscriptionClient) scheduleRegionRequestForSpan(
	ctx context.Context, region regionInfo, requested heartbeatpb.TableSpan,
) {
	lockRangeResult := region.subscribedSpan.rangeLock.LockRange(
		ctx, region.span.StartKey, region.span.EndKey, region.verID.GetID(), region.verID.GetVer())

	if lockRangeResult.Status == regionlock.LockRangeStatusWait {
		lockRangeResult = lockRangeResult.WaitFn()
	}

	switch lockRangeResult.Status {
	case regionlock.LockRangeStatusSuccess:
		region.lockedRangeState = lockRangeResult.LockedRangeState
		if isHighScanPriority(region.subscribedSpan.baseScanPriority) {
			region.scanPriority = ScanPriorityHigh
		}
		region.scanPriority = region.subscribedSpan.priorityPolicy.resolve(
			region.scanPriority,
			region.resolvedTs(),
			s.upstream.pdClock.CurrentTime(),
		)
		s.regionScheduler.Submit(region)
	case regionlock.LockRangeStatusStale:
		for _, r := range lockRangeResult.RetryRanges {
			gap := common.GetIntersectSpan(requested, r)
			if common.IsEmptySpan(gap) {
				continue
			}
			task := rangeTask{
				span:           gap,
				subscribedSpan: region.subscribedSpan,
				filterLoop:     region.filterLoop,
				priority:       region.scanPriority,
			}
			// Never wait for space in rangeTaskCh while holding a range worker
			// slot. Its only consumer may be waiting for that slot.
			s.failureHandler.scheduleRecovery(ctx, task.subscribedSpan, gap, 0, func() {
				s.scheduleRangeRequest(ctx, task)
			})
		}
	default:
		return
	}
}

func (s *subscriptionClient) scheduleRangeRequest(
	ctx context.Context,
	task rangeTask,
) {
	select {
	case <-ctx.Done():
	case s.rangeTaskCh <- task:
	}
}

func (s *subscriptionClient) handleResolveLockTasks(ctx context.Context) error {
	doResolve := func(task resolveLockTask) []byte {
		keyspaceID := task.keyspaceID
		regionID := task.regionID
		state := task.state
		targetTs := task.targetTs
		key := resolveLockKey{keyspaceID: keyspaceID, regionID: regionID}

		if !state.Initialized.Load() || state.ResolvedTs.Load() >= targetTs {
			s.resolveLockRateLimiter.cancel(key)
			return nil
		}

		nextKey, err := s.lockResolver.ResolveDataLocks(ctx, keyspaceID, regionID, targetTs, task.startKey)
		if err == nil && nextKey != nil {
			return nextKey // Keep this region pending across turns.
		}
		s.resolveLockRateLimiter.finish(key, time.Now())
		if err != nil {
			metricResolveLockFailureCounter.Inc()
			log.Warn("subscription client resolve lock fail",
				zap.Uint32("keyspaceID", keyspaceID),
				zap.Uint64("regionID", regionID),
				zap.Uint64("targetTs", targetTs),
				zap.Any("state", state),
				zap.Error(err))
		} else {
			metricResolveLockSuccessCounter.Inc()
		}
		return nil
	}

	// Keep continuations on the worker: sending one back to a full ingress
	// channel would block its only reader. Admit waiting regions ahead of a
	// continuation, keeping at most one channel's worth of waiting tasks locally.
	ready := deque.NewDequeDefault[resolveLockTask]()
	for ctx.Err() == nil {
		task, ok := ready.PopFront()
		if !ok {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case task = <-s.resolveLockTaskCh:
			}
		}
		if next := doResolve(task); next != nil {
			admit := max(0, cap(s.resolveLockTaskCh)-ready.Length()-1)
			for range min(len(s.resolveLockTaskCh), admit) {
				ready.PushBack(<-s.resolveLockTaskCh)
			}
			task.startKey = next
			ready.PushBack(task)
		}
	}
	return ctx.Err()
}
