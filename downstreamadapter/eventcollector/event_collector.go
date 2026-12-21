// Copyright 2024 PingCAP, Inc.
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

package eventcollector

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/dispatcher"
	"github.com/pingcap/ticdc/eventpb"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/utils/chann"
	"github.com/pingcap/ticdc/utils/dynstream"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	receiveChanSize               = 1024 * 8
	commonMsgRetryQuota           = 3 // The number of retries for most droppable dispatcher requests.
	eventServiceHeartbeatInterval = 10 * time.Second
)

// DispatcherMessage is the message send to EventService.
type DispatcherMessage struct {
	Message *messaging.TargetMessage
	// Droppable indicates whether the message can be dropped after repeated delivery failures.
	//
	// This is based on the assumption that:
	// - Most dispatcher requests target local event services (safe to retry indefinitely)
	// - Remote requests can be dropped (system can progress without them, may cause temporary delays)
	//
	// Why not retry all messages indefinitely?
	// Permanently unavailable remote targets would cause messages
	// to accumulate in the queue permanently.
	//
	// TODO: Implement application-level retry logic for better architectural flexibility.
	Droppable  bool
	RetryQuota int
}

func newDispatcherMessage(msg *messaging.TargetMessage, droppable bool, retryQuota int) DispatcherMessage {
	return DispatcherMessage{
		Message:    msg,
		Droppable:  droppable,
		RetryQuota: retryQuota,
	}
}

func (d *DispatcherMessage) decrAndCheckRetry() bool {
	if !d.Droppable {
		return true
	}
	d.RetryQuota--
	return d.RetryQuota > 0
}

type changefeedStat struct {
	changefeedID common.ChangeFeedID
	// Prometheus metrics
	metricMemoryUsageMax      prometheus.Gauge
	metricMemoryUsageUsed     prometheus.Gauge
	metricMemoryUsageMaxRedo  prometheus.Gauge
	metricMemoryUsageUsedRedo prometheus.Gauge
	dispatcherCount           atomic.Int32
	memoryReleaseCount        atomic.Uint32
}

func newChangefeedStat(changefeedID common.ChangeFeedID) *changefeedStat {
	return &changefeedStat{
		changefeedID:              changefeedID,
		metricMemoryUsageMax:      dynamicStreamMemoryUsage.WithLabelValues("event-collector", "max", changefeedID.Keyspace(), changefeedID.Name()),
		metricMemoryUsageUsed:     dynamicStreamMemoryUsage.WithLabelValues("event-collector", "used", changefeedID.Keyspace(), changefeedID.Name()),
		metricMemoryUsageMaxRedo:  dynamicStreamMemoryUsage.WithLabelValues("event-collector-redo", "max", changefeedID.Keyspace(), changefeedID.Name()),
		metricMemoryUsageUsedRedo: dynamicStreamMemoryUsage.WithLabelValues("event-collector-redo", "used", changefeedID.Keyspace(), changefeedID.Name()),
	}
}

func (c *changefeedStat) removeMetrics() {
	dynamicStreamMemoryUsage.DeleteLabelValues("event-collector", "max", c.changefeedID.Keyspace(), c.changefeedID.Name())
	dynamicStreamMemoryUsage.DeleteLabelValues("event-collector", "used", c.changefeedID.Keyspace(), c.changefeedID.Name())
	dynamicStreamMemoryUsage.DeleteLabelValues("event-collector-redo", "max", c.changefeedID.Keyspace(), c.changefeedID.Name())
	dynamicStreamMemoryUsage.DeleteLabelValues("event-collector-redo", "used", c.changefeedID.Keyspace(), c.changefeedID.Name())
}

/*
EventCollector is the relay between EventService and DispatcherManager, responsible for:
1. Send dispatcher request to EventService.
2. Collect the events from EvenService and dispatch them to different dispatchers.
EventCollector is an instance-level component.
*/
type EventCollector struct {
	serverId      node.ID
	dispatcherMap sync.Map // key: dispatcherID, value: dispatcherStat
	changefeedMap sync.Map // key: changefeedID.GID, value: *changefeedStat

	mc messaging.MessageCenter

	logCoordinatorClient *LogCoordinatorClient

	// dispatcherMessageChan buffers requests to the EventService.
	// It automatically retries failed requests up to a configured maximum retry limit.
	dispatcherMessageChan *chann.DrainableChann[DispatcherMessage]

	receiveChannels     []chan *messaging.TargetMessage
	redoReceiveChannels []chan *messaging.TargetMessage
	// ds is the dynamicStream for dispatcher events.
	// All the events from event service will be sent to ds to handle.
	// ds will dispatch the events to different dispatchers according to the dispatcherID.
	ds dynstream.DynamicStream[common.GID, common.DispatcherID, dispatcher.DispatcherEvent, *dispatcherStat, *EventsHandler]
	// redoDs is the dynamicStream for redo dispatcher events.
	redoDs dynstream.DynamicStream[common.GID, common.DispatcherID, dispatcher.DispatcherEvent, *dispatcherStat, *EventsHandler]

	g      *errgroup.Group
	cancel context.CancelFunc

	metricDispatcherReceivedKVEventCount         prometheus.Counter
	metricDispatcherReceivedResolvedTsEventCount prometheus.Counter
	metricReceiveEventLagDuration                prometheus.Observer

	metricRedoDispatcherReceivedKVEventCount         prometheus.Counter
	metricRedoDispatcherReceivedResolvedTsEventCount prometheus.Counter

	metricDSEventChanSize     prometheus.Gauge
	metricDSPendingQueue      prometheus.Gauge
	metricDSEventChanSizeRedo prometheus.Gauge
	metricDSPendingQueueRedo  prometheus.Gauge
}

func New(serverId node.ID) *EventCollector {
	receiveChannels := make([]chan *messaging.TargetMessage, config.DefaultBasicEventHandlerConcurrency)
	redoReceiveChannels := make([]chan *messaging.TargetMessage, config.DefaultBasicEventHandlerConcurrency)
	for i := 0; i < config.DefaultBasicEventHandlerConcurrency; i++ {
		receiveChannels[i] = make(chan *messaging.TargetMessage, receiveChanSize)
		redoReceiveChannels[i] = make(chan *messaging.TargetMessage, receiveChanSize)
	}
	eventCollector := &EventCollector{
		serverId:                             serverId,
		dispatcherMap:                        sync.Map{},
		dispatcherMessageChan:                chann.NewAutoDrainChann[DispatcherMessage](),
		mc:                                   appcontext.GetService[messaging.MessageCenter](appcontext.MessageCenter),
		receiveChannels:                      receiveChannels,
		redoReceiveChannels:                  redoReceiveChannels,
		metricDispatcherReceivedKVEventCount: dispatcherReceivedEventCount.WithLabelValues("KVEvent", "eventDispatcher"),
		metricDispatcherReceivedResolvedTsEventCount: dispatcherReceivedEventCount.WithLabelValues("ResolvedTs", "eventDispatcher"),
		metricReceiveEventLagDuration:                eventCollectorReceivedEventLagDuration.WithLabelValues("Msg"),

		metricRedoDispatcherReceivedKVEventCount:         dispatcherReceivedEventCount.WithLabelValues("KVEvent", "redoDispatcher"),
		metricRedoDispatcherReceivedResolvedTsEventCount: dispatcherReceivedEventCount.WithLabelValues("ResolvedTs", "redoDispatcher"),

		metricDSEventChanSize:     dynstream.DynamicStreamEventChanSize.WithLabelValues("event-collector"),
		metricDSPendingQueue:      dynstream.DynamicStreamPendingQueueLen.WithLabelValues("event-collector"),
		metricDSEventChanSizeRedo: dynstream.DynamicStreamEventChanSize.WithLabelValues("event-collector-redo"),
		metricDSPendingQueueRedo:  dynstream.DynamicStreamPendingQueueLen.WithLabelValues("event-collector-redo"),
	}

	eventCollector.logCoordinatorClient = newLogCoordinatorClient(eventCollector)
	eventCollector.ds = NewEventDynamicStream(false)
	eventCollector.redoDs = NewEventDynamicStream(true)
	eventCollector.mc.RegisterHandler(messaging.EventCollectorTopic, eventCollector.MessageCenterHandler)
	eventCollector.mc.RegisterHandler(messaging.RedoEventCollectorTopic, eventCollector.RedoMessageCenterHandler)

	return eventCollector
}

func (c *EventCollector) Run(ctx context.Context) {
	g, ctx := errgroup.WithContext(ctx)
	ctx, cancel := context.WithCancel(ctx)
	c.g = g
	c.cancel = cancel

	for _, ch := range c.receiveChannels {
		g.Go(func() error {
			return c.runDispatchMessage(ctx, ch, common.DefaultMode)
		})
	}

	for _, ch := range c.redoReceiveChannels {
		g.Go(func() error {
			return c.runDispatchMessage(ctx, ch, common.RedoMode)
		})
	}

	g.Go(func() error {
		return c.logCoordinatorClient.run(ctx)
	})

	g.Go(func() error {
		return c.processDSFeedback(ctx)
	})

	g.Go(func() error {
		return c.controlCongestion(ctx)
	})

	g.Go(func() error {
		return c.sendDispatcherRequests(ctx)
	})

	g.Go(func() error {
		return c.sendEventServiceHeartbeats(ctx)
	})

	g.Go(func() error {
		return c.updateMetrics(ctx)
	})

	log.Info("event collector is running")
}

func (c *EventCollector) Close() {
	log.Info("event collector is closing")
	c.cancel()
	_ = c.g.Wait()
	c.redoDs.Close()
	c.ds.Close()
	log.Info("event collector is closed")
}

func (c *EventCollector) AddDispatcher(target dispatcher.DispatcherService, memoryQuota uint64) {
	c.PrepareAddDispatcher(target, memoryQuota, nil)
	c.logCoordinatorClient.requestReusableEventService(target)
}

func (c *EventCollector) HasDispatcher(dispatcherID common.DispatcherID) bool {
	_, ok := c.dispatcherMap.Load(dispatcherID)
	return ok
}

// PrepareAddDispatcher is used to prepare the dispatcher to be added to the event collector.
// It will send a register request to local event service and call `readyCallback` when local event service is ready.
func (c *EventCollector) PrepareAddDispatcher(
	target dispatcher.DispatcherService,
	memoryQuota uint64,
	readyCallback func(),
) {
	changefeedID := target.GetChangefeedID()
	log.Info("add dispatcher", zap.Stringer("changefeedID", changefeedID), zap.Stringer("dispatcherID", target.GetId()))
	defer func() {
		log.Info("add dispatcher done",
			zap.Stringer("changefeedID", changefeedID),
			zap.Stringer("dispatcherID", target.GetId()), zap.Int64("tableID", target.GetTableSpan().GetTableID()),
			zap.Uint64("startTs", target.GetStartTs()), zap.Int64("mode", target.GetMode()))
	}()
	eventCollectorRegisteredDispatcherCount.Inc()

	stat := newDispatcherStat(target, c, readyCallback)
	c.dispatcherMap.Store(target.GetId(), stat)

	v, _ := c.changefeedMap.LoadOrStore(changefeedID.ID(), newChangefeedStat(changefeedID))
	cfStat := v.(*changefeedStat)
	cfStat.dispatcherCount.Add(1)

	ds := c.getDynamicStream(target.GetMode())
	batchCount, batchBytes := target.GetEventCollectorBatchConfig()
	areaSetting := dynstream.NewAreaSettingsWithMaxPendingSizeAndBatchConfig(
		memoryQuota,
		dynstream.MemoryControlForEventCollector,
		"eventCollector",
		batchCount,
		batchBytes,
	)
	err := ds.AddPath(target.GetId(), stat, areaSetting)
	if err != nil {
		log.Warn("add dispatcher to dynamic stream failed", zap.Error(err))
	}
	stat.run()
}

// CommitAddDispatcher notify local event service that the dispatcher is ready to receive events.
func (c *EventCollector) CommitAddDispatcher(target dispatcher.DispatcherService, startTs uint64) {
	changefeedID := target.GetChangefeedID()
	log.Info("commit add dispatcher", zap.Stringer("changefeedID", changefeedID), zap.Stringer("dispatcherID", target.GetId()),
		zap.Int64("tableID", target.GetTableSpan().GetTableID()), zap.Uint64("startTs", startTs))
	value, ok := c.dispatcherMap.Load(target.GetId())
	if !ok {
		log.Warn("dispatcher not found when commit add dispatcher",
			zap.Stringer("changefeedID", changefeedID), zap.Stringer("dispatcherID", target.GetId()),
			zap.Int64("tableID", target.GetTableSpan().GetTableID()), zap.Uint64("startTs", startTs))
		return
	}
	stat := value.(*dispatcherStat)
	stat.session.commitLocalRegistration()
}

func (c *EventCollector) RemoveDispatcher(target dispatcher.DispatcherService) {
	changefeedID := target.GetChangefeedID()
	log.Info("remove dispatcher", zap.Stringer("changefeedID", changefeedID), zap.Stringer("dispatcherID", target.GetId()))
	defer func() {
		log.Info("remove dispatcher done",
			zap.Stringer("changefeedID", changefeedID), zap.Stringer("dispatcherID", target.GetId()),
			zap.Int64("tableID", target.GetTableSpan().GetTableID()))
	}()
	value, ok := c.dispatcherMap.Load(target.GetId())
	if !ok {
		return
	}
	stat := value.(*dispatcherStat)
	if stat.target != target {
		return
	}
	failpoint.Inject("afterLoadDispatcherForRemoval", func() {
		failpoint.Call("github.com/pingcap/ticdc/downstreamadapter/eventcollector/afterLoadDispatcherForRemoval", target)
	})
	stat.removeOnce.Do(func() { c.removeDispatcher(stat) })
}

func (c *EventCollector) removeDispatcher(stat *dispatcherStat) {
	target := stat.target
	changefeedID := target.GetChangefeedID()
	// Keep the entry visible until all cleanup finishes, including accounting.
	defer c.dispatcherMap.CompareAndDelete(target.GetId(), stat)
	stat.remove()

	ds := c.getDynamicStream(target.GetMode())
	err := ds.RemovePath(target.GetId())
	if err != nil {
		log.Error("remove dispatcher from dynamic stream failed", zap.Error(err))
	}
	v, ok := c.changefeedMap.Load(changefeedID.ID())
	if !ok {
		log.Warn("changefeed stat not found when removing dispatcher", zap.Stringer("changefeedID", changefeedID))
		return
	}
	cfStat := v.(*changefeedStat)
	remaining := cfStat.dispatcherCount.Add(-1)
	log.Info("remove dispatcher from changefeed stat",
		zap.Stringer("changefeedID", changefeedID),
		zap.Int32("remaining", remaining))
	if remaining == 0 {
		if _, ok := c.changefeedMap.LoadAndDelete(changefeedID.ID()); ok {
			stat := v.(*changefeedStat)
			stat.removeMetrics()
			log.Info("last dispatcher removed, clean up changefeed stat", zap.Stringer("changefeedID", target.GetChangefeedID()))
		}
	}
}

// isRepeatedMsgType returns true when the message is heartbeat like message.
// this kind of message can be dropped quickly when send failure.
func isRepeatedMsgType(msg *messaging.TargetMessage) bool {
	// only handle len(msg.Message) == 1 for simplicity
	if len(msg.Message) != 1 {
		return false
	}
	switch msg.Message[0].(type) {
	case *event.DispatcherHeartbeat:
		return true
	default:
		return false
	}
}

// Queues a message for sending (best-effort, no delivery guarantee)
// Messages may be dropped if errors occur. For reliable delivery, implement retry/ack logic at caller side
func (c *EventCollector) enqueueMessageForSend(msg *messaging.TargetMessage) {
	if msg != nil {
		if isRepeatedMsgType(msg) {
			c.dispatcherMessageChan.In() <- newDispatcherMessage(msg, true, 1)
		} else {
			if msg.To == c.serverId {
				c.dispatcherMessageChan.In() <- newDispatcherMessage(msg, false, 0)
			} else {
				c.dispatcherMessageChan.In() <- newDispatcherMessage(msg, true, commonMsgRetryQuota)
			}
		}
	}
}

func (c *EventCollector) getLocalServerID() node.ID {
	return c.serverId
}

func (c *EventCollector) getDispatcherStatByID(dispatcherID common.DispatcherID) *dispatcherStat {
	value, ok := c.dispatcherMap.Load(dispatcherID)
	if !ok {
		return nil
	}
	return value.(*dispatcherStat)
}

func (c *EventCollector) sendEventServiceHeartbeats(ctx context.Context) error {
	ticker := time.NewTicker(eventServiceHeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ticker.C:
			c.sendDispatcherHeartbeat()
		}
	}
}

func (c *EventCollector) sendDispatcherHeartbeat() {
	groupedHeartbeats := c.groupHeartbeat()
	for serverID, heartbeat := range groupedHeartbeats {
		msg := messaging.NewSingleTargetMessage(serverID, messaging.EventServiceTopic, heartbeat)
		c.enqueueMessageForSend(msg)
	}
}

// groupHeartbeat groups the heartbeat by the dispatcherStat's serverID.
func (c *EventCollector) groupHeartbeat() map[node.ID]*event.DispatcherHeartbeat {
	groupedHeartbeats := make(map[node.ID]*event.DispatcherHeartbeat)
	group := func(target node.ID, dispatcherID common.DispatcherID, checkpointTs uint64, epoch uint64) {
		heartbeat, ok := groupedHeartbeats[target]
		if !ok {
			heartbeat = event.NewDispatcherHeartbeat()
			groupedHeartbeats[target] = heartbeat
		}
		heartbeat.AddDispatcherProgress(dispatcherID, checkpointTs, epoch)
	}

	c.dispatcherMap.Range(func(_, value interface{}) bool {
		stat := value.(*dispatcherStat)
		eventServiceID, checkpointTs, epoch, ok := stat.getHeartbeatReport()
		if ok {
			group(eventServiceID, stat.getDispatcherID(), checkpointTs, epoch)
		}
		// Keep registrations alive while waiting for ready. Epoch zero renews
		// the registration without reporting progress from another stream.
		for _, target := range stat.session.connState.pendingRegistrations(c.serverId) {
			group(target, stat.getDispatcherID(), 0, 0)
		}
		return true
	})

	return groupedHeartbeats
}

func (c *EventCollector) processDSFeedback(ctx context.Context) error {
	log.Info("Start process feedback from dynamic stream")
	defer log.Info("Stop process feedback from dynamic stream")
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case feedback := <-c.ds.Feedback():
			if feedback.FeedbackType == dynstream.ReleasePath && feedback.Release != nil &&
				c.getDispatcherStatByID(feedback.Path) == feedback.Dest && feedback.Release() {
				if v, ok := c.changefeedMap.Load(feedback.Area); ok {
					v.(*changefeedStat).memoryReleaseCount.Add(1)
				}
				log.Info("release dispatcher memory in DS", zap.Any("dispatcherID", feedback.Path))
			}
		case feedback := <-c.redoDs.Feedback():
			if feedback.FeedbackType == dynstream.ReleasePath && feedback.Release != nil &&
				c.getDispatcherStatByID(feedback.Path) == feedback.Dest && feedback.Release() {
				if v, ok := c.changefeedMap.Load(feedback.Area); ok {
					v.(*changefeedStat).memoryReleaseCount.Add(1)
				}
				log.Info("release dispatcher memory in redo DS", zap.Any("dispatcherID", feedback.Path))
			}
		}
	}
}

func (c *EventCollector) sendDispatcherRequests(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case req := <-c.dispatcherMessageChan.Out():
			if req.Message.Type == messaging.TypeDispatcherRequest {
				// Failed sends go back to the queue tail, so a REGISTER retry can
				// arrive after REMOVE and recreate an abandoned broker registration.
				// Recheck the session before every send: the dispatcher may have been
				// removed or stopped using this broker while the request was queued.
				// Keep REMOVE requests even after local state disappears so remote
				// cleanup can finish. Compact the batch in place, filtering only REGISTER.
				requests := req.Message.Message[:0]
				for _, payload := range req.Message.Message {
					request := payload.(*messaging.DispatcherRequest)
					if request.GetActionType() == eventpb.ActionType_ACTION_TYPE_REGISTER {
						stat := c.getDispatcherStatByID(request.GetID())
						if stat == nil || !stat.session.connState.hasRegistration(req.Message.To, c.serverId) {
							continue
						}
					}
					requests = append(requests, payload)
				}
				req.Message.Message = requests
				if len(requests) == 0 {
					continue
				}
			}
			err := c.mc.SendCommand(req.Message)
			if err != nil {
				sleepInterval := 10 * time.Millisecond
				// if the error is Congested, sleep a larger interval
				if appErr, ok := err.(errors.AppError); ok && appErr.Type == errors.ErrorTypeMessageCongested {
					sleepInterval = 1 * time.Second
				}
				log.Info("failed to send dispatcher request message, try again later",
					zap.String("message", req.Message.String()),
					zap.Duration("sleepInterval", sleepInterval),
					zap.Error(err))
				if !req.decrAndCheckRetry() {
					log.Warn("dispatcher request retry limit exceeded, dropping request",
						zap.String("message", req.Message.String()))
					continue
				}
				// Put the request back to the channel for later retry.
				c.dispatcherMessageChan.In() <- req
				// Sleep a short time to avoid too many requests in a short time.
				// TODO: requests can to different EventService, so we should improve the logic here.
				time.Sleep(sleepInterval)
			}
		}
	}
}

func (c *EventCollector) handleDispatcherHeartbeatResponse(
	from node.ID,
	response *event.DispatcherHeartbeatResponse,
) {
	for _, ds := range response.DispatcherStates {
		// This means that the dispatcher is removed in the event service we have to reset it.
		if ds.State == event.DSStateRemoved {
			v, ok := c.dispatcherMap.Load(ds.DispatcherID)
			if !ok {
				continue
			}
			stat := v.(*dispatcherStat)
			stat.session.retryCurrentRegistrationIfRemovedFrom(from)
		}
	}
}

// MessageCenterHandler is the handler for the events message from EventService.
func (c *EventCollector) MessageCenterHandler(ctx context.Context, targetMessage *messaging.TargetMessage) error {
	if targetMessage == nil {
		log.Warn("ignore nil event collector message")
		return nil
	}
	inflightDuration := time.Since(time.UnixMilli(targetMessage.CreateAt)).Seconds()
	c.metricReceiveEventLagDuration.Observe(inflightDuration)

	start := time.Now()
	defer func() {
		eventCollectorHandleEventDuration.Observe(time.Since(start).Seconds())
	}()

	// If the message is a log service event, we need to forward it to the
	// corresponding channel to handle it in multi-thread.
	if targetMessage.Type.IsLogServiceEvent() {
		select {
		case <-ctx.Done():
			return errors.Trace(ctx.Err())
		case c.receiveChannels[targetMessage.GetGroup()%uint64(len(c.receiveChannels))] <- targetMessage:
		}
		return nil
	}
	if targetMessage.Type == messaging.TypeDispatcherHeartbeatResponse {
		payloadCount := len(targetMessage.Message)
		if payloadCount != 1 {
			log.Warn("ignore dispatcher heartbeat response with invalid payload count",
				zap.Stringer("from", targetMessage.From),
				zap.String("type", targetMessage.Type.String()),
				zap.Int("payloadCount", payloadCount))
			return nil
		}
		response, ok := targetMessage.Message[0].(*event.DispatcherHeartbeatResponse)
		if !ok || response == nil {
			log.Warn("ignore invalid dispatcher heartbeat response payload",
				zap.Stringer("from", targetMessage.From),
				zap.String("type", targetMessage.Type.String()))
			return nil
		}
		c.handleDispatcherHeartbeatResponse(targetMessage.From, response)
		return nil
	}

	if len(targetMessage.Message) > 0 {
		log.Warn("unknown message type, ignore it",
			zap.String("type", targetMessage.Type.String()),
			zap.Int("payloadCount", len(targetMessage.Message)))
	}
	return nil
}

// RedoMessageCenterHandler is the handler for the redo events message from EventService.
func (c *EventCollector) RedoMessageCenterHandler(ctx context.Context, targetMessage *messaging.TargetMessage) error {
	// If the message is a log service event, we need to forward it to the
	// corresponding channel to handle it in multi-thread.
	if targetMessage.Type.IsLogServiceEvent() {
		select {
		case <-ctx.Done():
			return errors.Trace(ctx.Err())
		case c.redoReceiveChannels[targetMessage.GetGroup()%uint64(len(c.redoReceiveChannels))] <- targetMessage:
		}
		return nil
	}
	log.Warn("unknown message type, ignore it",
		zap.String("type", targetMessage.Type.String()))
	return nil
}

// runDispatchMessage dispatches messages from the input channel to the dynamic stream.
// Note: Avoid implementing any message handling logic within this function
// as messages may be stale and need be verified before process.
func (c *EventCollector) runDispatchMessage(ctx context.Context, inCh <-chan *messaging.TargetMessage, mode int64) error {
	ds := c.getDynamicStream(mode)
	metricDispatcherReceivedKVEventCount, metricDispatcherReceivedResolvedTsEventCount := c.getMetric(mode)
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case targetMessage := <-inCh:
			// Queued events must not keep the message and its payload alive via From.
			from := targetMessage.From
			for _, msg := range targetMessage.Message {
				switch e := msg.(type) {
				case event.Event:
					switch e.GetType() {
					case event.TypeBatchResolvedEvent:
						events := e.(*event.BatchResolvedEvent).Events
						resolvedTsCount := int32(0)
						for _, resolvedEvent := range events {
							ds.Push(resolvedEvent.DispatcherID, dispatcher.NewDispatcherEvent(&from, resolvedEvent))
							resolvedTsCount += resolvedEvent.Len()
						}
						metricDispatcherReceivedResolvedTsEventCount.Add(float64(resolvedTsCount))
					default:
						metricDispatcherReceivedKVEventCount.Add(float64(e.Len()))
						dispatcherEvent := dispatcher.NewDispatcherEvent(&from, e)
						ds.Push(e.GetDispatcherID(), dispatcherEvent)
					}
				default:
					log.Warn("unknown message type, ignore it",
						zap.String("type", targetMessage.Type.String()))
				}
			}
		}
	}
}

func (c *EventCollector) controlCongestion(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ticker.C:
			c.ds.CheckMemoryPressure()
			c.redoDs.CheckMemoryPressure()
			messages := c.newCongestionControlMessages()
			for serverID, m := range messages {
				if len(m.GetAvailables()) != 0 {
					msg := messaging.NewSingleTargetMessage(serverID, messaging.EventServiceTopic, m)
					if err := c.mc.SendCommand(msg); err != nil {
						log.Warn("send congestion control message failed", zap.Error(err))
					}
				}
			}
		}
	}
}

func (c *EventCollector) newCongestionControlMessages() map[node.ID]*event.CongestionControl {
	changefeedMemoryReleaseCount := make(map[common.ChangeFeedID]uint32)
	getAndResetMemoryReleaseCount := func(changefeedID common.ChangeFeedID) uint32 {
		if count, ok := changefeedMemoryReleaseCount[changefeedID]; ok {
			return count
		}
		v, ok := c.changefeedMap.Load(changefeedID.ID())
		if !ok {
			return 0
		}
		count := v.(*changefeedStat).memoryReleaseCount.Swap(0)
		changefeedMemoryReleaseCount[changefeedID] = count
		return count
	}

	// collect path-level available memory and total available memory for each changefeed
	changefeedPathMemory := make(map[common.ChangeFeedID]map[common.DispatcherID]uint64)
	changefeedTotalMemory := make(map[common.ChangeFeedID]uint64)
	changefeedUsageRatio := make(map[common.ChangeFeedID]float64)

	// collect from main dynamic stream
	for _, quota := range c.ds.GetMetrics().MemoryControl.AreaMemoryMetrics {
		statValue, ok := c.changefeedMap.Load(quota.Area())
		if !ok {
			continue
		}
		cfID := statValue.(*changefeedStat).changefeedID
		if changefeedPathMemory[cfID] == nil {
			changefeedPathMemory[cfID] = make(map[common.DispatcherID]uint64)
		}
		// merge path-level available memory
		for dispatcherID, available := range quota.PathMetrics() {
			changefeedPathMemory[cfID][dispatcherID] = uint64(available)
		}
		// store total available memory from AreaMemoryMetric
		changefeedTotalMemory[cfID] = uint64(quota.AvailableMemory())
		changefeedUsageRatio[cfID] = calcUsageRatio(quota.MemoryUsage(), quota.MaxMemory())
	}

	// collect from redo dynamic stream and take minimum
	for _, quota := range c.redoDs.GetMetrics().MemoryControl.AreaMemoryMetrics {
		statValue, ok := c.changefeedMap.Load(quota.Area())
		if !ok {
			continue
		}
		cfID := statValue.(*changefeedStat).changefeedID
		if changefeedPathMemory[cfID] == nil {
			changefeedPathMemory[cfID] = make(map[common.DispatcherID]uint64)
		}
		// take minimum between main and redo streams
		for dispatcherID, available := range quota.PathMetrics() {
			if existing, exists := changefeedPathMemory[cfID][dispatcherID]; exists {
				changefeedPathMemory[cfID][dispatcherID] = min(existing, uint64(available))
			} else {
				changefeedPathMemory[cfID][dispatcherID] = uint64(available)
			}
		}
		// take minimum total available memory between main and redo streams
		updateMinUint64MapValue(changefeedTotalMemory, cfID, uint64(quota.AvailableMemory()))
		// take maximum usage ratio between main and redo streams
		changefeedUsageRatio[cfID] = max(changefeedUsageRatio[cfID], calcUsageRatio(quota.MemoryUsage(), quota.MaxMemory()))
	}

	if len(changefeedPathMemory) == 0 {
		return nil
	}

	// group dispatchers by node and calculate node-level available memory
	nodeDispatcherMemory := make(map[node.ID]map[common.ChangeFeedID]map[common.DispatcherID]uint64)

	c.dispatcherMap.Range(func(k, v interface{}) bool {
		stat := v.(*dispatcherStat)
		eventServiceID := stat.session.getEventServiceID()
		if eventServiceID.IsEmpty() {
			return true
		}

		dispatcherID := stat.target.GetId()
		changefeedID := stat.target.GetChangefeedID()

		if nodeDispatcherMemory[eventServiceID] == nil {
			nodeDispatcherMemory[eventServiceID] = make(map[common.ChangeFeedID]map[common.DispatcherID]uint64)
		}
		if nodeDispatcherMemory[eventServiceID][changefeedID] == nil {
			nodeDispatcherMemory[eventServiceID][changefeedID] = make(map[common.DispatcherID]uint64)
		}

		// get available memory for this dispatcher
		if pathMemory, exists := changefeedPathMemory[changefeedID][dispatcherID]; exists {
			if !common.IsRedoMode(stat.target.GetMode()) && stat.target.ShouldPauseScan() {
				pathMemory = 0
			}
			nodeDispatcherMemory[eventServiceID][changefeedID][dispatcherID] = pathMemory
		}
		return true
	})

	// build congestion control messages for each node
	result := make(map[node.ID]*event.CongestionControl)
	for nodeID, changefeedDispatchers := range nodeDispatcherMemory {
		congestionControl := event.NewCongestionControlWithVersion(event.CongestionControlVersion2)

		for changefeedID, dispatcherMemory := range changefeedDispatchers {
			if len(dispatcherMemory) == 0 {
				continue
			}

			// get total available memory directly from AreaMemoryMetric
			totalAvailable, ok := changefeedTotalMemory[changefeedID]
			if !ok {
				continue
			}
			congestionControl.AddAvailableMemoryWithDispatchersAndUsageAndReleaseCount(
				changefeedID.ID(),
				totalAvailable,
				changefeedUsageRatio[changefeedID],
				dispatcherMemory,
				getAndResetMemoryReleaseCount(changefeedID),
			)
		}

		if len(congestionControl.GetAvailables()) > 0 {
			result[nodeID] = congestionControl
		}
	}
	return result
}

func updateMinUint64MapValue(m map[common.ChangeFeedID]uint64, key common.ChangeFeedID, value uint64) {
	if existing, exists := m[key]; exists {
		m[key] = min(existing, value)
	} else {
		m[key] = value
	}
}

func calcUsageRatio(usedMemory int64, maxMemory int64) float64 {
	if maxMemory <= 0 {
		return 0
	}
	ratio := float64(usedMemory) / float64(maxMemory)
	if ratio < 0 {
		return 0
	}
	if ratio > 1 {
		return 1
	}
	return ratio
}

func (c *EventCollector) updateMetrics(ctx context.Context) error {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	updateMetric := func(mode int64) {
		ds := c.getDynamicStream(mode)
		dsMetrics := ds.GetMetrics()
		if common.IsRedoMode(mode) {
			c.metricDSEventChanSizeRedo.Set(float64(dsMetrics.EventChanSize))
			c.metricDSPendingQueueRedo.Set(float64(dsMetrics.PendingQueueLen))
		} else {
			c.metricDSEventChanSize.Set(float64(dsMetrics.EventChanSize))
			c.metricDSPendingQueue.Set(float64(dsMetrics.PendingQueueLen))
		}
		for _, areaMetric := range dsMetrics.MemoryControl.AreaMemoryMetrics {
			statValue, ok := c.changefeedMap.Load(areaMetric.Area())
			if !ok {
				continue
			}
			stat := statValue.(*changefeedStat)
			if common.IsRedoMode(mode) {
				stat.metricMemoryUsageMaxRedo.Set(float64(areaMetric.MaxMemory()))
				stat.metricMemoryUsageUsedRedo.Set(float64(areaMetric.MemoryUsage()))
			} else {
				stat.metricMemoryUsageMax.Set(float64(areaMetric.MaxMemory()))
				stat.metricMemoryUsageUsed.Set(float64(areaMetric.MemoryUsage()))
			}
		}
	}
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ticker.C:
			updateMetric(common.DefaultMode)
			updateMetric(common.RedoMode)
		}
	}
}

func (c *EventCollector) getDynamicStream(mode int64) dynstream.DynamicStream[common.GID, common.DispatcherID, dispatcher.DispatcherEvent, *dispatcherStat, *EventsHandler] {
	if common.IsRedoMode(mode) {
		return c.redoDs
	}
	return c.ds
}

func (c *EventCollector) getMetric(mode int64) (prometheus.Counter, prometheus.Counter) {
	if common.IsRedoMode(mode) {
		return c.metricRedoDispatcherReceivedKVEventCount, c.metricRedoDispatcherReceivedResolvedTsEventCount
	}
	return c.metricDispatcherReceivedKVEventCount, c.metricDispatcherReceivedResolvedTsEventCount
}
