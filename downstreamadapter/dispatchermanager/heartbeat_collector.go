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

package dispatchermanager

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/pingcap/errors"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/dispatcher"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/utils/dynstream"
	"go.uber.org/zap"
)

/*
HeartBeatCollector is responsible for sending and receiving messages to maintainer by messageCenter
Sending messages include:
 1. HeartBeatRequest: the watermark and table status
 2. BlockStatusRequest: the info about block events

Receiving messages include:
 1. HeartBeatResponse: the ack and actions for block events(Need a better name)
 2. SchedulerDispatcherRequest: ask for create or remove a dispatcher
 3. CheckpointTsMessage: the latest checkpoint ts of the changefeed, it only for the MQ-class Sink
 4. MergeDispatcherRequest: ask for merge dispatchers

HeartBeatCollector is an server level component.
*/
type HeartBeatCollector struct {
	from node.ID

	heartBeatReqQueue   *HeartbeatRequestQueue
	blockStatusReqQueue *BlockStatusRequestQueue

	dispatcherStatusDynamicStream             dynstream.DynamicStream[common.GID, common.DispatcherID, dispatcher.DispatcherStatusWithID, dispatcher.Dispatcher, *dispatcher.DispatcherStatusHandler]
	heartBeatResponseDynamicStream            dynstream.DynamicStream[int, common.GID, HeartBeatResponse, *DispatcherManager, *HeartBeatResponseHandler]
	schedulerDispatcherRequestDynamicStream   dynstream.DynamicStream[int, common.GID, SchedulerDispatcherRequest, *DispatcherManager, *SchedulerDispatcherRequestHandler]
	checkpointTsMessageDynamicStream          dynstream.DynamicStream[int, common.GID, CheckpointTsMessage, *DispatcherManager, *CheckpointTsMessageHandler]
	redoResolvedTsForwardMessageDynamicStream dynstream.DynamicStream[int, common.GID, RedoResolvedTsForwardMessage, *DispatcherManager, *RedoResolvedTsForwardMessageHandler]
	redoMetaMessageDynamicStream              dynstream.DynamicStream[int, common.GID, RedoMetaMessage, *DispatcherManager, *RedoMetaMessageHandler]
	mergeDispatcherRequestDynamicStream       dynstream.DynamicStream[int, common.GID, MergeDispatcherRequest, *DispatcherManager, *MergeDispatcherRequestHandler]
	mc                                        messaging.MessageCenter

	wg       sync.WaitGroup
	cancel   context.CancelFunc
	isClosed atomic.Bool
}

func NewHeartBeatCollector(serverId node.ID) *HeartBeatCollector {
	dStatusDS := dispatcher.GetDispatcherStatusDynamicStream()
	heartBeatCollector := HeartBeatCollector{
		from:                                      serverId,
		heartBeatReqQueue:                         NewHeartbeatRequestQueue(),
		blockStatusReqQueue:                       NewBlockStatusRequestQueue(),
		dispatcherStatusDynamicStream:             dStatusDS,
		heartBeatResponseDynamicStream:            newHeartBeatResponseDynamicStream(dStatusDS),
		schedulerDispatcherRequestDynamicStream:   newSchedulerDispatcherRequestDynamicStream(),
		checkpointTsMessageDynamicStream:          newCheckpointTsMessageDynamicStream(),
		redoResolvedTsForwardMessageDynamicStream: newRedoResolvedTsForwardMessageDynamicStream(),
		redoMetaMessageDynamicStream:              newRedoMetaMessageDynamicStream(),
		mergeDispatcherRequestDynamicStream:       newMergeDispatcherRequestDynamicStream(),
		mc:                                        appcontext.GetService[messaging.MessageCenter](appcontext.MessageCenter),
	}
	heartBeatCollector.mc.RegisterHandler(messaging.HeartbeatCollectorTopic, heartBeatCollector.RecvMessages)

	return &heartBeatCollector
}

func (c *HeartBeatCollector) Run(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	c.cancel = cancel

	log.Info("heartbeat collector is running")

	c.wg.Add(2)
	go func() {
		defer c.wg.Done()
		err := c.sendHeartBeatMessages(ctx)
		if err != nil {
			log.Error("failed to send heartbeat messages", zap.Error(err))
		}
	}()

	go func() {
		defer c.wg.Done()
		err := c.sendBlockStatusMessages(ctx)
		if err != nil {
			log.Error("failed to send block status messages", zap.Error(err))
		}
	}()
}

func (c *HeartBeatCollector) RegisterDispatcherManager(m *DispatcherManager) error {
	if c.isClosed.Load() {
		return nil
	}

	m.SetHeartbeatRequestQueue(c.heartBeatReqQueue)
	m.SetBlockStatusRequestQueue(c.blockStatusReqQueue)
	err := c.heartBeatResponseDynamicStream.AddPath(m.changefeedID.Id, m)
	if err != nil {
		return errors.Trace(err)
	}
	err = c.schedulerDispatcherRequestDynamicStream.AddPath(m.changefeedID.Id, m)
	if err != nil {
		return errors.Trace(err)
	}
	err = c.mergeDispatcherRequestDynamicStream.AddPath(m.changefeedID.Id, m)
	if err != nil {
		return errors.Trace(err)
	}
	return nil
}

func (c *HeartBeatCollector) RegisterCheckpointTsMessageDs(m *DispatcherManager) error {
	if c.isClosed.Load() {
		return nil
	}

	err := c.checkpointTsMessageDynamicStream.AddPath(m.changefeedID.Id, m)
	return errors.Trace(err)
}

func (c *HeartBeatCollector) RegisterRedoMessageDs(m *DispatcherManager) error {
	if c.isClosed.Load() {
		return nil
	}

	err := c.redoResolvedTsForwardMessageDynamicStream.AddPath(m.changefeedID.Id, m)
	if err != nil {
		return errors.Trace(err)
	}
	err = c.redoMetaMessageDynamicStream.AddPath(m.changefeedID.Id, m)
	return errors.Trace(err)
}

func (c *HeartBeatCollector) RemoveDispatcherManager(id common.ChangeFeedID) error {
	if c.isClosed.Load() {
		return nil
	}

	err := c.heartBeatResponseDynamicStream.RemovePath(id.Id)
	if err != nil {
		return errors.Trace(err)
	}
	err = c.schedulerDispatcherRequestDynamicStream.RemovePath(id.Id)
	if err != nil {
		return errors.Trace(err)
	}
	err = c.mergeDispatcherRequestDynamicStream.RemovePath(id.Id)
	if err != nil {
		return errors.Trace(err)
	}
	return nil
}

func (c *HeartBeatCollector) RemoveCheckpointTsMessage(changefeedID common.ChangeFeedID) error {
	if c.isClosed.Load() {
		return nil
	}

	if c.checkpointTsMessageDynamicStream == nil {
		return nil
	}
	err := c.checkpointTsMessageDynamicStream.RemovePath(changefeedID.Id)
	return errors.Trace(err)
}

func (c *HeartBeatCollector) RemoveRedoMessage(changefeedID common.ChangeFeedID) error {
	if c.isClosed.Load() {
		return nil
	}

	if c.redoResolvedTsForwardMessageDynamicStream == nil {
		return nil
	}
	err := c.redoResolvedTsForwardMessageDynamicStream.RemovePath(changefeedID.Id)
	if err != nil {
		return errors.Trace(err)
	}
	if c.redoMetaMessageDynamicStream == nil {
		return nil
	}
	err = c.redoMetaMessageDynamicStream.RemovePath(changefeedID.Id)
	if err != nil {
		return errors.Trace(err)
	}
	return nil
}

func (c *HeartBeatCollector) sendHeartBeatMessages(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			heartBeatRequestWithTargetID := c.heartBeatReqQueue.Dequeue(ctx)
			if heartBeatRequestWithTargetID == nil {
				continue
			}
			err := c.mc.SendCommand(
				messaging.NewSingleTargetMessage(
					heartBeatRequestWithTargetID.TargetID,
					messaging.MaintainerManagerTopic,
					heartBeatRequestWithTargetID.Request,
				))
			if err != nil {
				log.Error("failed to send heartbeat request message", zap.Error(err))
			}
		}
	}
}

func (c *HeartBeatCollector) sendBlockStatusMessages(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			blockStatusRequestWithTargetID := c.blockStatusReqQueue.Dequeue(ctx)
			if blockStatusRequestWithTargetID == nil {
				continue
			}
			err := c.mc.SendCommand(
				messaging.NewSingleTargetMessage(
					blockStatusRequestWithTargetID.TargetID,
					messaging.MaintainerManagerTopic,
					blockStatusRequestWithTargetID.Request,
				))
			c.blockStatusReqQueue.OnSendComplete(blockStatusRequestWithTargetID)
			if err != nil {
				log.Error("failed to send block status request message", zap.Error(err))
			}
		}
	}
}

func (c *HeartBeatCollector) RecvMessages(_ context.Context, msg *messaging.TargetMessage) error {
	switch msg.Type {
	case messaging.TypeHeartBeatResponse:
		// TODO: Change a more appropriate name for HeartBeatResponse. It should be BlockStatusResponse or something else.
		heartbeatResponse := msg.Message[0].(*heartbeatpb.HeartBeatResponse)
		if heartbeatResponse.ChangefeedID == nil {
			log.Warn("ignore heartbeat response without changefeed ID", zap.Stringer("from", msg.From))
			return nil
		}
		c.heartBeatResponseDynamicStream.Push(
			common.NewChangefeedGIDFromPB(heartbeatResponse.ChangefeedID),
			NewHeartBeatResponse(msg.From, heartbeatResponse))
	case messaging.TypeScheduleDispatcherRequest:
		schedulerDispatcherRequest := msg.Message[0].(*heartbeatpb.ScheduleDispatcherRequest)
		if schedulerDispatcherRequest.ChangefeedID == nil {
			log.Warn("ignore schedule dispatcher request without changefeed ID", zap.Stringer("from", msg.From))
			return nil
		}
		if !isValidScheduleAction(schedulerDispatcherRequest.ScheduleAction) {
			log.Warn("ignore schedule dispatcher request with unknown action",
				zap.Stringer("from", msg.From),
				zap.Int32("action", int32(schedulerDispatcherRequest.ScheduleAction)))
			return nil
		}
		c.schedulerDispatcherRequestDynamicStream.Push(
			common.NewChangefeedGIDFromPB(schedulerDispatcherRequest.ChangefeedID),
			NewSchedulerDispatcherRequest(msg.From, schedulerDispatcherRequest))
		// TODO: check metrics
		handleDispatcherRequsetCounter.WithLabelValues("default", schedulerDispatcherRequest.ChangefeedID.Name, "receive").Inc()
	case messaging.TypeCheckpointTsMessage:
		checkpointTsMessage := msg.Message[0].(*heartbeatpb.CheckpointTsMessage)
		if checkpointTsMessage.ChangefeedID == nil {
			log.Warn("ignore checkpoint ts message without changefeed ID", zap.Stringer("from", msg.From))
			return nil
		}
		c.checkpointTsMessageDynamicStream.Push(
			common.NewChangefeedGIDFromPB(checkpointTsMessage.ChangefeedID),
			NewCheckpointTsMessage(msg.From, checkpointTsMessage))
	case messaging.TypeRedoResolvedTsForwardMessage:
		redoMessage := msg.Message[0].(*heartbeatpb.RedoResolvedTsForwardMessage)
		if redoMessage.ChangefeedID == nil {
			log.Warn("ignore redo resolved ts forward message without changefeed ID", zap.Stringer("from", msg.From))
			return nil
		}
		c.redoResolvedTsForwardMessageDynamicStream.Push(
			common.NewChangefeedGIDFromPB(redoMessage.ChangefeedID),
			NewRedoResolvedTsForwardMessage(msg.From, redoMessage))
	case messaging.TypeRedoMetaMessage:
		redoMessage := msg.Message[0].(*heartbeatpb.RedoMetaMessage)
		if redoMessage.ChangefeedID == nil {
			log.Warn("ignore redo meta message without changefeed ID", zap.Stringer("from", msg.From))
			return nil
		}
		c.redoMetaMessageDynamicStream.Push(
			common.NewChangefeedGIDFromPB(redoMessage.ChangefeedID),
			NewRedoMetaMessage(msg.From, redoMessage))
	case messaging.TypeMergeDispatcherRequest:
		mergeDispatcherRequest := msg.Message[0].(*heartbeatpb.MergeDispatcherRequest)
		if mergeDispatcherRequest.ChangefeedID == nil {
			log.Warn("ignore merge dispatcher request without changefeed ID", zap.Stringer("from", msg.From))
			return nil
		}
		// The handler owns journaling because it first applies the maintainer fence.
		// Tracking here would let stale requests leak into bootstrap recovery.
		c.mergeDispatcherRequestDynamicStream.Push(
			common.NewChangefeedGIDFromPB(mergeDispatcherRequest.ChangefeedID),
			NewMergeDispatcherRequest(msg.From, mergeDispatcherRequest))
	default:
		log.Warn("unknown message type, ignore it",
			zap.String("type", msg.Type.String()))
	}
	return nil
}

func (c *HeartBeatCollector) Close() {
	log.Info("heartbeat collector is closing")
	c.mc.DeRegisterHandler(messaging.HeartbeatCollectorTopic)
	c.cancel()
	c.wg.Wait()
	c.isClosed.Store(true)

	c.checkpointTsMessageDynamicStream.Close()
	c.redoResolvedTsForwardMessageDynamicStream.Close()
	c.redoMetaMessageDynamicStream.Close()
	c.heartBeatResponseDynamicStream.Close()
	c.schedulerDispatcherRequestDynamicStream.Close()
	c.dispatcherStatusDynamicStream.Close()
	c.mergeDispatcherRequestDynamicStream.Close()

	log.Info("heartbeat collector is closed")
}
