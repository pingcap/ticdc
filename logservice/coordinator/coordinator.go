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

package logcoordinator

import (
	"bytes"
	"context"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/logservice/logservicepb"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/server/watcher"
	"github.com/pingcap/ticdc/utils/chann"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/tikv/client-go/v2/oracle"
	"go.uber.org/zap"
)

const (
	eventStoreTopic           = messaging.EventStoreTopic
	logCoordinatorTopic       = messaging.LogCoordinatorTopic
	logCoordinatorClientTopic = messaging.LogCoordinatorClientTopic
	// Missing or expired broker reports must not be returned as zero.
	eventBrokerReportTTL = 3 * time.Second
)

type LogCoordinator interface {
	Run(ctx context.Context) error
}

type requestAndTarget struct {
	req    *logservicepb.ReusableEventServiceRequest
	target node.ID
}

type eventBrokerState struct {
	report     logservicepb.EventBrokerDispatcherCount
	receivedAt time.Time
}

type changefeedState struct {
	cfID       common.ChangeFeedID
	nodeStates map[node.ID]uint64
	// nodesReportedSinceLastUpdate tracks a complete reporting round. Publishing
	// the global minimum only after every current node has reported avoids
	// exposing intermediate minima from staggered node reports.
	nodesReportedSinceLastUpdate map[node.ID]struct{}
	nodeReportPhyTs              map[node.ID]int64

	// equal to min puller resolved ts
	minLogServiceResolvedTs uint64
	resolvedTsGauge         prometheus.Gauge
	resolvedTsLagGauge      prometheus.Gauge
}

type logCoordinator struct {
	messageCenter messaging.MessageCenter
	pdClock       pdutil.Clock

	nodes struct {
		sync.Mutex
		m map[node.ID]*node.Info
	}

	eventStoreStates struct {
		sync.Mutex
		m map[node.ID]*logservicepb.EventStoreState
	}

	eventBrokerStates struct {
		sync.Mutex
		m map[node.ID]eventBrokerState
	}

	changefeedStates struct {
		sync.Mutex
		// GID -> changefeedState
		m map[common.GID]*changefeedState
	}

	requestChan *chann.DrainableChann[requestAndTarget]
}

func New() LogCoordinator {
	messageCenter := appcontext.GetService[messaging.MessageCenter](appcontext.MessageCenter)
	c := &logCoordinator{
		messageCenter: messageCenter,
		pdClock:       appcontext.GetService[pdutil.Clock](appcontext.DefaultPDClock),
		requestChan:   chann.NewAutoDrainChann[requestAndTarget](),
	}
	c.nodes.m = make(map[node.ID]*node.Info)
	c.eventStoreStates.m = make(map[node.ID]*logservicepb.EventStoreState)
	c.eventBrokerStates.m = make(map[node.ID]eventBrokerState)
	c.changefeedStates.m = make(map[common.GID]*changefeedState)

	// recv and handle messages
	messageCenter.RegisterHandler(logCoordinatorTopic, c.handleMessage)
	// watch node changes
	nodeManager := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)
	nodes := nodeManager.GetAliveNodes()
	for id, node := range nodes {
		c.nodes.m[id] = node
	}
	nodeManager.RegisterNodeChangeHandler("log-coordinator", c.handleNodeChange)
	return c
}

func (c *logCoordinator) Run(ctx context.Context) error {
	broadcastTick := time.NewTicker(time.Second)
	defer broadcastTick.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-broadcastTick.C:
			// send broadcast message to all nodes
			c.nodes.Lock()
			messages := make([]*messaging.TargetMessage, 0, 3*len(c.nodes.m))
			for id := range c.nodes.m {
				messages = append(messages, messaging.NewSingleTargetMessage(id, eventStoreTopic, &common.LogCoordinatorBroadcastRequest{}))
				messages = append(messages, messaging.NewSingleTargetMessage(
					id, messaging.EventServiceTopic, &common.LogCoordinatorBroadcastRequest{}))
				messages = append(messages, messaging.NewSingleTargetMessage(id, logCoordinatorClientTopic, &common.LogCoordinatorBroadcastRequest{}))
			}
			c.nodes.Unlock()
			for _, message := range messages {
				// just ignore messages fail to send
				if err := c.messageCenter.SendEvent(message); err != nil {
					log.Debug("send broadcast message to node failed", zap.Error(err))
				}
			}
		case req := <-c.requestChan.Out():
			nodes := c.getCandidateNodes(req)
			response := &logservicepb.ReusableEventServiceResponse{
				ID:    req.req.GetID(),
				Nodes: nodes,
			}
			err := c.messageCenter.SendEvent(messaging.NewSingleTargetMessage(req.target, logCoordinatorClientTopic, response))
			if err != nil {
				log.Warn("send reusable event service response failed", zap.Error(err))
			}
		}
	}
}

func (c *logCoordinator) handleMessage(_ context.Context, targetMessage *messaging.TargetMessage) error {
	for _, msg := range targetMessage.Message {
		switch msg := msg.(type) {
		case *logservicepb.EventStoreState:
			c.updateEventStoreState(targetMessage.From, msg)
		case *logservicepb.EventBrokerDispatcherCount:
			c.updateEventBrokerState(targetMessage.From, msg)
		case *logservicepb.EventBrokerDispatcherCountRequest:
			c.sendEventBrokerDispatcherCount(targetMessage.From, msg)
		case *logservicepb.ChangefeedStates:
			c.updateChangefeedStates(targetMessage.From, msg)
		case *logservicepb.ReusableEventServiceRequest:
			c.requestChan.In() <- requestAndTarget{
				req:    msg,
				target: targetMessage.From,
			}
		case *heartbeatpb.LogCoordinatorResolvedTsRequest:
			if msg.ChangefeedID == nil {
				log.Warn("ignore log coordinator resolved ts request without changefeed ID",
					zap.Stringer("from", targetMessage.From),
					zap.String("type", targetMessage.Type.String()))
				continue
			}
			c.sendResolvedTsToCoordinator(targetMessage.From, common.NewChangefeedIDFromPB(msg.ChangefeedID))
		default:
			log.Warn("unknown message type, ignore it",
				zap.String("type", targetMessage.Type.String()))
		}
	}
	return nil
}

func (c *logCoordinator) sendResolvedTsToCoordinator(id node.ID, changefeedID common.ChangeFeedID) {
	resolvedTs := c.getMinLogServiceResolvedTs(changefeedID)
	msg := messaging.NewSingleTargetMessage(
		id,
		messaging.CoordinatorTopic,
		&heartbeatpb.LogCoordinatorResolvedTsResponse{
			ChangefeedID: changefeedID.ToPB(),
			ResolvedTs:   resolvedTs,
		},
	)
	if err := c.messageCenter.SendEvent(msg); err != nil {
		log.Warn("failed to send resolved ts to coordinator",
			zap.Stringer("target", id),
			zap.String("keyspace", changefeedID.Keyspace()),
			zap.String("changefeedID", changefeedID.Name()),
			zap.Uint64("resolvedTs", resolvedTs),
			zap.Error(err))
	}
}

func (c *logCoordinator) handleNodeChange(allNodes map[node.ID]*node.Info) {
	c.nodes.Lock()
	defer c.nodes.Unlock()
	for id := range c.nodes.m {
		if _, ok := allNodes[id]; !ok {
			delete(c.nodes.m, id)
			log.Info("log coordinator detect node removed", zap.String("nodeId", id.String()))

			// Clean up states for the removed node.
			c.eventStoreStates.Lock()
			delete(c.eventStoreStates.m, id)
			c.eventStoreStates.Unlock()

			c.eventBrokerStates.Lock()
			delete(c.eventBrokerStates.m, id)
			c.eventBrokerStates.Unlock()

			c.changefeedStates.Lock()
			for _, state := range c.changefeedStates.m {
				delete(state.nodeStates, id)
				delete(state.nodesReportedSinceLastUpdate, id)
				delete(state.nodeReportPhyTs, id)
			}
			c.changefeedStates.Unlock()
		}
	}
	for id, node := range allNodes {
		if _, ok := c.nodes.m[id]; !ok {
			c.nodes.m[id] = node
			log.Info("log coordinator detect node added", zap.String("nodeId", id.String()))
		}
	}
}

func (c *logCoordinator) updateEventStoreState(nodeID node.ID, newState *logservicepb.EventStoreState) {
	c.eventStoreStates.Lock()
	defer c.eventStoreStates.Unlock()

	c.eventStoreStates.m[nodeID] = newState
}

func (c *logCoordinator) updateEventBrokerState(nodeID node.ID, report *logservicepb.EventBrokerDispatcherCount) {
	c.nodes.Lock()
	defer c.nodes.Unlock()
	if _, alive := c.nodes.m[nodeID]; !alive {
		return
	}
	c.eventBrokerStates.Lock()
	defer c.eventBrokerStates.Unlock()
	previous, ok := c.eventBrokerStates.m[nodeID]
	// Capture IDs identify process lifetimes; admission cannot reopen for the same ID.
	if ok && previous.report.RegistrationsStopped && !report.RegistrationsStopped {
		return
	}
	c.eventBrokerStates.m[nodeID] = eventBrokerState{report: *report, receivedAt: time.Now()}
}

func (c *logCoordinator) sendEventBrokerDispatcherCount(target node.ID, req *logservicepb.EventBrokerDispatcherCountRequest) {
	response := &logservicepb.EventBrokerDispatcherCountResponse{
		TargetNodeId: req.TargetNodeId,
	}
	c.eventBrokerStates.Lock()
	state, ok := c.eventBrokerStates.m[node.ID(req.TargetNodeId)]
	if ok && time.Since(state.receivedAt) < eventBrokerReportTTL {
		response.Report = &state.report
	}
	c.eventBrokerStates.Unlock()
	// Missing or stale reports remain unknown; the coordinator retries its query.
	_ = c.messageCenter.SendEvent(messaging.NewSingleTargetMessage(target, messaging.CoordinatorTopic, response))
}

func (c *logCoordinator) updateChangefeedStates(from node.ID, states *logservicepb.ChangefeedStates) {
	// Hold the membership lock through the update so node removal cannot
	// clean up a report and then have an in-flight report recreate it.
	// Keep the same lock order as handleNodeChange: nodes, then changefeedStates.
	c.nodes.Lock()
	defer c.nodes.Unlock()
	if _, alive := c.nodes.m[from]; !alive {
		return
	}

	// The report is a full snapshot of the node, so a skipped entry would be
	// treated as a removed changefeed below. Reject the whole report instead.
	for _, state := range states.States {
		if state.GetChangefeedID() == nil {
			log.Warn("ignore changefeed states without changefeed ID",
				zap.Stringer("from", from),
				zap.String("type", messaging.TypeLogCoordinatorChangefeedStates.String()))
			return
		}
	}

	c.changefeedStates.Lock()
	defer c.changefeedStates.Unlock()
	pdPhyTs := oracle.GetPhysical(c.pdClock.CurrentTime())

	// Create a set of incoming changefeed GIDs for efficient lookup.
	incomingGIDs := make(map[common.GID]struct{})
	affectedGIDs := make(map[common.GID]struct{})
	for _, state := range states.States {
		cfID := common.NewChangefeedIDFromPB(state.GetChangefeedID())
		incomingGIDs[cfID.ID()] = struct{}{}
	}

	// First, handle changefeeds that might have been removed from the reporting node.
	for gid, state := range c.changefeedStates.m {
		// If the node was previously reporting for this changefeed...
		if _, exists := state.nodeStates[from]; exists {
			// ...but is no longer in the incoming message, it means the changefeed was removed from this node.
			if _, incoming := incomingGIDs[gid]; !incoming {
				delete(state.nodeStates, from)
				delete(state.nodesReportedSinceLastUpdate, from)
				delete(state.nodeReportPhyTs, from)
				affectedGIDs[gid] = struct{}{}
				log.Info("changefeed removed from node",
					zap.String("keyspace", state.cfID.Keyspace()),
					zap.String("changefeedID", state.cfID.Name()),
					zap.String("nodeID", string(from)),
					zap.Uint64("changefeedGIDLow", gid.Low),
					zap.Uint64("changefeedGIDHigh", gid.High))
				// If the changefeed has no more nodes, remove the changefeed state and its associated metrics.
				if len(state.nodeStates) == 0 {
					changefeedResolvedTsGauge.DeleteLabelValues(state.cfID.Keyspace(), state.cfID.Name())
					changefeedResolvedTsLagGauge.DeleteLabelValues(state.cfID.Keyspace(), state.cfID.Name())
					delete(c.changefeedStates.m, gid)
					log.Info("changefeed state removed as it has no active nodes",
						zap.String("keyspace", state.cfID.Keyspace()),
						zap.String("changefeedID", state.cfID.Name()),
						zap.Uint64("changefeedGIDLow", gid.Low),
						zap.Uint64("changefeedGIDHigh", gid.High))
				}
			}
		}
	}

	// Then, update with the new states from the message.
	for _, state := range states.States {
		cfID := common.NewChangefeedIDFromPB(state.GetChangefeedID())
		gid := cfID.ID()
		if _, ok := c.changefeedStates.m[gid]; !ok {
			log.Info("new changefeed states added",
				zap.String("keyspace", cfID.Keyspace()),
				zap.String("changefeedID", cfID.Name()),
				zap.Uint64("changefeedGIDLow", gid.Low),
				zap.Uint64("changefeedGIDHigh", gid.High))
			// Initialize metrics for the new changefeed.
			c.changefeedStates.m[gid] = &changefeedState{
				cfID:                         cfID,
				nodeStates:                   make(map[node.ID]uint64),
				nodesReportedSinceLastUpdate: make(map[node.ID]struct{}),
				nodeReportPhyTs:              make(map[node.ID]int64),
				resolvedTsGauge:              changefeedResolvedTsGauge.WithLabelValues(cfID.Keyspace(), cfID.Name()),
				resolvedTsLagGauge:           changefeedResolvedTsLagGauge.WithLabelValues(cfID.Keyspace(), cfID.Name()),
			}
		}
		changefeedState := c.changefeedStates.m[gid]
		changefeedState.nodeStates[from] = state.GetResolvedTs()
		changefeedState.nodesReportedSinceLastUpdate[from] = struct{}{}
		changefeedState.nodeReportPhyTs[from] = pdPhyTs
		affectedGIDs[gid] = struct{}{}
	}

	if len(affectedGIDs) > 0 {
		for gid := range affectedGIDs {
			if state, ok := c.changefeedStates.m[gid]; ok {
				if len(state.nodeStates) == 0 ||
					len(state.nodesReportedSinceLastUpdate) != len(state.nodeStates) {
					continue
				}
				c.updateChangefeedMetrics(state)
				clear(state.nodesReportedSinceLastUpdate)
			}
		}
	}
}

// updateChangefeedMetrics publishes a new global minimum after a complete
// reporting round. The lag is the maximum per-node lag measured at each
// node's own report time, so staggered reports do not inflate it.
func (c *logCoordinator) updateChangefeedMetrics(state *changefeedState) {
	if len(state.nodeStates) == 0 {
		return
	}

	minResolvedTs := uint64(math.MaxUint64)
	var maxNodeLag float64
	for nodeID, resolvedTs := range state.nodeStates {
		if resolvedTs < minResolvedTs {
			minResolvedTs = resolvedTs
		}
		reportPhyTs, ok := state.nodeReportPhyTs[nodeID]
		if !ok {
			return
		}
		nodeLag := float64(reportPhyTs-oracle.ExtractPhysical(resolvedTs)) / 1e3
		if nodeLag > maxNodeLag {
			maxNodeLag = nodeLag
		}
	}

	if minResolvedTs == math.MaxUint64 {
		log.Warn("minResolvedTs is MaxUint64, this should not happen",
			zap.String("keyspace", state.cfID.Keyspace()),
			zap.String("changefeedID", state.cfID.Name()))
		return
	}

	phyResolvedTs := oracle.ExtractPhysical(minResolvedTs)
	state.minLogServiceResolvedTs = minResolvedTs
	state.resolvedTsGauge.Set(float64(phyResolvedTs))
	state.resolvedTsLagGauge.Set(maxNodeLag)
}

func (c *logCoordinator) getMinLogServiceResolvedTs(cfID common.ChangeFeedID) uint64 {
	c.changefeedStates.Lock()
	defer c.changefeedStates.Unlock()

	gid := cfID.ID()
	if state, exists := c.changefeedStates.m[gid]; exists {
		return state.minLogServiceResolvedTs
	}
	return 0
}

// getCandidateNodes returns all nodes (excluding the request node) which may contain data
// for the requested span from the requested startTs,
// and the return slice should be sorted by resolvedTs(largest first).
func (c *logCoordinator) getCandidateNodes(req requestAndTarget) []string {
	requestNodeID := req.target
	span := req.req.GetSpan()
	startTs := req.req.GetStartTs()
	type candidateSubscription struct {
		nodeID         node.ID
		subscriptionID uint64
		resolvedTs     uint64
	}
	var candidateSubs []candidateSubscription
	c.eventStoreStates.Lock()
	for nodeID, eventStoreState := range c.eventStoreStates.m {
		if nodeID == requestNodeID {
			continue
		}
		subStates, ok := eventStoreState.GetTableStates()[span.GetTableID()]
		if !ok {
			continue
		}
		// Find the maximum resolvedTs for the current nodeID
		var maxResolvedTs, subID uint64
		found := false
		for _, subsState := range subStates.GetSubscriptions() {
			// Only consider subscriptions which meet the following conditions:
			// 1. subscription belongs to the requested keyspace
			// 2. subscription's span covers the requested span
			// 3. subscription's checkpointTs <= request startTs
			// 4. subscription's checkpointTs < resolvedTs (meaning the subscription has finished incremental scan)
			// Spans from different keyspaces normally have different encoded key ranges. Check KeyspaceID
			// explicitly because TableStates is grouped only by TableID and isolation should not rely on key encoding.
			if subsState.Span.KeyspaceID == span.KeyspaceID &&
				bytes.Compare(subsState.Span.StartKey, span.StartKey) <= 0 &&
				bytes.Compare(span.EndKey, subsState.Span.EndKey) <= 0 &&
				subsState.CheckpointTs <= startTs &&
				subsState.CheckpointTs < subsState.ResolvedTs {
				if !found || subsState.ResolvedTs > maxResolvedTs {
					maxResolvedTs = subsState.ResolvedTs
					subID = subsState.SubID
					found = true
				}
			}
		}
		// Check maxResolveTs is not significantly smaller than request startTs to filter out invalid nodes
		const maxTimeDiff = 3600000 // 1 hour in milliseconds
		if found &&
			startTs > maxResolvedTs &&
			(oracle.ExtractPhysical(startTs)-oracle.ExtractPhysical(maxResolvedTs)) > maxTimeDiff {
			found = false
		}

		// If a valid subscription with checkpointTs <= startTs was found, add to candidates
		if found {
			candidateSubs = append(candidateSubs, candidateSubscription{
				nodeID:         nodeID,
				subscriptionID: subID,
				resolvedTs:     maxResolvedTs,
			})
		}
	}
	c.eventStoreStates.Unlock()

	// return candidate nodes sorted by resolvedTs in descending order
	sort.Slice(candidateSubs, func(i, j int) bool {
		return candidateSubs[i].resolvedTs > candidateSubs[j].resolvedTs
	})
	var (
		subIDs         []uint64
		candidateNodes []string
	)
	if len(candidateSubs) > 0 {
		c.nodes.Lock()
		for _, candidate := range candidateSubs {
			c.eventBrokerStates.Lock()
			stopped := c.eventBrokerStates.m[candidate.nodeID].report.RegistrationsStopped
			c.eventBrokerStates.Unlock()
			if c.nodes.m[candidate.nodeID] != nil && !stopped {
				subIDs = append(subIDs, candidate.subscriptionID)
				candidateNodes = append(candidateNodes, string(candidate.nodeID))
			}
		}
		c.nodes.Unlock()
	}
	log.Info("log coordinator get candidate nodes",
		zap.Uint64("startTs", startTs),
		zap.String("requestNodeID", requestNodeID.String()),
		zap.String("span", common.FormatTableSpan(span)),
		zap.Strings("candidateNodes", candidateNodes),
		zap.Uint64s("subscriptionIDs", subIDs))

	return candidateNodes
}
