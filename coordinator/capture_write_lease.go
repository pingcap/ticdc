// Copyright 2026 PingCAP, Inc.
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

package coordinator

import (
	"bytes"
	"crypto/rand"
	"slices"
	"time"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/writelease"
)

const (
	witnessNonceSize        = 16
	witnessChallengeTimeout = time.Second
)

type captureLeaseNodeState struct {
	nodeEpoch      uint64
	lastRequestSeq uint64
	load           nodeLoadState
}

type pendingWitnessChallenge struct {
	selfNodeEpoch    uint64
	selfRequestSeq   uint64
	witnessNodeID    node.ID
	witnessNodeEpoch uint64
	nonce            []byte
	expiresAt        time.Time
}

// captureWriteLeaseController is owned by Controller's single event-handling
// goroutine after construction. Its mutable state is not safe for concurrent use.
type captureWriteLeaseController struct {
	coordinatorVersion int64
	selfNodeID         node.ID
	now                func() time.Time
	nonce              func([]byte) (int, error)

	nodes            map[node.ID]*captureLeaseNodeState
	activeNodes      []node.ID
	p2pCapableNodes  map[node.ID]bool // Absent means capability has not been reported.
	p2pLeaseEnabled  bool
	pendingWitness   *pendingWitnessChallenge
	nextWitnessIndex int

	cachedNodeLoads   []*heartbeatpb.NodeLoad
	nodeLoadsExpireAt time.Time
}

func newCaptureWriteLeaseController(version int64, selfNodeID node.ID) *captureWriteLeaseController {
	return &captureWriteLeaseController{
		coordinatorVersion: version,
		selfNodeID:         selfNodeID,
		now:                time.Now,
		nonce:              rand.Read,
		nodes:              make(map[node.ID]*captureLeaseNodeState),
		p2pCapableNodes:    make(map[node.ID]bool),
	}
}

func (c *captureWriteLeaseController) observeNodeCapability(id node.ID, version uint32) {
	capable := version == heartbeatpb.CurrentWriteLeaseProtocolVersion
	if previous, known := c.p2pCapableNodes[id]; !known || previous != capable {
		c.cachedNodeLoads = nil
	}
	c.p2pCapableNodes[id] = capable
}

// updateClusterMode enables P2P only when every active capture has reported
// support for the current protocol. Missing or incompatible capabilities disable P2P.
func (c *captureWriteLeaseController) updateClusterMode(activeNodes []node.ID) {
	ids := slices.Clone(activeNodes)
	slices.Sort(ids)
	if !slices.Equal(c.activeNodes, ids) {
		c.cachedNodeLoads = nil
	}
	c.activeNodes = ids
	p2pEnabled := len(activeNodes) > 0
	for _, id := range activeNodes {
		if !c.p2pCapableNodes[id] {
			p2pEnabled = false
			break
		}
	}
	if c.p2pLeaseEnabled && !p2pEnabled {
		c.pendingWitness = nil
	}
	c.p2pLeaseEnabled = p2pEnabled
}

func (c *captureWriteLeaseController) handleHeartbeat(
	from node.ID,
	heartbeat *heartbeatpb.NodeHeartbeat,
	initializedNodes []node.ID,
) []*messaging.TargetMessage {
	if heartbeat.GetWriteLeaseProtocolVersion() != heartbeatpb.CurrentWriteLeaseProtocolVersion ||
		heartbeat.GetWriteLeaseRequestSeq() == 0 || heartbeat.GetNodeEpoch() == 0 ||
		heartbeat.GetLiveness() == heartbeatpb.NodeLiveness_STOPPING {
		return nil
	}

	state := c.nodes[from]
	if state == nil {
		state = &captureLeaseNodeState{nodeEpoch: heartbeat.GetNodeEpoch()}
		c.nodes[from] = state
		c.cachedNodeLoads = nil
	} else if state.nodeEpoch != heartbeat.GetNodeEpoch() {
		// A process epoch is immutable while the same capture ID remains in the
		// bootstrapper. Accepting an epoch change here would let a delayed old
		// process heartbeat roll the coordinator's fencing state backwards.
		return nil
	}
	if heartbeat.GetWriteLeaseRequestSeq() <= state.lastRequestSeq {
		return nil
	}
	state.lastRequestSeq = heartbeat.GetWriteLeaseRequestSeq()
	if state.load.observe(heartbeat.GetNodeLoad(), c.now()) {
		c.cachedNodeLoads = nil
	}

	messages := c.handleWitnessAck(from, heartbeat)
	if from != c.selfNodeID {
		return append(messages, c.newGrant(from, heartbeat.GetNodeEpoch(), heartbeat.GetWriteLeaseRequestSeq()))
	}

	return append(messages, c.handleSelfHeartbeat(heartbeat, initializedNodes)...)
}

func (c *captureWriteLeaseController) handleWitnessAck(
	from node.ID,
	heartbeat *heartbeatpb.NodeHeartbeat,
) []*messaging.TargetMessage {
	ack := heartbeat.GetWriteLeaseWitnessAck()
	pending := c.pendingWitness
	if ack == nil || pending == nil {
		return nil
	}
	if !c.now().Before(pending.expiresAt) {
		c.pendingWitness = nil
		return nil
	}
	if from != pending.witnessNodeID ||
		heartbeat.GetNodeEpoch() != pending.witnessNodeEpoch ||
		ack.GetCoordinatorVersion() != c.coordinatorVersion ||
		ack.GetCoordinatorNodeEpoch() != pending.selfNodeEpoch ||
		ack.GetSelfRequestSeq() != pending.selfRequestSeq ||
		ack.GetWitnessNodeEpoch() != pending.witnessNodeEpoch ||
		!bytes.Equal(ack.GetNonce(), pending.nonce) {
		return nil
	}

	selfState := c.nodes[c.selfNodeID]
	if selfState == nil || selfState.nodeEpoch != pending.selfNodeEpoch {
		c.pendingWitness = nil
		return nil
	}
	c.pendingWitness = nil
	return []*messaging.TargetMessage{
		c.newGrant(c.selfNodeID, pending.selfNodeEpoch, pending.selfRequestSeq),
	}
}

func (c *captureWriteLeaseController) handleSelfHeartbeat(
	heartbeat *heartbeatpb.NodeHeartbeat,
	initializedNodes []node.ID,
) []*messaging.TargetMessage {
	if !c.p2pLeaseEnabled {
		captureP2PWitnessAvailable.Set(0)
		return []*messaging.TargetMessage{
			c.newGrant(c.selfNodeID, heartbeat.GetNodeEpoch(), heartbeat.GetWriteLeaseRequestSeq()),
		}
	}

	remoteExists := false
	witnesses := make([]node.ID, 0, len(initializedNodes))
	for _, id := range initializedNodes {
		if id == c.selfNodeID {
			continue
		}
		remoteExists = true
		if state := c.nodes[id]; state != nil && state.nodeEpoch != 0 {
			witnesses = append(witnesses, id)
		}
	}
	if !remoteExists {
		captureP2PWitnessAvailable.Set(0)
		return []*messaging.TargetMessage{
			c.newGrant(c.selfNodeID, heartbeat.GetNodeEpoch(), heartbeat.GetWriteLeaseRequestSeq()),
		}
	}
	if len(witnesses) == 0 {
		captureP2PWitnessAvailable.Set(0)
		return nil
	}
	captureP2PWitnessAvailable.Set(1)

	if c.pendingWitness != nil {
		if c.now().Before(c.pendingWitness.expiresAt) {
			return nil
		}
		c.pendingWitness = nil
	}

	slices.Sort(witnesses)
	witness := witnesses[c.nextWitnessIndex%len(witnesses)]
	c.nextWitnessIndex++
	witnessEpoch := c.nodes[witness].nodeEpoch
	nonce := make([]byte, witnessNonceSize)
	if _, err := c.nonce(nonce); err != nil {
		return nil
	}

	c.pendingWitness = &pendingWitnessChallenge{
		selfNodeEpoch:    heartbeat.GetNodeEpoch(),
		selfRequestSeq:   heartbeat.GetWriteLeaseRequestSeq(),
		witnessNodeID:    witness,
		witnessNodeEpoch: witnessEpoch,
		nonce:            nonce,
		expiresAt:        c.now().Add(witnessChallengeTimeout),
	}
	response := &heartbeatpb.NodeHeartbeatResponse{
		CoordinatorVersion: c.coordinatorVersion,
		TargetNodeEpoch:    witnessEpoch,
		WitnessChallenge: &heartbeatpb.WriteLeaseWitnessChallenge{
			CoordinatorVersion:   c.coordinatorVersion,
			CoordinatorNodeEpoch: heartbeat.GetNodeEpoch(),
			SelfRequestSeq:       heartbeat.GetWriteLeaseRequestSeq(),
			WitnessNodeEpoch:     witnessEpoch,
			Nonce:                append([]byte(nil), nonce...),
		},
	}
	return []*messaging.TargetMessage{
		messaging.NewSingleTargetMessage(witness, messaging.MaintainerManagerTopic, response),
	}
}

func (c *captureWriteLeaseController) newGrant(
	target node.ID,
	targetNodeEpoch uint64,
	requestSeq uint64,
) *messaging.TargetMessage {
	// A zero duration is an authenticated, sequence-checked signal that the
	// cluster is in mixed-version mode and P2P enforcement must stay disabled.
	leaseDurationMs := uint64(0)
	if c.p2pLeaseEnabled {
		leaseDurationMs = uint64(writelease.P2PLeaseDuration.Milliseconds())
	}
	loads, loadStatus := c.cachedNodeLoads, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE
	if loads == nil || c.now().After(c.nodeLoadsExpireAt) {
		loads, loadStatus = c.nodeLoadSnapshot()
	}
	return messaging.NewSingleTargetMessage(
		target,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.NodeHeartbeatResponse{
			CoordinatorVersion: c.coordinatorVersion,
			TargetNodeEpoch:    targetNodeEpoch,
			RequestSeq:         requestSeq,
			LeaseDurationMs:    leaseDurationMs,
			NodeLoads:          loads,
			NodeLoadStatus:     loadStatus,
		},
	)
}

func (c *captureWriteLeaseController) removeNode(id node.ID) {
	c.cachedNodeLoads = nil
	delete(c.nodes, id)
	c.activeNodes = slices.DeleteFunc(c.activeNodes, func(active node.ID) bool { return active == id })
	delete(c.p2pCapableNodes, id)
	if c.pendingWitness != nil &&
		(c.pendingWitness.witnessNodeID == id || id == c.selfNodeID) {
		c.pendingWitness = nil
	}
}
