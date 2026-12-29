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
	"maps"
	"slices"
	"time"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/scheduler/resource"
	"github.com/pingcap/ticdc/pkg/writelease"
)

const (
	witnessNonceSize        = 16
	witnessChallengeTimeout = time.Second
)

type captureCapabilities struct {
	writeLease bool
	nodeLoad   bool
}

type captureLeaseNodeState struct {
	nodeEpoch          uint64
	lastRequestSeq     uint64
	load               nodeLoadState
	lastLoadSnapshotAt time.Time
	lastLoadGen        uint64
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

	nodes                   map[node.ID]*captureLeaseNodeState
	activeNodes             map[node.ID]struct{}
	capabilities            map[node.ID]captureCapabilities // Absent until bootstrap completes.
	nodeLoadProtocolVersion uint32
	p2pLeaseEnabled         bool
	pendingWitness          *pendingWitnessChallenge
	nextWitnessIndex        int

	cachedNodeLoads    []*heartbeatpb.NodeLoad
	nodeLoadsExpireAt  time.Time
	nodeLoadGeneration uint64
}

func newCaptureWriteLeaseController(version int64, selfNodeID node.ID) *captureWriteLeaseController {
	return &captureWriteLeaseController{
		coordinatorVersion: version,
		selfNodeID:         selfNodeID,
		now:                time.Now,
		nonce:              rand.Read,
		nodes:              make(map[node.ID]*captureLeaseNodeState),
		capabilities:       make(map[node.ID]captureCapabilities),
	}
}

func (c *captureWriteLeaseController) observeNodeCapability(id node.ID, writeLeaseVersion, nodeLoadVersion uint32) {
	c.capabilities[id] = captureCapabilities{
		writeLease: writeLeaseVersion == heartbeatpb.CurrentWriteLeaseProtocolVersion,
		nodeLoad:   nodeLoadVersion == heartbeatpb.CurrentNodeLoadProtocolVersion,
	}
}

// Each protocol is enabled independently once all active captures advertise support.
func (c *captureWriteLeaseController) updateClusterMode(activeNodes []node.ID) {
	ids := make(map[node.ID]struct{}, len(activeNodes))
	p2pEnabled := len(activeNodes) > 0
	loadEnabled := len(activeNodes) > 0
	for _, id := range activeNodes {
		ids[id] = struct{}{}
		capability := c.capabilities[id]
		p2pEnabled = p2pEnabled && capability.writeLease
		loadEnabled = loadEnabled && capability.nodeLoad
	}
	var loadVersion uint32
	if loadEnabled {
		loadVersion = heartbeatpb.CurrentNodeLoadProtocolVersion
	}
	if !maps.Equal(c.activeNodes, ids) || c.nodeLoadProtocolVersion != loadVersion {
		c.cachedNodeLoads = nil
	}
	c.activeNodes = ids
	c.nodeLoadProtocolVersion = loadVersion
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
	// Both grants from a witness ack must evaluate load freshness at the same instant.
	now := c.now()
	if state.load.observe(heartbeat.GetNodeLoad(), now) {
		c.cachedNodeLoads = nil
	}

	messages := c.handleWitnessAck(from, heartbeat, now)
	if from != c.selfNodeID {
		return append(messages, c.newGrant(from, heartbeat.GetNodeEpoch(), heartbeat.GetWriteLeaseRequestSeq(), now))
	}

	return append(messages, c.handleSelfHeartbeat(heartbeat, initializedNodes, now)...)
}

func (c *captureWriteLeaseController) handleWitnessAck(
	from node.ID,
	heartbeat *heartbeatpb.NodeHeartbeat,
	now time.Time,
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
		c.newGrant(c.selfNodeID, pending.selfNodeEpoch, pending.selfRequestSeq, now),
	}
}

func (c *captureWriteLeaseController) handleSelfHeartbeat(
	heartbeat *heartbeatpb.NodeHeartbeat,
	initializedNodes []node.ID,
	now time.Time,
) []*messaging.TargetMessage {
	if !c.p2pLeaseEnabled {
		captureP2PWitnessAvailable.Set(0)
		return []*messaging.TargetMessage{
			c.newGrant(c.selfNodeID, heartbeat.GetNodeEpoch(), heartbeat.GetWriteLeaseRequestSeq(), now),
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
			c.newGrant(c.selfNodeID, heartbeat.GetNodeEpoch(), heartbeat.GetWriteLeaseRequestSeq(), now),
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
	now time.Time,
) *messaging.TargetMessage {
	// A zero duration is an authenticated, sequence-checked signal that the
	// cluster is in mixed-version mode and P2P enforcement must stay disabled.
	leaseDurationMs := uint64(0)
	if c.p2pLeaseEnabled {
		leaseDurationMs = uint64(writelease.P2PLeaseDuration.Milliseconds())
	}
	return messaging.NewSingleTargetMessage(
		target,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.NodeHeartbeatResponse{
			CoordinatorVersion:      c.coordinatorVersion,
			TargetNodeEpoch:         targetNodeEpoch,
			RequestSeq:              requestSeq,
			LeaseDurationMs:         leaseDurationMs,
			NodeLoads:               c.nodeLoadSnapshot(target, now),
			NodeLoadProtocolVersion: c.nodeLoadProtocolVersion,
		},
	)
}

func (c *captureWriteLeaseController) removeNode(id node.ID) {
	c.cachedNodeLoads = nil
	delete(c.nodes, id)
	delete(c.activeNodes, id)
	delete(c.capabilities, id)
	if c.pendingWitness != nil &&
		(c.pendingWitness.witnessNodeID == id || id == c.selfNodeID) {
		c.pendingWitness = nil
	}
}

// nodeLoadSnapshot only attaches a complete, fresh view when the recipient is due.
// An omitted snapshot leaves the recipient's original expiry unchanged.
func (c *captureWriteLeaseController) nodeLoadSnapshot(target node.ID, now time.Time) []*heartbeatpb.NodeLoad {
	state := c.nodes[target]
	if c.nodeLoadProtocolVersion == 0 || state == nil || now.Sub(state.lastLoadSnapshotAt) < nodeLoadSnapshotInterval {
		return nil
	}
	if c.cachedNodeLoads == nil {
		c.nodeLoadsExpireAt = c.nodeLoadDeadline()
	}
	if c.nodeLoadsExpireAt.IsZero() || now.After(c.nodeLoadsExpireAt) {
		return nil
	}
	if c.cachedNodeLoads == nil {
		loads := make([]*heartbeatpb.NodeLoad, 0, len(c.activeNodes))
		for id := range c.activeNodes {
			load := &c.nodes[id].load
			loads = append(loads, load.rates.ToNodeLoad(id.String(), load.latest))
		}
		c.cachedNodeLoads = loads
		c.nodeLoadGeneration++
	}
	// Attach each cached view at most once per recipient. Skipping a repeat
	// must not delay delivery of the next snapshot.
	if state.lastLoadGen == c.nodeLoadGeneration {
		return nil
	}
	state.lastLoadGen = c.nodeLoadGeneration
	state.lastLoadSnapshotAt = now
	return c.cachedNodeLoads
}

// nodeLoadDeadline returns the earliest expiry, or zero for an incomplete view.
func (c *captureWriteLeaseController) nodeLoadDeadline() time.Time {
	var resources resource.Load
	var expiresAt time.Time
	for id := range c.activeNodes {
		state := c.nodes[id]
		if state == nil || state.load.rates == nil {
			return time.Time{}
		}
		if resources == nil {
			resources = state.load.rates
		} else if !resources.SameResources(state.load.rates) {
			return time.Time{}
		}
		deadline := state.load.updatedAt.Add(nodeLoadStaleThreshold)
		if expiresAt.IsZero() || deadline.Before(expiresAt) {
			expiresAt = deadline
		}
	}
	return expiresAt
}
