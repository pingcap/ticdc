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

package operator

import (
	"context"
	"fmt"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/coordinator/changefeed"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

type stopChangefeedKind int

const (
	stopChangefeedKindCurrentPlacement stopChangefeedKind = iota
	stopChangefeedKindStaleOwner
)

// StopChangefeedOperator is an operator to remove a maintainer from a node
type StopChangefeedOperator struct {
	keyspaceID        uint32
	cfID              common.ChangeFeedID
	nodeID            node.ID
	changefeedRemoved bool
	finished          atomic.Bool
	canceled          atomic.Bool
	coordinatorNodeID node.ID
	backend           changefeed.Backend
	maintainerEpoch   uint64
	kind              stopChangefeedKind
	onRemoved         func(common.ChangeFeedID)
}

func NewStopChangefeedOperator(
	keyspaceID uint32,
	cfID common.ChangeFeedID,
	nodeID node.ID,
	coordinatorNode node.ID,
	backend changefeed.Backend,
	removed bool,
	maintainerEpoch uint64,
	kind stopChangefeedKind,
) *StopChangefeedOperator {
	return &StopChangefeedOperator{
		keyspaceID:        keyspaceID,
		cfID:              cfID,
		nodeID:            nodeID,
		changefeedRemoved: removed,
		coordinatorNodeID: coordinatorNode,
		backend:           backend,
		maintainerEpoch:   maintainerEpoch,
		kind:              kind,
	}
}

func (m *StopChangefeedOperator) Check(from node.ID, status *heartbeatpb.MaintainerStatus) {
	if !m.finished.Load() &&
		from == m.nodeID &&
		common.MaintainerEpochMatches(status.MaintainerEpoch, m.maintainerEpoch) &&
		status.State != heartbeatpb.ComponentState_Working {
		log.Info("maintainer report non-working status",
			zap.Stringer("maintainer", m.cfID))
		m.finished.Store(true)
	}
}

func (m *StopChangefeedOperator) acceptsStopStatus(
	from node.ID,
	status *heartbeatpb.MaintainerStatus,
) bool {
	return status != nil &&
		!m.finished.Load() &&
		m.kind == stopChangefeedKindCurrentPlacement &&
		from == m.nodeID &&
		common.MaintainerEpochMatches(status.MaintainerEpoch, m.maintainerEpoch) &&
		status.State != heartbeatpb.ComponentState_Working
}

func (m *StopChangefeedOperator) Schedule() *messaging.TargetMessage {
	return changefeed.RemoveMaintainerMessage(
		m.keyspaceID,
		m.cfID,
		m.nodeID,
		true,
		m.changefeedRemoved,
		m.maintainerEpoch,
	)
}

// OnNodeRemove is called when node offline, and the maintainer must already move to absent status and will be scheduled again
func (m *StopChangefeedOperator) OnNodeRemove(n node.ID) {
	if n == m.nodeID {
		log.Info("node is stopped during stop maintainer, schedule stop command to coordinator node",
			zap.Stringer("changefeed", m.cfID),
			zap.Stringer("node", n))
		m.nodeID = m.coordinatorNodeID
	}
}

func (m *StopChangefeedOperator) AffectedNodes() []node.ID {
	return []node.ID{m.nodeID}
}

func (m *StopChangefeedOperator) ID() common.ChangeFeedID {
	return m.cfID
}

func (m *StopChangefeedOperator) IsFinished() bool {
	return m.finished.Load()
}

func (m *StopChangefeedOperator) OnTaskRemoved() {
	m.canceled.Store(true)
	m.finished.Store(true)
}

func (m *StopChangefeedOperator) Start() {
	log.Info("start remove maintainer operator",
		zap.Stringer("changefeed", m.cfID))
}

func (m *StopChangefeedOperator) PostFinish() {
	// A stop operator can be replaced by a remove operator. In that case the
	// replacement has already persisted ProgressRemoving, so the canceled stop
	// operator must not reset it to ProgressNone.
	if m.canceled.Load() {
		return
	}

	if m.changefeedRemoved {
		if err := m.backend.DeleteChangefeed(context.Background(), m.cfID); err != nil {
			log.Warn("failed to delete changefeed",
				zap.Stringer("changefeed", m.cfID),
				zap.Error(err))
		}
		if m.onRemoved != nil {
			m.onRemoved(m.cfID)
		}
	} else {
		if err := m.backend.SetChangefeedProgress(
			context.Background(),
			m.cfID,
			config.ProgressNone,
		); err != nil {
			log.Warn("failed to set changefeed progress",
				zap.Stringer("changefeed", m.cfID),
				zap.Error(err),
			)
		}
	}
	log.Info("stop maintainer operator finished", zap.Stringer("changefeed", m.cfID))
}

func (m *StopChangefeedOperator) String() string {
	return fmt.Sprintf("stop maintainer operator: %s, dest %s, remove %t",
		m.cfID, m.nodeID, m.changefeedRemoved)
}

func (m *StopChangefeedOperator) Type() string {
	return "stop"
}

func (m *StopChangefeedOperator) BlockTsForward() bool {
	log.Panic("unreachable code")
	return false
}
