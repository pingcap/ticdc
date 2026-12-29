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

package changefeed

import (
	"net/url"
	"sync"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/scheduler/replica"
	"github.com/pingcap/ticdc/pkg/util"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

// Changefeed is a memory present for changefeed info and status
type Changefeed struct {
	ID       common.ChangeFeedID
	info     *atomic.Pointer[config.ChangeFeedInfo]
	sinkType common.SinkType
	isNew    bool // only true when the changefeed is newly created or resumed by overwriteCheckpointTs

	// nodeIDMu protects nodeID
	nodeIDMu sync.Mutex
	nodeID   node.ID

	// it's saved to the backend db
	lastSavedCheckpointTs    *atomic.Uint64
	logCoordinatorResolvedTs *atomic.Uint64
	// the heartbeatpb.MaintainerStatus is read only
	status *atomic.Pointer[heartbeatpb.MaintainerStatus]

	// Serialize accepted heartbeats with the in-memory part of a manual resume.
	statusMu        sync.Mutex
	backoff         *Backoff
	lastResumeEpoch uint64
}

// NewChangefeed creates a new changefeed instance
func NewChangefeed(cfID common.ChangeFeedID,
	info *config.ChangeFeedInfo,
	checkpointTs uint64,
	isNew bool,
) *Changefeed {
	if info == nil {
		log.Panic("changefeed info is nil", zap.Stringer("changefeedID", cfID))
	}
	if info.Config == nil {
		log.Panic("changefeed config is nil", zap.Stringer("changefeedID", cfID))
	}
	uri, err := url.Parse(info.SinkURI)
	if err != nil {
		log.Panic("unable to parse sink-uri",
			zap.String("url", util.MaskSensitiveDataInURIForError(info.SinkURI)),
			zap.Error(util.MaskSensitiveDataInURLError(err)))
	}
	res := &Changefeed{
		ID:                       cfID,
		info:                     atomic.NewPointer(info),
		lastSavedCheckpointTs:    atomic.NewUint64(checkpointTs),
		logCoordinatorResolvedTs: atomic.NewUint64(checkpointTs),
		sinkType:                 getSinkType(uri.Scheme),
		isNew:                    isNew,
		// Initialize the status
		status: atomic.NewPointer(
			&heartbeatpb.MaintainerStatus{
				ChangefeedID: cfID.ToPB(),
				CheckpointTs: checkpointTs,
				FeedState:    string(info.State),
			}),
		backoff: NewBackoff(cfID, *info.Config.ChangefeedErrorStuckDuration, checkpointTs),
	}
	// Must set retrying to true when the changefeed is in warning state.
	if info.State == config.StateWarning {
		res.backoff.retrying.Store(true)
	}

	log.Info("changefeed instance created",
		zap.String("id", cfID.String()),
		zap.Uint64("checkpointTs", checkpointTs),
		zap.String("state", string(info.State)),
		zap.String("info", info.String()))
	return res
}

// GetInfo returns the latest ChangeFeedInfo stored in memory.
//
// Changefeed keeps info non-nil after construction.
func (c *Changefeed) GetInfo() *config.ChangeFeedInfo {
	if c == nil || c.info == nil {
		return nil
	}
	return c.info.Load()
}

// SetInfo updates the in-memory ChangeFeedInfo for the changefeed.
func (c *Changefeed) SetInfo(info *config.ChangeFeedInfo) {
	if c == nil {
		return
	}
	if info == nil {
		log.Panic("changefeed info is nil", zap.Stringer("changefeedID", c.ID))
	}
	// Finish any heartbeat accepted by the old owner before publishing a new epoch.
	c.statusMu.Lock()
	defer c.statusMu.Unlock()
	if c.info == nil {
		c.info = atomic.NewPointer(info)
		return
	}
	c.info.Store(info)
}

func (c *Changefeed) StartFinished() {
	c.backoff.StartFinished()
}

func (c *Changefeed) GetNodeID() node.ID {
	c.nodeIDMu.Lock()
	defer c.nodeIDMu.Unlock()
	return c.nodeID
}

func (c *Changefeed) SetNodeID(n node.ID) {
	c.nodeIDMu.Lock()
	defer c.nodeIDMu.Unlock()
	c.nodeID = n
}

func (c *Changefeed) GetID() common.ChangeFeedID {
	return c.ID
}

func (c *Changefeed) GetKeyspaceID() uint32 {
	if c == nil {
		return 0
	}
	return c.GetInfo().KeyspaceID
}

func (c *Changefeed) GetGroupID() replica.GroupID {
	// currently we only have one scheduler group for changefeed
	return replica.DefaultGroupID
}

func (c *Changefeed) ShouldRun() bool {
	return c.backoff.ShouldRun()
}

// LastResumeEpoch is the owner epoch installed by the last manual resume.
// The coordinator serializes reads and resumes with apiLock.
func (c *Changefeed) LastResumeEpoch() uint64 {
	return c.lastResumeEpoch
}

// UpdateStatusForEpoch rechecks the owner after validation, including when
// a legacy heartbeat has no epoch of its own.
func (c *Changefeed) UpdateStatusForEpoch(epoch uint64, status *heartbeatpb.MaintainerStatus) (bool, config.FeedState, *heartbeatpb.RunningError) {
	c.statusMu.Lock()
	defer c.statusMu.Unlock()
	if c.GetInfo().Epoch != epoch {
		return false, config.StateNormal, nil
	}
	return c.UpdateStatus(status)
}

// UpdateStatus updates the changefeed status
// It returns true if the status is changed
// It returns false if the status is not changed
// It returns the new state and error if the status is changed
func (c *Changefeed) UpdateStatus(newStatus *heartbeatpb.MaintainerStatus) (bool, config.FeedState, *heartbeatpb.RunningError) {
	if newStatus == nil {
		return false, config.StateNormal, nil
	}

	old := c.status.Load()
	failpoint.Inject("CoordinatorDontUpdateChangefeedCheckpoint", func() {
		newStatus.CheckpointTs = old.CheckpointTs
	})

	if newStatus.CheckpointTs < old.CheckpointTs {
		if len(newStatus.Err) == 0 {
			return false, config.StateNormal, nil
		}
		statusWithMonotonicCheckpoint := *newStatus
		statusWithMonotonicCheckpoint.CheckpointTs = old.CheckpointTs
		newStatus = &statusWithMonotonicCheckpoint
	}

	if newStatus.CheckpointTs >= old.CheckpointTs {
		// Bootstrap completion survives maintainer replacement until an explicit resume.
		if old.BootstrapDone && !newStatus.BootstrapDone {
			statusWithBootstrapDone := *newStatus
			statusWithBootstrapDone.BootstrapDone = true
			newStatus = &statusWithBootstrapDone
		}
		c.status.Store(newStatus)

		changed, state, err := c.backoff.checkFailedStatus(newStatus)
		if state == config.StateFailed {
			return changed, state, err
		}

		if !old.BootstrapDone && newStatus.BootstrapDone {
			// Record accepted progress before returning without CheckStatus.
			c.backoff.checkpointTs = newStatus.CheckpointTs
			log.Info("Received changefeed status with bootstrapDone",
				zap.Stringer("changefeed", c.ID),
				zap.Bool("bootstrapDone", newStatus.BootstrapDone))
			return true, config.StateNormal, nil
		}

		info := c.GetInfo()
		// the changefeed reaches the targetTs
		if info.TargetTs != 0 && newStatus.CheckpointTs >= info.TargetTs {
			return true, config.StateFinished, nil
		}

		return c.backoff.CheckStatus(newStatus)
	}

	return false, config.StateNormal, nil
}

func (c *Changefeed) GetLogCoordinatorResolvedTs() uint64 {
	return c.logCoordinatorResolvedTs.Load()
}

func (c *Changefeed) SetLogCoordinatorResolvedTs(logCoordinatorResolvedTs uint64) {
	c.logCoordinatorResolvedTs.Store(logCoordinatorResolvedTs)
}

func (c *Changefeed) ForceUpdateStatus(newStatus *heartbeatpb.MaintainerStatus) (bool, config.FeedState, *heartbeatpb.RunningError) {
	c.status.Store(newStatus)
	return c.backoff.CheckStatus(newStatus)
}

func (c *Changefeed) NeedCheckpointTsMessage() bool {
	switch c.sinkType {
	case common.KafkaSinkType, common.PulsarSinkType, common.CloudStorageSinkType, common.BlackHoleSinkType:
		return true
	case common.MysqlSinkType:
		info := c.GetInfo()
		if info == nil || info.Config == nil || info.Config.EnableActiveActive == nil {
			return false
		}
		return *info.Config.EnableActiveActive
	}
	return false
}

func (c *Changefeed) SetIsNew(isNew bool) {
	c.isNew = isNew
}

// GetStatus returns the changefeed status.
// Note: the returned status is a pointer, so it's not safe to modify it!
func (c *Changefeed) GetStatus() *heartbeatpb.MaintainerStatus {
	return c.status.Load()
}

// AdvanceCheckpointTs advances only the checkpoint in the in-memory status.
// It is used during maintainer handoff, where the stopping owner can report a
// newer committed checkpoint after the next owner epoch has been persisted.
func (c *Changefeed) AdvanceCheckpointTs(checkpointTs uint64) bool {
	for {
		status := c.status.Load()
		if status == nil || checkpointTs <= status.CheckpointTs {
			return false
		}

		updated := *status
		updated.CheckpointTs = checkpointTs
		if c.status.CompareAndSwap(status, &updated) {
			return true
		}
	}
}

// GetStatusForResume returns a deep copy of the changefeed status without errors.
func (c *Changefeed) GetStatusForResume() *heartbeatpb.MaintainerStatus {
	status := c.status.Load()
	if status == nil {
		return nil
	}

	clone := &heartbeatpb.MaintainerStatus{
		CheckpointTs:    status.CheckpointTs,
		FeedState:       status.FeedState,
		State:           status.State,
		MaintainerEpoch: status.MaintainerEpoch,
		// Resume creates a new maintainer owner, so errors reported by the
		// previous owner must not block the resumed in-memory status.
		Err: []*heartbeatpb.RunningError{},
	}

	cfID := status.ChangefeedID
	if cfID != nil {
		clone.ChangefeedID = &heartbeatpb.ChangefeedID{
			High:     cfID.High,
			Low:      cfID.Low,
			Name:     cfID.Name,
			Keyspace: cfID.Keyspace,
		}
	}

	return clone
}

func (c *Changefeed) SetLastSavedCheckPointTs(ts uint64) {
	c.lastSavedCheckpointTs.Store(ts)
}

func (c *Changefeed) GetLastSavedCheckPointTs() uint64 {
	return c.lastSavedCheckpointTs.Load()
}

func (c *Changefeed) NewAddMaintainerMessage(server node.ID) *messaging.TargetMessage {
	info := c.GetInfo()
	configData, err := info.MarshalWithTruncation(false)
	if err != nil {
		log.Panic("unable to marshal changefeed config", zap.Error(err))
	}
	checkpointTs := c.GetLastSavedCheckPointTs()
	if status := c.GetStatus(); status != nil {
		checkpointTs = status.CheckpointTs
	}
	return messaging.NewSingleTargetMessage(server,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.AddMaintainerRequest{
			Id:              c.ID.ToPB(),
			CheckpointTs:    checkpointTs,
			Config:          []byte(configData),
			IsNewChangefeed: c.isNew,
			KeyspaceId:      info.KeyspaceID,
			MaintainerEpoch: info.Epoch,
		})
}

func (c *Changefeed) NewCheckpointTsMessage(ts uint64) *messaging.TargetMessage {
	return messaging.NewSingleTargetMessage(c.GetNodeID(),
		messaging.MaintainerManagerTopic,
		&heartbeatpb.CheckpointTsMessage{
			ChangefeedID: c.ID.ToPB(),
			CheckpointTs: ts,
		})
}

// RemoveMaintainerMessage builds the fenced remove request sent to a maintainer owner.
// The maintainer epoch identifies the owner generation that is allowed to stop.
func RemoveMaintainerMessage(
	keyspaceID uint32,
	id common.ChangeFeedID,
	server node.ID,
	casCade bool,
	removed bool,
	maintainerEpoch uint64,
) *messaging.TargetMessage {
	casCade = casCade || removed
	return messaging.NewSingleTargetMessage(server,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.RemoveMaintainerRequest{
			Id:              id.ToPB(),
			Cascade:         casCade,
			Removed:         removed,
			KeyspaceId:      keyspaceID,
			MaintainerEpoch: maintainerEpoch,
		})
}

// getSinkType returns the sink type of the url.
func getSinkType(scheme string) common.SinkType {
	if config.IsMySQLCompatibleScheme(scheme) {
		return common.MysqlSinkType
	}
	if config.IsMQScheme(scheme) {
		return common.KafkaSinkType
	}
	if config.IsStorageScheme(scheme) {
		return common.CloudStorageSinkType
	}
	return common.BlackHoleSinkType
}
