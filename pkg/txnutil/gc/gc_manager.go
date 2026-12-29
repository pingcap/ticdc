// Copyright 2021 PingCAP, Inc.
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

package gc

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/tikv/client-go/v2/oracle"
	pd "github.com/tikv/pd/client"
	"go.uber.org/zap"
)

// Manager is an interface for gc manager
type Manager interface {
	// TryUpdateServiceGCSafepoint tries to update TiCDC service GC safepoint.
<<<<<<< HEAD
	TryUpdateServiceGCSafepoint(ctx context.Context, checkpointTs common.Ts) error
=======
	TryUpdateServiceGCSafepoint(ctx context.Context, checkpointTs common.Ts) (bool, error)
	// TryDeleteServiceGCSafepoint removes the TiCDC service GC safepoint when no changefeed needs it.
	TryDeleteServiceGCSafepoint(ctx context.Context) error
>>>>>>> d5eca774c (coordinator: remove stale Next-Gen keyspace GC protection (#7101))
	CheckStaleCheckpointTs(keyspaceID uint32, changefeedID common.ChangeFeedID, checkpointTs common.Ts) error
	// TryUpdateKeyspaceGCBarrier reports whether PD installed protection for the keyspace.
	TryUpdateKeyspaceGCBarrier(ctx context.Context, keyspace common.KeyspaceMeta, checkpointTs common.Ts) (bool, error)
	// DeleteKeyspaceGCBarrier deletes the coordinator barrier of an unused keyspace.
	DeleteKeyspaceGCBarrier(ctx context.Context, keyspace common.KeyspaceMeta) error
}

// keyspaceGCBarrierInfo is the gc info for a keyspace
type keyspaceGCBarrierInfo struct {
	lastSafePointTs uint64
	isTiCDCBlockGC  bool
}

type gcManager struct {
	gcServiceID string
	pdClient    pd.Client
	pdClock     pdutil.Clock
	gcTTL       int64

	// Checkpoint persistence can read this pair while the GC worker updates it.
	globalGCInfo atomic.Pointer[keyspaceGCBarrierInfo]

	// keyspaceGCBarrierInfoMap store gc info of each keyspace
	// key => keyspaceID
	// value => keyspaceGcInfo
	keyspaceGCBarrierInfoMap sync.Map
}

// NewManager creates a new Manager.
func NewManager(gcServiceID string, pdClient pd.Client) Manager {
	return &gcManager{
		gcServiceID: gcServiceID,
		pdClient:    pdClient,
		pdClock:     appcontext.GetService[pdutil.Clock](appcontext.DefaultPDClock),
		gcTTL:       config.GetGlobalServerConfig().GcTTL,
	}
}

func (m *gcManager) TryUpdateServiceGCSafepoint(
	ctx context.Context, checkpointTs common.Ts,
) (bool, error) {
	minServiceGCSafepoint, err := SetServiceGCSafepoint(ctx, m.pdClient, m.gcServiceID, m.gcTTL, checkpointTs)
	if err != nil {
		log.Warn("update service gc safepoint failed", zap.Uint64("checkpointTs", checkpointTs),
			zap.String("serviceID", m.gcServiceID), zap.Error(err))
		return false, errors.WrapError(errors.ErrUpdateServiceSafepointFailed, err)
	}
	failpoint.Inject("InjectActualGCSafePoint", func(val failpoint.Value) {
		minServiceGCSafepoint = uint64(val.(int))
	})

	log.Debug("update gc safe point",
		zap.String("gcServiceID", m.gcServiceID),
		zap.Uint64("checkpointTs", checkpointTs),
		zap.Uint64("minServiceGCSafepoint", minServiceGCSafepoint))

	if minServiceGCSafepoint == checkpointTs {
		log.Info("update gc safe point success, cdc is blocking gc", zap.Uint64("minServiceGCSafepoint", checkpointTs))
	}

	if checkpointTs < minServiceGCSafepoint {
		log.Warn("checkpointTs is smaller than the minimum service gc safepoint",
			zap.Uint64("minServiceGCSafepoint", minServiceGCSafepoint), zap.Uint64("checkpointTs", checkpointTs),
			zap.String("serviceID", m.gcServiceID))
	}

	// if the min checkpoint ts is equal to the current gc safe point, it
	// means that the service gc safe point set by TiCDC is the min service
	// gc safe point
	m.globalGCInfo.Store(&keyspaceGCBarrierInfo{
		lastSafePointTs: minServiceGCSafepoint,
		isTiCDCBlockGC:  minServiceGCSafepoint == checkpointTs,
	})
	minServiceGCSafePointGauge.Set(float64(oracle.ExtractPhysical(minServiceGCSafepoint)))
	cdcGCSafePointGauge.Set(float64(oracle.ExtractPhysical(checkpointTs)))
	return checkpointTs >= minServiceGCSafepoint, nil
}

<<<<<<< HEAD
=======
func (m *gcManager) TryDeleteServiceGCSafepoint(ctx context.Context) error {
	// There are no protected feeds left. A concurrent create must not inherit
	// the old TTL verdict, even if deletion times out or fails.
	m.globalGCInfo.Store(nil)
	if err := UnifyDeleteGcSafepoint(ctx, m.pdClient, 0, m.gcServiceID); err != nil {
		log.Warn("delete service gc safepoint failed",
			zap.String("serviceID", m.gcServiceID),
			zap.Error(err))
		return errors.WrapError(errors.ErrUpdateServiceSafepointFailed, err)
	}

	minServiceGCSafePointGauge.Set(0)
	cdcGCSafePointGauge.Set(0)
	return nil
}

>>>>>>> d5eca774c (coordinator: remove stale Next-Gen keyspace GC protection (#7101))
func (m *gcManager) CheckStaleCheckpointTs(
	keyspaceID uint32, changefeedID common.ChangeFeedID, checkpointTs common.Ts,
) error {
	if kerneltype.IsClassic() {
		return m.checkStaleCheckPointTsGlobal(changefeedID, checkpointTs)
	}
	return m.checkStaleCheckpointTsKeyspace(keyspaceID, changefeedID, checkpointTs)
}

func checkStaleCheckpointTs(
	changefeedID common.ChangeFeedID,
	checkpointTs common.Ts,
	pdClock pdutil.Clock,
	isTiCDCBlockGC bool,
	lastSafePointTs uint64,
	gcTTL int64,
) error {
	gcSafepointUpperBound := checkpointTs - 1
	if isTiCDCBlockGC {
		pdTime := pdClock.CurrentTime()
		if pdTime.Sub(
			oracle.GetTimeFromTS(gcSafepointUpperBound),
		) > time.Duration(gcTTL)*time.Second {
			return errors.ErrGCTTLExceeded.
				GenWithStackByArgs(
					checkpointTs,
					changefeedID,
				)
		}
	} else {
		// if `isTiCDCBlockGC` is false, it means there is another service gc
		// point less than the min checkpoint ts.
		if gcSafepointUpperBound < lastSafePointTs {
			return errors.ErrSnapshotLostByGC.
				GenWithStackByArgs(
					checkpointTs,
					lastSafePointTs,
				)
		}
	}
	return nil
}

func (m *gcManager) checkStaleCheckpointTsKeyspace(keyspaceID uint32, changefeedID common.ChangeFeedID, checkpointTs common.Ts) error {
	barrierInfo := new(keyspaceGCBarrierInfo)
	o, ok := m.keyspaceGCBarrierInfoMap.Load(keyspaceID)
	if ok {
		barrierInfo = o.(*keyspaceGCBarrierInfo)
	}

	return checkStaleCheckpointTs(changefeedID, checkpointTs, m.pdClock, barrierInfo.isTiCDCBlockGC, barrierInfo.lastSafePointTs, m.gcTTL)
}

func (m *gcManager) checkStaleCheckPointTsGlobal(changefeedID common.ChangeFeedID, checkpointTs common.Ts) error {
	info := m.globalGCInfo.Load()
	if info == nil {
		return nil
	}
	return checkStaleCheckpointTs(changefeedID, checkpointTs, m.pdClock, info.isTiCDCBlockGC, info.lastSafePointTs, m.gcTTL)
}

func (m *gcManager) TryUpdateKeyspaceGCBarrier(ctx context.Context, keyspace common.KeyspaceMeta, checkpointTs common.Ts) (bool, error) {
	_, setBarrierErr := setKeyspaceGCSafepoint(ctx, m.pdClient, keyspace.ID, m.gcServiceID, m.gcTTL, checkpointTs)
	if setBarrierErr != nil && !errors.IsGCBarrierTSBehindTxnSafePointError(setBarrierErr) {
		log.Warn("update keyspace gc barrier failed",
			zap.Uint32("keyspaceID", keyspace.ID), zap.Uint64("checkpointTs", checkpointTs),
			zap.String("serviceID", m.gcServiceID), zap.Error(setBarrierErr))
		return false, errors.WrapError(errors.ErrUpdateGCBarrierFailed, setBarrierErr)
	}
	minGCBarrier, err := UnifyGetServiceGCSafepoint(ctx, m.pdClient, keyspace.ID, m.gcServiceID)
	if err != nil {
		log.Warn("failed to read keyspace gc state after barrier update", zap.Uint32("keyspaceID", keyspace.ID), zap.Error(err))
		return false, err
	}

	failpoint.Inject("InjectActualGCSafePoint", func(val failpoint.Value) {
		minGCBarrier = uint64(val.(int))
	})

	if setBarrierErr != nil {
		log.Warn("update keyspace gc barrier failed, checkpointTs smaller than the minimum gc barrier",
			zap.Uint32("keyspaceID", keyspace.ID),
			zap.Uint64("checkpointTs", checkpointTs),
			zap.Uint64("minGCBarrier", minGCBarrier),
			zap.String("serviceID", m.gcServiceID),
			zap.Error(setBarrierErr))
	}
	// if the min checkpoint ts is equal to the current gc barrier ts, it means
	// that the service gc barrier ts set by TiCDC is the min service gc barrier ts
	newBarrierInfo := &keyspaceGCBarrierInfo{
		lastSafePointTs: minGCBarrier,
		isTiCDCBlockGC:  minGCBarrier == checkpointTs,
	}
	m.keyspaceGCBarrierInfoMap.Store(keyspace.ID, newBarrierInfo)
	minGCBarrierGauge.WithLabelValues(keyspace.Name).Set(float64(oracle.ExtractPhysical(minGCBarrier)))
	cdcGCBarrierGauge.WithLabelValues(keyspace.Name).Set(float64(oracle.ExtractPhysical(checkpointTs)))
	return setBarrierErr == nil && minGCBarrier <= checkpointTs, nil
}

func (m *gcManager) DeleteKeyspaceGCBarrier(ctx context.Context, keyspace common.KeyspaceMeta) error {
	// Forget local state even if this batch has no time left for PD.
	m.keyspaceGCBarrierInfoMap.Delete(keyspace.ID)
	minGCBarrierGauge.DeleteLabelValues(keyspace.Name)
	cdcGCBarrierGauge.DeleteLabelValues(keyspace.Name)
	if err := ctx.Err(); err != nil {
		return err
	}
	// Scan one entry starting at the original ID. An empty result or a
	// higher ID means the keyspace was deleted and needs no further retries.
	metas, err := m.pdClient.GetAllKeyspaces(ctx, keyspace.ID, 1)
	if err != nil {
		return errors.WrapError(errors.ErrDeleteServiceSafepointFailed, err)
	}
	if len(metas) == 0 || metas[0].GetId() != keyspace.ID {
		return nil
	}
	// Unified GC shares the coordinator service ID across keyspaces.
	if !pd.IsKeyspaceUsingKeyspaceLevelGC(metas[0]) {
		return nil
	}
	if err := UnifyDeleteGcSafepoint(ctx, m.pdClient, keyspace.ID, m.gcServiceID); err != nil {
		return errors.WrapError(errors.ErrDeleteServiceSafepointFailed, err)
	}
	return nil
}
