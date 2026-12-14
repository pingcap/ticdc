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
	"strconv"
	"sync"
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
	pdgc "github.com/tikv/pd/client/clients/gc"
	"github.com/tikv/pd/client/constants"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Manager is an interface for gc manager
type Manager interface {
	// TryUpdateServiceGCSafepoint tries to update TiCDC service GC safepoint.
	TryUpdateServiceGCSafepoint(ctx context.Context, checkpointTs common.Ts) (bool, error)
	// TryDeleteServiceGCSafepoint removes the TiCDC service GC safepoint when no changefeed needs it.
	TryDeleteServiceGCSafepoint(ctx context.Context) error
	CheckStaleCheckpointTs(keyspaceID uint32, changefeedID common.ChangeFeedID, checkpointTs common.Ts) error
	// ResolveKeyspaceGCScope returns the PD keyspace ID that owns the GC state.
	ResolveKeyspaceGCScope(ctx context.Context, keyspaceID uint32) (uint32, error)
	// TryUpdateKeyspaceGCBarrier reports whether PD installed protection for the scope.
	TryUpdateKeyspaceGCBarrier(ctx context.Context, scopeID uint32, keyspaces []common.KeyspaceMeta, checkpointTs common.Ts) (bool, error)
	// RenewSharedGCBarrier extends the TTL of the existing shared barrier.
	RenewSharedGCBarrier(ctx context.Context) error
	// DeleteKeyspaceGCBarrier deletes the barrier in an unused PD GC scope.
	DeleteKeyspaceGCBarrier(ctx context.Context, scopeID uint32, keyspaces []common.KeyspaceMeta) error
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

	lastSafePointTs atomic.Uint64
	isTiCDCBlockGC  atomic.Bool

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
	m.isTiCDCBlockGC.Store(minServiceGCSafepoint == checkpointTs)
	m.lastSafePointTs.Store(minServiceGCSafepoint)
	minServiceGCSafePointGauge.Set(float64(oracle.ExtractPhysical(minServiceGCSafepoint)))
	cdcGCSafePointGauge.Set(float64(oracle.ExtractPhysical(checkpointTs)))
	return checkpointTs >= minServiceGCSafepoint, nil
}

func (m *gcManager) TryDeleteServiceGCSafepoint(ctx context.Context) error {
	if err := UnifyDeleteGcSafepoint(ctx, m.pdClient, 0, m.gcServiceID); err != nil {
		log.Warn("delete service gc safepoint failed",
			zap.String("serviceID", m.gcServiceID),
			zap.Error(err))
		return errors.WrapError(errors.ErrUpdateServiceSafepointFailed, err)
	}

	// Clear the cached GC state right away so a later changefeed does not inherit
	// stale "TiCDC is still blocking GC" state after the service safepoint is gone.
	m.isTiCDCBlockGC.Store(false)
	m.lastSafePointTs.Store(0)
	minServiceGCSafePointGauge.Set(0)
	cdcGCSafePointGauge.Set(0)
	return nil
}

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
	return checkStaleCheckpointTs(changefeedID, checkpointTs, m.pdClock, m.isTiCDCBlockGC.Load(), m.lastSafePointTs.Load(), m.gcTTL)
}

func (m *gcManager) ResolveKeyspaceGCScope(ctx context.Context, keyspaceID uint32) (uint32, error) {
	return resolveKeyspaceGCScope(ctx, m.pdClient, keyspaceID)
}

func resolveKeyspaceGCScope(ctx context.Context, pdClient GCServiceClient, keyspaceID uint32) (uint32, error) {
	state, err := pdClient.GetGCStatesClient(keyspaceID).GetGCState(ctx)
	if err == nil {
		return state.KeyspaceID, nil
	}
	// Older PD servers implement service safepoint v2 per keyspace without
	// the GC state API or GC scope redirection.
	if useLegacySafePointInNextGen() && status.Code(err) == codes.Unimplemented {
		return keyspaceID, nil
	}
	return 0, errors.WrapError(errors.ErrGetGCBarrierFailed, err)
}

// coordinatorGCBarrierID binds an independent barrier to its intended scope.
// PD may redirect an RPC to the shared scope if the keyspace configuration changes.
func coordinatorGCBarrierID(serviceID string, scopeID uint32) string {
	if scopeID == constants.NullKeyspaceID {
		return serviceID
	}
	return serviceID + "-keyspace-" + strconv.FormatUint(uint64(scopeID), 10)
}

func (m *gcManager) TryUpdateKeyspaceGCBarrier(ctx context.Context, scopeID uint32, keyspaces []common.KeyspaceMeta, checkpointTs common.Ts) (bool, error) {
	barrierID := coordinatorGCBarrierID(m.gcServiceID, scopeID)
	_, setBarrierErr := setKeyspaceGCSafepoint(ctx, m.pdClient, scopeID, barrierID, m.gcTTL, checkpointTs)
	if setBarrierErr != nil && !errors.IsGCBarrierTSBehindTxnSafePointError(setBarrierErr) {
		log.Warn("update keyspace gc barrier failed",
			zap.Uint32("keyspaceID", scopeID), zap.Uint64("checkpointTs", checkpointTs),
			zap.String("serviceID", barrierID), zap.Error(setBarrierErr))
		return false, errors.WrapError(errors.ErrUpdateGCBarrierFailed, setBarrierErr)
	}
	minGCBarrier, err := UnifyGetServiceGCSafepoint(ctx, m.pdClient, scopeID, barrierID)
	if err != nil {
		log.Warn("failed to read keyspace gc state after barrier update", zap.Uint32("keyspaceID", scopeID), zap.Error(err))
		return false, err
	}

	failpoint.Inject("InjectActualGCSafePoint", func(val failpoint.Value) {
		minGCBarrier = uint64(val.(int))
	})

	if setBarrierErr != nil {
		log.Warn("update keyspace gc barrier failed, checkpointTs smaller than the minimum gc barrier",
			zap.Uint32("keyspaceID", scopeID),
			zap.Uint64("checkpointTs", checkpointTs),
			zap.Uint64("minGCBarrier", minGCBarrier),
			zap.String("serviceID", barrierID),
			zap.Error(setBarrierErr))
	}
	// if the min checkpoint ts is equal to the current gc barrier ts, it means
	// that the service gc barrier ts set by TiCDC is the min service gc barrier ts
	newBarrierInfo := &keyspaceGCBarrierInfo{
		lastSafePointTs: minGCBarrier,
		isTiCDCBlockGC:  minGCBarrier == checkpointTs,
	}
	for _, keyspace := range keyspaces {
		m.keyspaceGCBarrierInfoMap.Store(keyspace.ID, newBarrierInfo)
		minGCBarrierGauge.WithLabelValues(keyspace.Name).Set(float64(oracle.ExtractPhysical(minGCBarrier)))
		cdcGCBarrierGauge.WithLabelValues(keyspace.Name).Set(float64(oracle.ExtractPhysical(checkpointTs)))
	}
	return setBarrierErr == nil && minGCBarrier <= checkpointTs, nil
}

func (m *gcManager) RenewSharedGCBarrier(ctx context.Context) error {
	scopeID := constants.NullKeyspaceID
	// Read the confirmed timestamp from PD so this also works after an owner change.
	state, err := m.pdClient.GetGCStatesClient(scopeID).GetGCState(ctx, pdgc.ExcludeGCBarriers(false))
	if err != nil {
		if useLegacySafePointInNextGen() && status.Code(err) == codes.Unimplemented {
			// Older PD has no shared scope or GC state API.
			return nil
		}
		return errors.WrapError(errors.ErrGetGCBarrierFailed, err)
	}
	barriers, err := state.GetGCBarriers()
	if err != nil {
		return errors.WrapError(errors.ErrGetGCBarrierFailed, err)
	}
	for _, barrier := range barriers {
		if barrier.BarrierID == m.gcServiceID {
			_, err = setKeyspaceGCSafepoint(ctx, m.pdClient, scopeID, m.gcServiceID, m.gcTTL, barrier.BarrierTS)
			return errors.WrapError(errors.ErrUpdateGCBarrierFailed, err)
		}
	}
	return nil
}

func (m *gcManager) DeleteKeyspaceGCBarrier(ctx context.Context, scopeID uint32, keyspaces []common.KeyspaceMeta) error {
	if err := UnifyDeleteGcSafepoint(ctx, m.pdClient, scopeID, coordinatorGCBarrierID(m.gcServiceID, scopeID)); err != nil {
		return errors.WrapError(errors.ErrDeleteServiceSafepointFailed, err)
	}
	for _, keyspace := range keyspaces {
		m.keyspaceGCBarrierInfoMap.Delete(keyspace.ID)
		minGCBarrierGauge.DeleteLabelValues(keyspace.Name)
		cdcGCBarrierGauge.DeleteLabelValues(keyspace.Name)
	}
	return nil
}
