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
	"math"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/retry"
	pd "github.com/tikv/pd/client"
	pdgc "github.com/tikv/pd/client/clients/gc"
	"go.uber.org/zap"
)

const (
	// EnsureGCServiceCreating is a tag of GC service id for changefeed creation
	EnsureGCServiceCreating = "-creating-"
	// EnsureGCServiceResuming is a tag of GC service id for changefeed resumption
	EnsureGCServiceResuming = "-resuming-"
	// EnsureGCServiceInitializing is a tag of GC service id for changefeed initialization
	EnsureGCServiceInitializing = "-initializing-"
	// ChangefeedResumeGCTTL is the TTL of temporary resume protection, in seconds.
	ChangefeedResumeGCTTL = 60 * 60
)

// EnsureChangefeedStartTsSafety checks if the startTs less than the minimum of
// service GC safepoint and this function will update the service GC to startTs
func EnsureChangefeedStartTsSafety(
	ctx context.Context, pdCli pd.Client,
	gcServiceIDPrefix string,
	keyspaceID uint32,
	changefeedID common.ChangeFeedID,
	TTL int64, startTs uint64,
) error {
	return EnsureChangefeedStartTsSafetyWithServiceID(ctx, pdCli, ChangefeedGCServiceID(gcServiceIDPrefix, changefeedID), keyspaceID, TTL, startTs)
}

// ChangefeedGCServiceID returns the service ID for a changefeed using the given prefix.
func ChangefeedGCServiceID(prefix string, id common.ChangeFeedID) string {
	return prefix + id.Keyspace() + "_" + id.Name()
}

// EnsureChangefeedStartTsSafetyWithServiceID installs protection under the supplied service ID.
func EnsureChangefeedStartTsSafetyWithServiceID(ctx context.Context, pdCli pd.Client, gcServiceID string, keyspaceID uint32, ttl int64, startTs uint64) error {
	if kerneltype.IsClassic() {
		return ensureChangefeedStartTsSafetyClassic(ctx, pdCli, gcServiceID, ttl, startTs)
	}
	return ensureChangefeedStartTsSafetyNextGen(ctx, pdCli, gcServiceID, keyspaceID, ttl, startTs)
}

func ensureChangefeedStartTsSafetyClassic(ctx context.Context, pdCli GCServiceClient, gcServiceID string, ttl int64, startTs uint64) error {
	// set gc safepoint for the changefeed gc service
	minServiceGCTs, err := SetServiceGCSafepoint(ctx, pdCli, gcServiceID, ttl, startTs)
	if err != nil {
		return errors.Trace(err)
	}
	log.Info("set gc safepoint for changefeed",
		zap.String("gcServiceID", gcServiceID),
		zap.Uint64("expectedGCSafepoint", startTs),
		zap.Uint64("actualGCSafepoint", minServiceGCTs),
		zap.Int64("ttl", ttl))

	// startTs should be greater than or equal to minServiceGCTs + 1, otherwise gcManager
	// would return a ErrSnapshotLostByGC even though the changefeed would appear to be successfully
	// created/resumed. See issue https://github.com/pingcap/tiflow/issues/6350 for more detail.
	if startTs > 0 && startTs < minServiceGCTs+1 {
		return errors.ErrStartTsBeforeGC.GenWithStackByArgs(startTs, minServiceGCTs)
	}
	return nil
}

func ensureChangefeedStartTsSafetyNextGen(ctx context.Context, pdCli pd.Client, gcServiceID string, keyspaceID uint32, ttl int64, startTs uint64) error {
	legacy := useLegacySafePointInNextGen()
	barrierTS := startTs
	if !legacy && startTs > 0 {
		// PD accepts a barrier equal to its txn safepoint. The snapshot we
		// need to protect is at startTs - 1.
		barrierTS = startTs - 1
	}
	minServiceGCTs, err := setKeyspaceGCSafepoint(ctx, pdCli, keyspaceID, gcServiceID, ttl, barrierTS)
	if err != nil {
		if !legacy && errors.IsGCBarrierTSBehindTxnSafePointError(err) {
			if txnSafePoint, getErr := getKeyspaceGCSafepoint(ctx, pdCli, keyspaceID); getErr == nil {
				minServiceGCTs = txnSafePoint
			}
		}
		return errors.ErrStartTsBeforeGC.GenWithStackByArgs(startTs, minServiceGCTs)
	}
	// When legacy safepoint is enabled in next-gen, the logic should follow
	// the classic architecture.
	if legacy {
		if startTs > 0 && startTs < minServiceGCTs+1 {
			return errors.ErrStartTsBeforeGC.GenWithStackByArgs(startTs, minServiceGCTs)
		}
	}
	return nil
}

// UndoEnsureChangefeedStartTsSafety cleans the service GC safepoint of a changefeed
// if something goes wrong after successfully calling EnsureChangefeedStartTsSafety().
func UndoEnsureChangefeedStartTsSafety(
	ctx context.Context, pdCli GCServiceClient,
	keyspaceID uint32,
	gcServiceIDPrefix string,
	changefeedID common.ChangeFeedID,
) error {
	gcServiceID := ChangefeedGCServiceID(gcServiceIDPrefix, changefeedID)
	log.Info("undo ensure changefeed start ts safety", zap.String("gcServiceID", gcServiceID))
	err := UnifyDeleteGcSafepoint(ctx, pdCli, keyspaceID, gcServiceID)
	if err != nil {
		return errors.Trace(err)
	}

	return nil
}

// PD leader switch may happen, so just gcServiceMaxRetries it.
// The default PD election timeout is 3 seconds. Triple the timeout as
// retry time to make sure PD leader can be elected during retry.
const (
	gcServiceBackoffDelay = 1000 // 1s
	gcServiceMaxRetries   = 9
)

// SetServiceGCSafepoint set a service safepoint to PD.
func SetServiceGCSafepoint(
	ctx context.Context, pdCli GCServiceClient, serviceID string, TTL int64, safePoint uint64,
) (minServiceGCTs uint64, err error) {
	err = retry.Do(ctx,
		func() error {
			var err1 error
			minServiceGCTs, err1 = pdCli.UpdateServiceGCSafePoint(ctx, serviceID, TTL, safePoint)
			if err1 != nil {
				log.Warn("Set GC safepoint failed, retry later", zap.Error(err1))
			}
			return err1
		},
		retry.WithBackoffBaseDelay(gcServiceBackoffDelay),
		retry.WithMaxTries(gcServiceMaxRetries),
		retry.WithIsRetryableErr(errors.IsRetryableError))
	return minServiceGCTs, err
}

func setServiceGCSafepointV2(
	ctx context.Context,
	pdCli pdgc.LegacyClientV2,
	keyspaceID uint32,
	serviceID string,
	ttl int64,
	safePoint uint64,
) (minServiceGCTs uint64, err error) {
	err = retry.Do(ctx,
		func() error {
			var err1 error
			minServiceGCTs, err1 = pdCli.SetServiceSafePointV2(ctx, keyspaceID, serviceID, ttl, safePoint)
			if err1 != nil {
				log.Warn("Set service GC safepoint v2 failed, retry later",
					zap.Uint32("keyspaceID", keyspaceID),
					zap.String("serviceID", serviceID),
					zap.Error(err1))
			}
			return err1
		},
		retry.WithBackoffBaseDelay(gcServiceBackoffDelay),
		retry.WithMaxTries(gcServiceMaxRetries),
		retry.WithIsRetryableErr(errors.IsRetryableError))
	return minServiceGCTs, err
}

func getMinServiceGCSafepointV2(
	ctx context.Context,
	pdCli pdgc.LegacyClientV2,
	keyspaceID uint32,
) (minServiceGCTs uint64, err error) {
	err = retry.Do(ctx,
		func() error {
			var err1 error
			minServiceGCTs, err1 = pdCli.GetMinServiceSafePointV2(ctx, keyspaceID)
			if err1 != nil {
				log.Warn("Get minimum service GC safepoint v2 failed, retry later",
					zap.Uint32("keyspaceID", keyspaceID),
					zap.Error(err1))
			}
			return err1
		},
		retry.WithBackoffBaseDelay(gcServiceBackoffDelay),
		retry.WithMaxTries(gcServiceMaxRetries),
		retry.WithIsRetryableErr(errors.IsRetryableError))
	return minServiceGCTs, err
}

func deleteServiceGCSafepointV2(
	ctx context.Context,
	pdCli pdgc.LegacyClientV2,
	keyspaceID uint32,
	serviceID string,
) error {
	return retry.Do(ctx,
		func() error {
			_, err := pdCli.DeleteServiceSafePointV2(ctx, keyspaceID, serviceID)
			if err != nil {
				log.Warn("Delete service GC safepoint v2 failed, retry later",
					zap.Uint32("keyspaceID", keyspaceID),
					zap.String("serviceID", serviceID),
					zap.Error(err))
			}
			return err
		},
		retry.WithBackoffBaseDelay(gcServiceBackoffDelay),
		retry.WithMaxTries(gcServiceMaxRetries),
		retry.WithIsRetryableErr(errors.IsRetryableError))
}

func setKeyspaceGCSafepoint(
	ctx context.Context,
	pdCli pd.Client,
	keyspaceID uint32,
	serviceID string,
	ttl int64,
	safePoint uint64,
) (uint64, error) {
	if useLegacySafePointInNextGen() {
		if legacyCli, ok := pdCli.(pdgc.LegacyClientV2); ok {
			return setServiceGCSafepointV2(ctx, legacyCli, keyspaceID, serviceID, ttl, safePoint)
		}
		return 0, errors.ErrUpdateServiceSafepointFailed.GenWithStackByArgs("not support LegacyClientV2")
	}

	gcCli := pdCli.GetGCStatesClient(keyspaceID)
	return SetGCBarrier(ctx, gcCli, serviceID, safePoint, time.Duration(ttl)*time.Second)
}

func getKeyspaceGCSafepoint(
	ctx context.Context,
	pdCli GCServiceClient,
	keyspaceID uint32,
) (uint64, error) {
	if useLegacySafePointInNextGen() {
		if legacyCli, ok := pdCli.(pdgc.LegacyClientV2); ok {
			return getMinServiceGCSafepointV2(ctx, legacyCli, keyspaceID)
		}
		return 0, errors.ErrGetServiceSafepointFailed.GenWithStackByArgs("not support LegacyClientV2")
	}

	gcCli := pdCli.GetGCStatesClient(keyspaceID)
	gcState, err := getGCState(ctx, gcCli)
	if err == nil {
		return gcState.TxnSafePoint, nil
	}
	return 0, err
}

func deleteKeyspaceGCSafepoint(
	ctx context.Context,
	pdCli GCServiceClient,
	keyspaceID uint32,
	serviceID string,
) error {
	if useLegacySafePointInNextGen() {
		if legacyCli, ok := pdCli.(pdgc.LegacyClientV2); ok {
			return deleteServiceGCSafepointV2(ctx, legacyCli, keyspaceID, serviceID)
		}
		return errors.ErrDeleteServiceSafepointFailed.GenWithStackByArgs("not support LegacyClientV2")
	}

	gcCli := pdCli.GetGCStatesClient(keyspaceID)
	_, err := DeleteGCBarrier(ctx, gcCli, serviceID)
	return err
}

// UnifyGetServiceGCSafepoint returns a service gc safepoint on classic mode or
// a gc barrier on next-gen mode
func UnifyGetServiceGCSafepoint(ctx context.Context, pdCli GCServiceClient, keyspaceID uint32, serviceID string) (uint64, error) {
	if kerneltype.IsClassic() {
		return SetServiceGCSafepoint(ctx, pdCli, serviceID, 0, 0)
	}

	minSafePoint, err := getKeyspaceGCSafepoint(ctx, pdCli, keyspaceID)
	if err != nil {
		return 0, errors.WrapError(errors.ErrGetGCBarrierFailed, err)
	}
	return minSafePoint, nil
}

// removeServiceGCSafepoint removes a service safepoint from PD.
func removeServiceGCSafepoint(ctx context.Context, pdCli GCServiceClient, serviceID string) error {
	// Set TTL to 0 second to delete the service safe point.
	TTL := 0
	return retry.Do(ctx,
		func() error {
			_, err := pdCli.UpdateServiceGCSafePoint(ctx, serviceID, int64(TTL), math.MaxUint64)
			if err != nil {
				log.Warn("Remove GC safepoint failed, retry later", zap.Error(err))
			}
			return err
		},
		retry.WithBackoffBaseDelay(gcServiceBackoffDelay), // 1s
		retry.WithMaxTries(gcServiceMaxRetries),
		retry.WithIsRetryableErr(errors.IsRetryableError))
}

// SetGCBarrier Set a GC Barrier of a keyspace
func SetGCBarrier(ctx context.Context, gcCli pdgc.GCStatesClient, serviceID string, ts uint64, ttl time.Duration) (barrierTS uint64, err error) {
	err = retry.Do(ctx, func() error {
		barrierInfo, err1 := gcCli.SetGCBarrier(ctx, serviceID, ts, ttl)
		if err1 != nil {
			log.Warn("Set GC barrier failed, retry later", zap.Any("barrierInfo", barrierInfo), zap.Error(err1))
			return err1
		}
		barrierTS = barrierInfo.BarrierTS
		return nil
	}, retry.WithBackoffBaseDelay(gcServiceBackoffDelay),
		retry.WithMaxTries(gcServiceMaxRetries),
		retry.WithIsRetryableErr(errors.IsRetryableError))
	return barrierTS, err
}

func getGCState(ctx context.Context, gcCli pdgc.GCStatesClient) (pdgc.GCState, error) {
	return gcCli.GetGCState(ctx)
}

// DeleteGCBarrier Delete a GC barrier of a keyspace
func DeleteGCBarrier(ctx context.Context, gcCli pdgc.GCStatesClient, serviceID string) (barrierInfo *pdgc.GCBarrierInfo, err error) {
	err = retry.Do(ctx, func() error {
		info, err1 := gcCli.DeleteGCBarrier(ctx, serviceID)
		if err1 != nil {
			log.Warn("Delete GC barrier failed, retry later", zap.String("serviceID", serviceID))
			return err1
		}
		barrierInfo = info
		return nil
	}, retry.WithBackoffBaseDelay(gcServiceBackoffDelay),
		retry.WithMaxTries(gcServiceMaxRetries),
		retry.WithIsRetryableErr(errors.IsRetryableError))
	return barrierInfo, err
}

// UnifyDeleteGcSafepoint delete a gc safepoint on classic mode or delete a gc
// barrier on next-gen mode
func UnifyDeleteGcSafepoint(ctx context.Context, pdCli GCServiceClient, keyspaceID uint32, serviceID string) error {
	if kerneltype.IsClassic() {
		return removeServiceGCSafepoint(ctx, pdCli, serviceID)
	}
	return deleteKeyspaceGCSafepoint(ctx, pdCli, keyspaceID, serviceID)
}

// DeleteCoordinatorGCSafepoint removes the coordinator's protection for a
// logical keyspace. It is used by the manual GC cleanup commands.
func DeleteCoordinatorGCSafepoint(ctx context.Context, pdClient GCServiceClient, keyspaceID uint32, serviceID string) error {
	if kerneltype.IsClassic() {
		return UnifyDeleteGcSafepoint(ctx, pdClient, keyspaceID, serviceID)
	}
	scopeID, err := resolveKeyspaceGCScope(ctx, pdClient, keyspaceID)
	if err != nil {
		return err
	}
	return deleteKeyspaceGCSafepoint(ctx, pdClient, scopeID, coordinatorGCBarrierID(serviceID, scopeID))
}

func useLegacySafePointInNextGen() bool {
	return !kerneltype.IsClassic() && config.GetGlobalServerConfig().EnableLegacySafePoint
}
