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
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

const (
	// When errors occurred, and we need to do backoff, we start an exponential backoff
	// with an interval from 10s to 30min (10s, 20s, 40s, 80s, 160s, 320s,
	//	 600s, 600s, ...).
	// To avoid thunderherd, a random factor is also added.
	defaultBackoffInitInterval        = 10 * time.Second
	defaultBackoffMaxInterval         = 10 * time.Minute
	defaultBackoffRandomizationFactor = 0.1
	defaultBackoffMultiplier          = 2.0
)

// Backoff manages the backoff of a changefeed
// when an error occurs, the Backoff is responsible for controlling the retry of the changefeed
type Backoff struct {
	id common.ChangeFeedID

	// isRestarting is true when the changefeed meet an error and is in the process of restarting,
	// it will be set to false in the operator.AddMaintainerOperator PostFinish callback
	isRestarting *atomic.Bool
	// failed is true when the changefeed is not need to retry,
	// it will be set to true when the backoff is stopped and will be reset when resume the changefeed
	failed *atomic.Bool

	// retrying is true when the changefeed is in the process of retrying
	retrying *atomic.Bool
	// nextRetryTime is the time of the next retry, when scheduling the changefeed, it will be checked
	nextRetryTime *atomic.Time

	// backoffInterval is the interval for restarting a changefeed in 'error' state
	backoffInterval time.Duration
	// errBackoff an exponential backoff for restarting a changefeed
	errBackoff *backoff.ExponentialBackOff

	// checkpointTs is the last reported checkpointTs of the changefeed
	checkpointTs uint64

	// After a storage failure, track when error-free checkpoint progress resumed.
	storageRecoveryPending bool
	progressResumedAt      time.Time

	changefeedErrorStuckDuration time.Duration
}

// NewBackoff creates Backoff and initialize the exponential backoff
func NewBackoff(
	id common.ChangeFeedID,
	changefeedErrorStuckDuration time.Duration,
	checkpointTs uint64,
) *Backoff {
	m := &Backoff{
		id:                           id,
		errBackoff:                   backoff.NewExponentialBackOff(),
		changefeedErrorStuckDuration: changefeedErrorStuckDuration,
		isRestarting:                 atomic.NewBool(false),
		failed:                       atomic.NewBool(false),
		retrying:                     atomic.NewBool(false),
		nextRetryTime:                atomic.NewTime(time.Time{}),
		checkpointTs:                 checkpointTs,
	}
	m.errBackoff.InitialInterval = defaultBackoffInitInterval
	m.errBackoff.MaxInterval = defaultBackoffMaxInterval
	m.errBackoff.Multiplier = defaultBackoffMultiplier
	m.errBackoff.RandomizationFactor = defaultBackoffRandomizationFactor
	// backoff will stop once the defaultBackoffMaxElapsedTime has elapsed.
	m.errBackoff.MaxElapsedTime = changefeedErrorStuckDuration
	m.resetErrRetry()
	return m
}

func (m *Backoff) ShouldRun() bool {
	// changefeed should not retry before m.nextRetryTime.
	return !m.failed.Load() && time.Since(m.nextRetryTime.Load()) > 0
}

func (m *Backoff) shouldFailWhenRetry() bool {
	// NextBackOff() will return -1 once the MaxElapsedTime has elapsed,
	// set the changefeed to failed state.
	return m.backoffInterval == m.errBackoff.Stop
}

// resetErrRetry reset the error retry related fields
func (m *Backoff) resetErrRetry() {
	m.errBackoff.Reset()
	m.nextRetryTime.Store(time.Time{})
	m.failed.Store(false)
	m.retrying.Store(false)
	m.storageRecoveryPending = false
	m.progressResumedAt = time.Time{}
}

func (m *Backoff) checkFailedStatus(status *heartbeatpb.MaintainerStatus) (bool, config.FeedState, *heartbeatpb.RunningError) {
	if m.failed.Load() {
		return false, config.StateFailed, nil
	}

	if err := findFastFailError(status.Err); err != nil {
		if m.checkpointTs < status.CheckpointTs {
			m.checkpointTs = status.CheckpointTs
		}
		log.Error("changefeed maintainer report a fast fail error",
			zap.Stringer("changefeed", m.id),
			zap.Uint64("checkpointTs", m.checkpointTs),
			zap.String("node", err.Node),
			zap.String("code", err.Code),
			zap.String("state", string(config.StateFailed)),
			zap.Any("error", err))
		m.failed.Store(true)
		return true, config.StateFailed, err
	}

	return false, config.StateNormal, nil
}

// CheckStatus checks the current status of a changefeed and determines its state transition.
// It takes a MaintainerStatus which contains the current checkpoint timestamp and any errors.
// Returns:
//   - bool: whether the state has changed and needs to be updated
//   - config.FeedState: the new state of the changefeed (Normal, Warning, or Failed)
//   - *heartbeatpb.RunningError: any error that occurred during processing
//
// The method handles several cases:
//  1. If the changefeed is marked as failed, returns Failed state
//  2. If a fast-fail error is reported, returns Failed state
//  3. Checkpoint progress resets retries once any disk-full warning has cleared.
//  4. Disk exhaustion or other errors without progress initiate retries.
func (m *Backoff) CheckStatus(status *heartbeatpb.MaintainerStatus) (bool, config.FeedState, *heartbeatpb.RunningError) {
	if changed, state, err := m.checkFailedStatus(status); state == config.StateFailed {
		return changed, state, err
	}

	advanced := m.checkpointTs < status.CheckpointTs
	if advanced {
		m.checkpointTs = status.CheckpointTs
	}
	storageFailure := m.storageRecoveryPending || findDiskFullError(status.Err) != nil
	if storageFailure && len(status.Err) == 0 {
		// Buffered events can advance the checkpoint between reports. Start
		// observing progress after restart, excluding time spent in backoff.
		if !advanced {
			return false, config.StateWarning, nil
		}
		now := m.errBackoff.Clock.Now()
		if m.progressResumedAt.IsZero() {
			m.progressResumedAt = now
		}
		if now.Sub(m.progressResumedAt) < 2*common.DiskFullReportInterval {
			return false, config.StateWarning, nil
		}
	}

	if advanced && (!storageFailure || len(status.Err) == 0) {
		if m.retrying.Load() {
			// the checkpointTs is advanced, we should reset the error retry、
			log.Info("changefeed is recovered from warning state,"+
				"its checkpointTs is greater than lastRetryCheckpointTs,"+
				"it will be changed to normal state",
				zap.String("keyspace", m.id.Keyspace()),
				zap.String("changefeed", m.id.Name()),
				zap.Uint64("checkpointTs", status.CheckpointTs))
			// reset the retry backoff
			m.resetErrRetry()
			return true, config.StateNormal, nil
		}
		return false, config.StateNormal, nil
	}

	if len(status.Err) > 0 {
		failed, err := m.HandleError(status.Err)
		if m.isRestarting.Load() {
			// FIXME: What does ignore the error mean?
			log.Info("changefeed is already in restarting progress, ignore the error",
				zap.String("changefeed", m.id.Name()),
				zap.Any("err", err.Message),
			)
		}

		log.Error("changefeed maintainer report an error",
			zap.Stringer("changefeed", m.id),
			zap.Uint64("checkpointTs", m.checkpointTs),
			zap.String("node", err.Node),
			zap.String("code", err.Code),
			zap.String("state", string(config.StateWarning)),
			zap.Any("error", err))

		// set the changefeed state to warning and waiting start the changefeed
		m.isRestarting.Store(true)
		if failed {
			m.failed.Store(true)
			return true, config.StateFailed, err
		}
		return true, config.StateWarning, err
	}

	return false, config.StateNormal, nil
}

func (m *Backoff) StartFinished() {
	m.isRestarting.Store(false)
}

// ShouldFailChangefeed return true if a running error contains a changefeed not retry error.
func ShouldFailChangefeed(e *heartbeatpb.RunningError) bool {
	if e == nil {
		return false
	}
	return errors.ShouldFailChangefeed(errors.New(e.Message + e.Code))
}

func (m *Backoff) HandleError(errs []*heartbeatpb.RunningError) (bool, *heartbeatpb.RunningError) {
	if err := findFastFailError(errs); err != nil {
		return true, err
	}

	if !m.retrying.Load() {
		// errBackoff may be stopped, reset it before the first retry.
		m.resetErrRetry()
		m.retrying.Store(true)
	}
	selected := errs[len(errs)-1]
	if diskErr := findDiskFullError(errs); diskErr != nil {
		selected = diskErr
		m.storageRecoveryPending = true
	}
	m.progressResumedAt = time.Time{}
	// set the next retry time
	m.backoffInterval = m.errBackoff.NextBackOff()
	m.nextRetryTime.Store(time.Now().Add(m.backoffInterval))

	// check if we exceed the maxElapsedTime
	if m.shouldFailWhenRetry() {
		log.Error("The changefeed won't be restarted as it has been experiencing failures for "+
			"an extended duration",
			zap.Duration("maxElapsedTime", m.errBackoff.MaxElapsedTime),
			zap.Stringer("changefeed", m.id),
			zap.Uint64("checkpointTs", m.checkpointTs),
			zap.Time("nextRetryTime", m.nextRetryTime.Load()),
		)
		return true, selected
	}
	// if any error is occurred , we should set the changefeed state to warning and stop the changefeed
	log.Warn("changefeed meets an error, will be stopped",
		zap.Stringer("changefeed", m.id),
		zap.Uint64("checkpointTs", m.checkpointTs),
		zap.Time("nextRetryTime", m.nextRetryTime.Load()),
		zap.Any("error", errs))
	return false, selected
}

// Prefer a stable capture address regardless of the order of heartbeat errors.
func findDiskFullError(errs []*heartbeatpb.RunningError) *heartbeatpb.RunningError {
	var selected *heartbeatpb.RunningError
	for _, err := range errs {
		if common.IsDiskFullError(err) && (selected == nil || err.Node < selected.Node) {
			selected = err
		}
	}
	return selected
}

func findFastFailError(errs []*heartbeatpb.RunningError) *heartbeatpb.RunningError {
	for _, err := range errs {
		if err == nil {
			continue
		}
		if errors.IsChangefeedGCFastFailErrorCode(errors.RFCErrorCode(err.Code)) ||
			ShouldFailChangefeed(err) {
			return err
		}
	}
	return nil
}
