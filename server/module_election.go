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

package server

import (
	"context"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/coordinator"
	"github.com/pingcap/ticdc/coordinator/changefeed"
	logcoordinator "github.com/pingcap/ticdc/logservice/coordinator"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/etcd"
	"github.com/pingcap/ticdc/pkg/liveness"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.etcd.io/etcd/server/v3/mvcc"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"
)

type elector struct {
	// election used for coordinator
	election *concurrency.Election
	// election used for log coordinator
	logElection                     *concurrency.Election
	coordinatorMaxTaskConcurrency   int
	coordinatorCheckBalanceInterval time.Duration
	svr                             *server
}

const logCoordinatorLivenessCheckInterval = 200 * time.Millisecond

// NewElector creates the coordinator elector with scheduler settings captured from server startup config.
func NewElector(server *server, schedulerCfg *config.SchedulerConfig) common.SubModule {
	election := concurrency.NewElection(server.session,
		etcd.CaptureOwnerKey(server.EtcdClient.GetClusterID()))
	logElection := concurrency.NewElection(server.session,
		etcd.LogCoordinatorKey(server.EtcdClient.GetClusterID()))
	maxTaskConcurrency, checkBalanceInterval := coordinatorSchedulerSettings(schedulerCfg)
	return &elector{
		election:                        election,
		logElection:                     logElection,
		coordinatorMaxTaskConcurrency:   maxTaskConcurrency,
		coordinatorCheckBalanceInterval: checkBalanceInterval,
		svr:                             server,
	}
}

func (e *elector) Run(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return e.campaignCoordinator(ctx) })
	g.Go(func() error { return e.campaignLogCoordinator(ctx) })
	return g.Wait()
}

func (e *elector) Name() string {
	return "elector"
}

func (e *elector) campaignCoordinator(ctx context.Context) error {
	// Limit the frequency of elections to avoid putting too much pressure on the etcd server
	rl := rate.NewLimiter(rate.Every(time.Second), 1 /* burst */)
	nodeID := string(e.svr.info.ID)
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		err := rl.Wait(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return errors.Trace(err)
		}
		// Before campaign check liveness
		currentLiveness := e.svr.liveness.Load()
		if currentLiveness != liveness.CaptureAlive {
			log.Info("do not campaign coordinator because node is not alive",
				zap.String("nodeID", nodeID),
				zap.String("liveness", currentLiveness.String()))
			return nil
		}
		log.Info("start to campaign coordinator", zap.String("nodeID", nodeID))
		// Campaign to be the coordinator, it blocks until it been elected.
		err = e.election.Campaign(ctx, nodeID)

		failpoint.Inject("campaign-compacted-error", func() {
			err = errors.Trace(mvcc.ErrCompacted)
		})

		if err != nil {
			cause := errors.Cause(err)
			if errors.Is(cause, context.Canceled) {
				return nil
			}
			if errors.Is(cause, mvcc.ErrCompacted) || isErrCompacted(cause) {
				log.Warn("campaign coordinator failed due to etcd revision has been compacted, retry later",
					zap.String("nodeID", nodeID), zap.Error(err))
				continue
			}
			log.Warn("campaign coordinator failed", zap.String("nodeID", nodeID), zap.Error(err))
			return errors.ErrCaptureSuicide.GenWithStackByArgs()
		}
		// After campaign check liveness again.
		// It is possible it becomes the coordinator right after receiving SIGTERM,
		// or after entering the draining phase.
		if currentLiveness := e.svr.liveness.Load(); currentLiveness != liveness.CaptureAlive {
			// If the server is not alive, resign actively.
			log.Info("resign coordinator actively, node is not alive",
				zap.String("nodeID", nodeID),
				zap.String("liveness", currentLiveness.String()))
			if resignErr := e.resign(ctx); resignErr != nil {
				log.Warn("resign coordinator actively failed", zap.String("nodeID", nodeID), zap.Error(resignErr))
				return errors.Trace(resignErr)
			}
			return nil
		}

		coordinatorVersion, err := e.svr.EtcdClient.GetOwnerRevision(ctx, config.CaptureID(nodeID))
		if err != nil {
			return errors.Trace(err)
		}

		log.Info("campaign coordinator successfully",
			zap.String("nodeID", nodeID), zap.Int64("coordinatorVersion", coordinatorVersion))

		co, err := coordinator.New(
			e.svr.info,
			e.svr.pdClient,
			changefeed.NewEtcdBackend(e.svr.EtcdClient),
			e.svr.EtcdClient.GetGCServiceID(),
			coordinatorVersion,
			e.coordinatorMaxTaskConcurrency,
			e.coordinatorCheckBalanceInterval,
		)
		if err == nil {
			e.svr.setCoordinator(co)
			err = co.Run(ctx)
			// When coordinator exits, we need to stop it.
			e.svr.coordinator.Stop()
			e.svr.setCoordinator(nil)
		}
		log.Info("coordinator stop", zap.String("nodeID", nodeID),
			zap.Int64("coordinatorVersion", coordinatorVersion), zap.Error(err))

		if !errors.ErrNotOwner.Equal(err) {
			// if coordinator exits, resign the coordinator key,
			// use a new context to prevent the context from being cancelled.
			resignCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if resignErr := e.resign(resignCtx); resignErr != nil {
				if errors.Cause(resignErr) != context.DeadlineExceeded {
					log.Info("coordinator resign failed", zap.String("nodeID", nodeID),
						zap.Error(resignErr), zap.Int64("coordinatorVersion", coordinatorVersion))
					cancel()
					return errors.Trace(resignErr)
				}
				log.Warn("coordinator resign timeout", zap.String("nodeID", nodeID),
					zap.Error(resignErr), zap.Int64("coordinatorVersion", coordinatorVersion))
			}
			cancel()
		}

		log.Info("coordinator resigned successfully",
			zap.String("nodeID", nodeID), zap.Int64("coordinatorVersion", coordinatorVersion))

		// 1. If the context is cancelled by the parent context, the loop should exit at the next campaign.
		// 2. If the context is cancelled within the coordinator, it means the coordinator is exited by Resign API,
		// we should keep the loop running to try to election coordinator again.
		// So, regardless of the cause of the context.Canceled, we should not exit here.
		// We should proceed to the next iteration of the loop, allowing subsequent logic to make the determination.
		if err != nil && err != context.Canceled {
			log.Warn("coordinator exited report error",
				zap.String("nodeID", nodeID), zap.Int64("coordinatorVersion", coordinatorVersion),
				zap.Error(err))
			// for errors, return error and let server exits or restart
			return errors.Trace(err)
		}

		// If coordinator exits normally, continue the campaign loop and try to election coordinator again
		log.Info("coordinator exited normally",
			zap.String("nodeID", nodeID), zap.Int64("coordinatorVersion", coordinatorVersion),
			zap.Error(err))
	}
}

func coordinatorSchedulerSettings(schedulerCfg *config.SchedulerConfig) (int, time.Duration) {
	return schedulerCfg.MaxTaskConcurrency, time.Duration(schedulerCfg.CheckBalanceInterval)
}

func (e *elector) campaignLogCoordinator(ctx context.Context) error {
	// Limit the frequency of elections to avoid putting too much pressure on the etcd server
	rl := rate.NewLimiter(rate.Every(time.Second), 1 /* burst */)
	nodeID := string(e.svr.info.ID)
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		err := rl.Wait(ctx)
		if err != nil {
			if errors.Cause(err) == context.Canceled {
				return nil
			}
			return errors.Trace(err)
		}
		// Before campaign check liveness
		currentLiveness := e.svr.liveness.Load()
		if currentLiveness != liveness.CaptureAlive {
			log.Info("do not campaign log coordinator because node is not alive",
				zap.String("nodeID", nodeID),
				zap.String("liveness", currentLiveness.String()))
			return nil
		}
		// Campaign to be the log coordinator, it blocks until it been elected.
		if err = e.logElection.Campaign(ctx, nodeID); err != nil {
			cause := errors.Cause(err)
			if errors.Is(cause, context.Canceled) {
				return nil
			}
			if errors.Is(cause, mvcc.ErrCompacted) || isErrCompacted(cause) {
				log.Warn("campaign log coordinator failed due to etcd revision "+
					"has been compacted, retry later", zap.Error(err))
				continue
			}
			log.Warn("campaign log coordinator failed",
				zap.String("nodeID", nodeID), zap.Error(err))
			return errors.ErrCaptureSuicide.GenWithStackByArgs()
		}
		// After campaign check liveness again.
		// It is possible it becomes the coordinator right after receiving SIGTERM,
		// or after entering the draining phase.
		if currentLiveness := e.svr.liveness.Load(); currentLiveness != liveness.CaptureAlive {
			// If the server is not alive, resign actively.
			log.Info("resign log coordinator actively, node is not alive",
				zap.String("nodeID", nodeID),
				zap.String("liveness", currentLiveness.String()))
			if resignErr := e.resignLogCoordinator(); resignErr != nil {
				log.Warn("resign log coordinator actively failed",
					zap.String("nodeID", nodeID), zap.Error(resignErr))
				return nil
			}
			return nil
		}

		logCoordinatorVersion, err := e.svr.EtcdClient.GetLogCoordinatorRevision(ctx, config.CaptureID(nodeID))
		if err != nil {
			return errors.Trace(err)
		}

		log.Info("campaign log coordinator successfully",
			zap.String("nodeID", nodeID),
			zap.Int64("logCoordinatorVersion", logCoordinatorVersion))

		co := logcoordinator.New()
		err = e.runLogCoordinator(ctx, co.Run)

		// Release the election key if this node still owns it, allowing another
		// node to campaign immediately after the log coordinator exits.
		if !errors.ErrNotOwner.Equal(err) {
			if resignErr := e.resignLogCoordinator(); resignErr != nil {
				log.Warn("log coordinator resign failed",
					zap.String("nodeID", nodeID),
					zap.Int64("logCoordinatorVersion", logCoordinatorVersion),
					zap.Error(resignErr))
				// Preserve the log coordinator error, especially context cancellation
				// during shutdown or draining. If it exited without an error, the
				// resignation failure is the primary error and should be returned.
				if err == nil {
					return resignErr
				}
			}
		}

		if err != nil && !errors.Is(err, context.Canceled) {
			log.Warn("log coordinator exited with error",
				zap.String("nodeID", nodeID), zap.Int64("logCoordinatorVersion", logCoordinatorVersion),
				zap.Error(err))
			return errors.Trace(err)
		}

		// If coordinator exits normally, continue the campaign loop and try to election coordinator again
		log.Info("log coordinator exited normally",
			zap.String("nodeID", nodeID), zap.Int64("logCoordinatorVersion", logCoordinatorVersion),
			zap.Error(err))
	}
}

// runLogCoordinator stops an elected log coordinator as soon as this node
// enters the drain workflow. Resigning while the old process is still alive
// lets the replacement publish metrics before the old Prometheus series goes
// stale during a rolling restart.
func (e *elector) runLogCoordinator(ctx context.Context, run func(context.Context) error) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- run(runCtx)
	}()

	ticker := time.NewTicker(logCoordinatorLivenessCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case err := <-errCh:
			return err
		case <-ctx.Done():
			cancel()
			return <-errCh
		case <-ticker.C:
			if currentLiveness := e.svr.liveness.Load(); currentLiveness != liveness.CaptureAlive {
				log.Info("stop log coordinator because node is not alive",
					zap.String("nodeID", string(e.svr.info.ID)),
					zap.String("liveness", currentLiveness.String()))
				cancel()
				return <-errCh
			}
		}
	}
}

func (e *elector) Close(_ context.Context) error {
	return nil
}

// resign lets the coordinator start a new election.
func (e *elector) resign(ctx context.Context) error {
	if e.election == nil {
		return nil
	}
	failpoint.Inject("resign-failed", func() error {
		return errors.Trace(errors.New("resign failed"))
	})
	return errors.WrapError(errors.ErrCaptureResignOwner,
		e.election.Resign(ctx))
}

// resign lets the log coordinator start a new election.
func (e *elector) resignLogCoordinator() error {
	if e.logElection == nil {
		return nil
	}
	nodeID := string(e.svr.info.ID)
	// use a new context to prevent the context from being cancelled.
	resignCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if resignErr := e.logElection.Resign(resignCtx); resignErr != nil {
		if errors.Is(errors.Cause(resignErr), context.DeadlineExceeded) {
			log.Warn("log coordinator resign timeout",
				zap.String("nodeID", nodeID), zap.Error(resignErr))
			return nil
		}
		return errors.Trace(resignErr)
	}
	return nil
}
