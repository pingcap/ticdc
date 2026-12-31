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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/dispatchermanager"
	"github.com/pingcap/ticdc/downstreamadapter/dispatcherorchestrator"
	"github.com/pingcap/ticdc/downstreamadapter/eventcollector"
	"github.com/pingcap/ticdc/logservice/eventstore"
	"github.com/pingcap/ticdc/logservice/logpuller"
	"github.com/pingcap/ticdc/logservice/schemastore"
	"github.com/pingcap/ticdc/logservice/txnutil"
	"github.com/pingcap/ticdc/maintainer"
	"github.com/pingcap/ticdc/pkg/common"
	appctx "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/encryption"
	"github.com/pingcap/ticdc/pkg/encryption/kms"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/etcd"
	"github.com/pingcap/ticdc/pkg/eventservice"
	"github.com/pingcap/ticdc/pkg/keyspace"
	"github.com/pingcap/ticdc/pkg/liveness"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/security"
	tiserver "github.com/pingcap/ticdc/pkg/server"
	"github.com/pingcap/ticdc/pkg/snapshot"
	snapshotstate "github.com/pingcap/ticdc/pkg/snapshot/state"
	"github.com/pingcap/ticdc/pkg/tcpserver"
	"github.com/pingcap/ticdc/pkg/upstream"
	"github.com/pingcap/ticdc/pkg/writelease"
	"github.com/pingcap/ticdc/server/watcher"
	pd "github.com/tikv/pd/client"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	// closeServiceTimeout bounds shutdown of all pre-services.
	closeServiceTimeout = 15 * time.Second
	// cleanMetaDuration bounds deletion of this capture's etcd registration during shutdown.
	cleanMetaDuration = 10 * time.Second
	// oldArchCheckInterval is the retry interval while waiting for the old-architecture capture to stop.
	oldArchCheckInterval = 100 * time.Millisecond
	// sessionWatchInterval is the cadence for checking the etcd session TTL.
	sessionWatchInterval = time.Second
	// etcdTTLRequestTimeout bounds one etcd session TTL request.
	etcdTTLRequestTimeout = 3 * time.Second
	// etcdTTLSafetyMargin is subtracted from the observed TTL before accepting it as write proof.
	etcdTTLSafetyMargin = time.Second
	// writeGateMonitorTick is the cadence for recording write-gate metrics and state transitions.
	writeGateMonitorTick = 100 * time.Millisecond
	// GracefulShutdownTimeout is used to prevent the CDC process from hanging for an extended period due to certain modules don't exit immediately.
	GracefulShutdownTimeout = 30 * time.Second
)

type localFencer interface {
	LocalFence()
}

// server represents the main TiCDC server with carefully orchestrated module lifecycle management.
//
// Module Startup Order (dependencies flow from top to bottom):
// 1. preServices    - Foundation services (PDClock, MessageCenter, etc.)
// 2. networkModules - Network infrastructure (TCP, HTTP, gRPC servers)
// 3. nodeModules    - Node management (NodeManager, Elector)
// 4. subModules     - Business logic (SchemaStore, MaintainerManager, etc.)
//
// Module Shutdown Order (reverse of startup to ensure clean teardown, except for preServices):
// 1. preServices    - in parallel, cuz it's not depended on other modules
// 2. subModules     - Business logic modules stop first
// 3. nodeModules    - Node management stops second
// 4. networkModules - Network services stop third
// 5. capture info   - marked write-stopped and removed after all modules close
//
// Rationale for this ordering:
// - preServices provide foundational capabilities (time, messaging) needed by all other modules
// - networkModules must start early to accept external connections and API requests
// - nodeModules handle cluster membership and leadership, required before business logic
// - subModules contain the core CDC business logic and depend on all above layers
// - Shutdown reverses this order to prevent dependency violations and ensure graceful cleanup
type server struct {
	// mu is used to protect the server's Run method
	mu sync.Mutex

	info *node.Info

	liveness liveness.Liveness

	pdClient      pd.Client
	pdAPIClient   pdutil.PDAPIClient
	pdEndpoints   []string
	coordinatorMu sync.Mutex

	coordinator tiserver.Coordinator

	upstreamManager *upstream.Manager

	// session keeps alive between the server and etcd
	session *concurrency.Session

	security *security.Credential

	EtcdClient etcd.CDCEtcdClient

	PDClock pdutil.Clock

	tcpServer tcpserver.TCPServer

	// preServices is the preServices will be start before the server is running
	// And will be closed when the server is closing.
	// These modules include [PDClock, MessageCenter, EventCollector, HeartbeatCollector, DispatcherOrchestrator, KeyspaceManager].
	preServices []common.Closeable

	// networkModules contains network related modules that start after PreServices.
	// These modules must be closed finally when the CDC server is shutting down.
	// These modules include [TCP, HTTP, gRPC] services.
	networkModules []common.SubModule

	// nodeModules contains node-level management modules that start after networkModules.
	// Named "nodeModules" because they manage this node's participation in the cluster:
	// - NodeManager: tracks all nodes in the cluster and handles node join/leave events
	// - Elector: handles coordinator/leader election for this node
	// These are shared modules across all components that:
	// 1. Can coexist with old architecture components
	// 2. Can guide the old architecture components offline
	// These modules include [NodeManager, Elector].
	nodeModules []common.SubModule

	// subModules contains modules that will be started after PreServices are started
	// and will be closed when the server is closing.
	// These modules must not start while old-architecture servers are still online
	// to avoid compatibility issues and unexpected behavior.
	// These modules include [SubscriptionClient, SchemaStore, MaintainerManager, EventStore, EventService].
	subModules []common.SubModule

	closed atomic.Bool

	localFenceOnce atomic.Bool
	writeGate      *writelease.Gate
}

// New returns a new Server instance
func New(conf *config.ServerConfig, pdEndpoints []string) (tiserver.Server, error) {
	// This is to make communication between nodes possible.
	// In other words, the nodes have to trust each other.
	if len(conf.Security.CertAllowedCN) != 0 {
		err := conf.Security.AddSelfCommonName()
		if err != nil {
			return nil, errors.Trace(err)
		}
	}

	// tcpServer is the unified frontend of the CDC server that serves
	// both RESTful APIs and gRPC APIs.
	// Note that we pass the TLS config to the tcpServer, so there is no need to
	// configure TLS elsewhere.
	tcpServer, err := tcpserver.NewTCPServer(conf.Addr, conf.Security)
	if err != nil {
		return nil, errors.Trace(err)
	}

	s := &server{
		pdEndpoints: pdEndpoints,
		tcpServer:   tcpServer,
		security:    conf.Security,
		// Initialize liveness explicitly to make the default node state obvious.
		liveness:    liveness.CaptureAlive,
		preServices: make([]common.Closeable, 0),
	}
	return s, nil
}

// initialize the server before run it.
func (c *server) initialize(ctx context.Context) error {
	if err := c.prepare(ctx); err != nil {
		log.Error("server prepare failed", zap.Any("server", c.info), zap.Error(err))
		return errors.Trace(err)
	}

	if err := c.setPreServices(ctx); err != nil {
		log.Error("server set pre services failed", zap.Any("server", c.info), zap.Error(err))
		return errors.Trace(err)
	}

	nodeManager := watcher.NewNodeManager(c.session, c.EtcdClient)
	nodeManager.RegisterNodeChangeHandler(
		appctx.MessageCenter,
		appctx.GetService[messaging.MessageCenter](appctx.MessageCenter).OnNodeChanges)

	conf := config.GetGlobalServerConfig()
	schemaStore := schemastore.New(conf.DataDir, c.pdClient)
	subscriptionClient := logpuller.NewSubscriptionClient(
		c.pdClient,
		txnutil.NewDataLockResolver(),
		c.security,
	)
	eventStore := eventstore.New(conf.DataDir, subscriptionClient)
	eventService := eventservice.New(eventStore, schemaStore, &c.liveness)
	c.upstreamManager = upstream.NewManager(ctx, upstream.NodeTopologyCfg{
		Info:        c.info,
		GCServiceID: c.EtcdClient.GetGCServiceID(),
		SessionTTL:  int64(conf.CaptureSessionTTL),
	})
	_, err := c.upstreamManager.AddDefaultUpstream(c.pdEndpoints, conf.Security, c.pdClient, c.EtcdClient.GetEtcdClient())
	if err != nil {
		return errors.Trace(err)
	}

	c.networkModules = []common.SubModule{
		c.tcpServer,
		NewHttpServer(c, c.tcpServer.HTTP1Listener()),
		NewGrpcServer(c.tcpServer.GrpcListener()),
	}

	c.nodeModules = []common.SubModule{
		nodeManager,
		NewElector(c, conf.Debug.Scheduler),
	}

	snapshotService := snapshot.NewService(
		c.info.AdvertiseAddr,
		&snapshotstate.Repository{Client: c.EtcdClient, RequireRunning: true},
		appctx.GetService[keyspace.Manager](appctx.KeyspaceManager).GetStorage,
	)
	c.subModules = []common.SubModule{
		snapshotService,
		subscriptionClient,
		schemaStore,
		eventStore,
		maintainer.NewMaintainerManager(c.info, conf.Debug.Scheduler, &c.liveness),
		eventService,
	}
	// register it into global var
	for _, baseModule := range c.networkModules {
		appctx.SetService(baseModule.Name(), baseModule)
	}
	for _, subCommonModule := range c.nodeModules {
		appctx.SetService(subCommonModule.Name(), subCommonModule)
	}
	for _, subModule := range c.subModules {
		appctx.SetService(subModule.Name(), subModule)
	}
	return nil
}

// setPreServices sets the preServices
func (c *server) setPreServices(ctx context.Context) error {
	// Set ID to Global Context
	appctx.SetID(c.info.ID.String())

	c.writeGate = writelease.NewGate()
	appctx.SetService(appctx.CaptureWriteGate, c.writeGate)

	// Set PDClock to Global Context
	var err error
	c.PDClock, err = pdutil.NewClock(ctx, c.pdClient)
	if err != nil {
		return errors.Trace(err)
	}
	c.PDClock.Run(ctx)
	appctx.SetService(appctx.DefaultPDClock, c.PDClock)
	c.preServices = append(c.preServices, c.PDClock)
	// Set MessageCenter to Global Context
	mcCfg := config.NewDefaultMessageCenterConfig(c.info.AdvertiseAddr)
	messageCenter := messaging.NewMessageCenter(ctx, c.info.ID, mcCfg, c.security)
	messageCenter.Run(ctx)
	appctx.SetService(appctx.MessageCenter, messageCenter)
	c.preServices = append(c.preServices, messageCenter)

	// Set EventCollector to Global Context
	ec := eventcollector.New(c.info.ID)
	ec.Run(ctx)
	appctx.SetService(appctx.EventCollector, ec)
	c.preServices = append(c.preServices, ec)

	// Set HeartbeatCollector to Global Context
	hc := dispatchermanager.NewHeartBeatCollector(c.info.ID)
	hc.Run(ctx)
	appctx.SetService(appctx.HeartbeatCollector, hc)
	c.preServices = append(c.preServices, hc)

	// Set DispatcherOrchestrator to Global Context
	dispatcherOrchestrator := dispatcherorchestrator.New()
	dispatcherOrchestrator.Run()
	appctx.SetService(appctx.DispatcherOrchestrator, dispatcherOrchestrator)
	c.preServices = append(c.preServices, dispatcherOrchestrator)

	keyspaceManager := keyspace.NewManager(c.pdEndpoints)
	appctx.SetService(appctx.KeyspaceManager, keyspaceManager)
	c.preServices = append(c.preServices, keyspaceManager)

	conf := config.GetGlobalServerConfig()
	if conf != nil && conf.Encryption != nil && conf.Encryption.EnableEncryption {
		tikvClient, err := encryption.NewTiKVEncryptionHTTPClient(c.pdClient, c.security)
		if err != nil {
			return err
		}

		kmsClient, err := kms.NewClient(conf.Encryption)
		if err != nil {
			return err
		}
		if closeable, ok := kmsClient.(common.Closeable); ok {
			c.preServices = append(c.preServices, closeable)
		}

		metaManager := encryption.NewEncryptionMetaManager(tikvClient, kmsClient)
		if err := metaManager.Start(ctx); err != nil {
			return err
		}

		appctx.SetService(appctx.EncryptionManager, encryption.NewEncryptionManager(metaManager))
		if closeable, ok := metaManager.(common.Closeable); ok {
			c.preServices = append(c.preServices, closeable)
		}
	}

	log.Info("pre services all set", zap.Any("preServicesNum", len(c.preServices)))
	return nil
}

// Run runs the server
func (c *server) Run(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	registerMetrics()

	err := c.initialize(ctx)
	if err != nil {
		return errors.Trace(err)
	}

	log.Info("server initialized", zap.Any("server", c.info))
	// Base modules have a longer lifecycle compared to other sub-modules; therefore, their context ought to be set as the parent context for the latter.
	eg, egctx := errgroup.WithContext(ctx)
	// start all subBaseModules
	for _, sub := range c.networkModules {
		func(m common.SubModule) {
			eg.Go(func() error {
				log.Info("starting sub base module", zap.String("module", m.Name()))
				defer log.Info("sub base module exited", zap.String("module", m.Name()))
				return m.Run(egctx)
			})
		}(sub)
	}

	groupCtx, cancelGroup := context.WithCancel(egctx)
	defer cancelGroup()
	g, gctx := errgroup.WithContext(groupCtx)
	// start all subCommonModules
	for _, sub := range c.nodeModules {
		func(m common.SubModule) {
			g.Go(func() error {
				log.Info("starting sub common module", zap.String("module", m.Name()))
				defer log.Info("sub common module exited", zap.String("module", m.Name()))
				return m.Run(gctx)
			})
		}(sub)
	}

	// check the environment is valid to start the server
	err = c.validCheck(gctx)
	if err != nil {
		return errors.Trace(err)
	}

	// start all submodules
	for _, sub := range c.subModules {
		func(m common.SubModule) {
			g.Go(func() error {
				log.Info("starting sub module", zap.String("module", m.Name()))
				defer log.Info("sub module exited", zap.String("module", m.Name()))
				return m.Run(gctx)
			})
		}(sub)
	}
	// register server to etcd after we started all modules
	err = c.registerNodeToEtcd(gctx)
	if err != nil {
		return errors.Trace(err)
	}
	g.Go(func() error {
		c.monitorCaptureWriteGate(gctx, writeGateMonitorTick)
		return nil
	})

	fatalErrCh := make(chan error, 1)
	go func() {
		if err := c.runSessionWatchdog(gctx, sessionWatchInterval); err != nil {
			fatalErrCh <- err
			cancelGroup()
		}
	}()

	// if it takes too long for all sub modules to exit, then exit directly to avoid hanging.
	ch := make(chan error, 1)
	go func() {
		<-gctx.Done()
		time.Sleep(GracefulShutdownTimeout)
		ch <- errors.ErrTimeout.FastGenByArgs("graceful shutdown timeout")
	}()
	go func() {
		ch <- g.Wait()
	}()
	select {
	case err = <-fatalErrCh:
	case err = <-ch:
	}
	return err
}

func (c *server) runSessionWatchdog(ctx context.Context, checkInterval time.Duration) error {
	if c.session == nil {
		return nil
	}
	return c.watchEtcdSession(ctx, c.session.Done(), c.session.Lease(), checkInterval)
}

func (c *server) watchEtcdSession(
	ctx context.Context,
	sessionDone <-chan struct{},
	leaseID clientv3.LeaseID,
	checkInterval time.Duration,
) error {
	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-sessionDone:
			if ctx.Err() != nil {
				return nil
			}
			c.localFence("etcd session done")
			return errors.ErrCaptureSuicide.GenWithStackByArgs()
		case <-ticker.C:
			requestSentAt := time.Now()
			ttlCtx, cancel := context.WithTimeout(ctx, c.etcdTTLRequestTimeout(requestSentAt))
			ttl, err := c.EtcdClient.GetEtcdClient().TimeToLive(ttlCtx, leaseID)
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				log.Warn("check etcd session ttl failed", zap.Error(err))
				continue
			}
			if ttl == nil {
				continue
			}
			if ttl.TTL < 0 {
				c.localFence("etcd lease expired")
				return errors.ErrCaptureSuicide.GenWithStackByArgs()
			}
			proofDuration := time.Duration(ttl.TTL)*time.Second - etcdTTLSafetyMargin
			proofDuration = min(proofDuration, writelease.EtcdProofDuration)
			if proofDuration > 0 && c.writeGate != nil {
				c.writeGate.RenewEtcd(requestSentAt, proofDuration)
			}
		}
	}
}

func (c *server) etcdTTLRequestTimeout(now time.Time) time.Duration {
	if c.writeGate == nil {
		return etcdTTLRequestTimeout
	}
	proofValidUntil := c.writeGate.EtcdProofValidUntil()
	if proofValidUntil.IsZero() || !proofValidUntil.After(now) {
		return etcdTTLRequestTimeout
	}
	return min(etcdTTLRequestTimeout, proofValidUntil.Sub(now))
}

func (c *server) monitorCaptureWriteGate(ctx context.Context, interval time.Duration) {
	if c.writeGate == nil {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	previous := c.writeGate.Status()
	c.recordCaptureWriteGateMetrics(previous)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			current := c.writeGate.Status()
			c.recordCaptureWriteGateMetrics(current)
			if current.Reason == previous.Reason {
				continue
			}
			if previous.Writable && !current.Writable {
				captureWriteBlockCounter.WithLabelValues(string(current.Reason)).Inc()
				log.Warn("capture write gate blocked", zap.String("reason", string(current.Reason)))
			} else if !previous.Writable && current.Writable {
				log.Info("capture write gate recovered")
			}
			previous = current
		}
	}
}

func (c *server) recordCaptureWriteGateMetrics(status writelease.Status) {
	for _, reason := range []writelease.BlockReason{
		writelease.BlockReasonWritable,
		writelease.BlockReasonP2PExpired,
		writelease.BlockReasonEtcdExpired,
		writelease.BlockReasonBothExpired,
		writelease.BlockReasonFenced,
	} {
		value := float64(0)
		if status.Reason == reason {
			value = 1
		}
		captureWriteGateState.WithLabelValues(string(reason)).Set(value)
	}
	captureP2PLeaseRemainingSeconds.Set(status.P2PRemaining.Seconds())
	captureEtcdProofRemainingSeconds.Set(status.EtcdProofRemaining.Seconds())
}

func (c *server) localFence(reason string) {
	if !c.localFenceOnce.CompareAndSwap(false, true) {
		return
	}

	log.Warn("local fence triggered", zap.String("reason", reason))
	if c.writeGate != nil {
		c.writeGate.Fence()
	}

	c.liveness.Store(liveness.CaptureDraining)
	c.liveness.Store(liveness.CaptureStopping)

	fencer, ok := appctx.TryGetService[localFencer](appctx.DispatcherOrchestrator)
	if !ok {
		log.Warn("dispatcher orchestrator is not available when local fence triggered")
		return
	}
	fencer.LocalFence()
}

// validCheck checks whether the environment is valid to start the server
// return only when all the old-arch cdc capture is not running
// old-arch cdc capture will return when receive the unknown etcd key
// such as the election key for logCoordinator in func `LogCoordinatorKey()`
func (c *server) validCheck(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return errors.Trace(ctx.Err())
		default:
			// check whether the old-arch capture is running
			_, captureInfos, err := c.EtcdClient.GetCaptures(ctx)
			if err != nil {
				return errors.Trace(err)
			}
			oldArchCaptureRunning := false
			for _, captureInfo := range captureInfos {
				if !captureInfo.IsNewArch {
					log.Info("old-arch capture is running, server will not start", zap.String("captureID", captureInfo.ID))
					oldArchCaptureRunning = true
					break
				}
			}
			if !oldArchCaptureRunning {
				log.Info("new arch server is valid to start")
				return nil
			}
			time.Sleep(oldArchCheckInterval)
		}
	}
}

// SelfInfo gets the server info
func (c *server) SelfInfo() (*node.Info, error) {
	// when c.reset has not been called yet, c.info is nil.
	if c.info != nil {
		return c.info, nil
	}
	return nil, errors.ErrCaptureNotInitialized.GenWithStackByArgs()
}

func (c *server) setCoordinator(co tiserver.Coordinator) {
	c.coordinatorMu.Lock()
	defer c.coordinatorMu.Unlock()
	c.coordinator = co
}

// GetCoordinator returns coordinator if it is the coordinator.
func (c *server) GetCoordinator() (tiserver.Coordinator, error) {
	c.coordinatorMu.Lock()
	defer c.coordinatorMu.Unlock()
	if c.coordinator == nil {
		return nil, errors.ErrNotOwner.GenWithStackByArgs()
	}
	return c.coordinator, nil
}

// Close closes the server by deregister it from etcd,
// it also closes the coordinator and processorManager
// Note: this function should be reentrant
func (c *server) Close() {
	if !c.closed.CompareAndSwap(false, true) {
		return
	}
	log.Info("server closing", zap.Any("ServerInfo", c.info))
	// Safety: Here we mainly want to stop the coordinator
	// and ignore it if the coordinator does not exist or is not set.
	o, _ := c.GetCoordinator()
	if o != nil {
		o.Stop()
		log.Info("coordinator closed", zap.String("captureID", string(c.info.ID)))
	}

	closeCtx, closeCancel := context.WithTimeout(context.Background(), GracefulShutdownTimeout)
	defer closeCancel()
	cleanShutdown := true

	// There are also some dependencies inside subModules,
	// so we close subModules in reverse order of their startup.
	for i := len(c.subModules) - 1; i >= 0; i-- {
		m := c.subModules[i]
		if err := m.Close(closeCtx); err != nil {
			cleanShutdown = false
			log.Warn("failed to close sub module",
				zap.String("module", m.Name()),
				zap.Error(err))
		}
		log.Info("sub module closed", zap.String("module", m.Name()))
	}

	for _, m := range c.nodeModules {
		if err := m.Close(closeCtx); err != nil {
			cleanShutdown = false
			log.Warn("failed to close sub common module",
				zap.String("module", m.Name()),
				zap.Error(err))
		}
		log.Info("sub common module closed", zap.String("module", m.Name()))
	}

	for _, nm := range c.networkModules {
		if err := nm.Close(closeCtx); err != nil {
			cleanShutdown = false
			log.Warn("failed to close sub base module",
				zap.String("module", nm.Name()),
				zap.Error(err))
		}
		log.Info("sub base module closed", zap.String("module", nm.Name()))
	}
	// Snapshot jobs borrow keyspace storage. Do not close it under a writer
	// which has not joined by the shutdown deadline.
	if closeCtx.Err() == nil {
		cleanShutdown = c.closePreServices() && cleanShutdown
	} else {
		cleanShutdown = false
	}

	// If prepare failed before creating the session, there is no capture to remove.
	if c.session != nil && c.info != nil && c.EtcdClient != nil {
		c.unregisterNodeFromEtcd(closeCtx, cleanShutdown)
	}
	log.Info("server closed", zap.Any("ServerInfo", c.info))
}

func (c *server) unregisterNodeFromEtcd(closeCtx context.Context, cleanShutdown bool) {
	// Publish a durable proof only after all modules have stopped. The compare on
	// the lease prevents a slow shutdown from recreating an expired capture key.
	timeoutCtx, timeoutCancel := context.WithTimeout(closeCtx, cleanMetaDuration)
	defer timeoutCancel()
	if cleanShutdown {
		marked, err := c.markCaptureWriteStopped(timeoutCtx, c.session.Lease())
		switch {
		case err != nil:
			log.Warn("failed to mark capture writes stopped",
				zap.String("captureID", string(c.info.ID)),
				zap.Error(err))
		case !marked:
			log.Info("skip marking capture writes stopped because registration changed",
				zap.String("captureID", string(c.info.ID)))
		default:
			log.Info("capture writes marked stopped in etcd",
				zap.String("captureID", string(c.info.ID)))
		}
	}

	// Delete server info from etcd after the write-stopped marker is visible.
	if err := c.EtcdClient.DeleteCaptureInfo(timeoutCtx, string(c.info.ID)); err != nil {
		log.Warn("failed to delete server info when server exited",
			zap.String("captureID", string(c.info.ID)),
			zap.Error(err))
	} else {
		log.Info("server info deleted from etcd", zap.String("captureID", string(c.info.ID)))
	}
}

func (c *server) markCaptureWriteStopped(ctx context.Context, leaseID clientv3.LeaseID) (bool, error) {
	info := c.captureInfo(true)
	data, err := info.Marshal()
	if err != nil {
		return false, errors.Trace(err)
	}

	key := etcd.GetEtcdKeyCaptureInfo(c.EtcdClient.GetClusterID(), string(c.info.ID))
	resp, err := c.EtcdClient.GetEtcdClient().Txn(
		ctx,
		[]clientv3.Cmp{clientv3.Compare(clientv3.LeaseValue(key), "=", int64(leaseID))},
		[]clientv3.Op{clientv3.OpPut(key, string(data), clientv3.WithLease(leaseID))},
		etcd.TxnEmptyOpsElse,
	)
	if err != nil {
		return false, errors.WrapError(errors.ErrPDEtcdAPIError, err)
	}
	return resp.Succeeded, nil
}

func (c *server) closePreServices() bool {
	closeCtx, cancel := context.WithTimeout(context.Background(), closeServiceTimeout)
	defer cancel()
	done := make(chan struct{})
	go func() {
		// close preServices in reverse order
		for idx := len(c.preServices) - 1; idx >= 0; idx-- {
			c.preServices[idx].Close()
		}
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-closeCtx.Done():
		log.Warn("service close operation timed out", zap.Error(closeCtx.Err()))
		return false
	}
}

// Liveness returns liveness of the server.
func (c *server) Liveness() liveness.Liveness {
	return c.liveness.Load()
}

// IsCoordinator returns whether the server is an coordinator
func (c *server) IsCoordinator() bool {
	c.coordinatorMu.Lock()
	defer c.coordinatorMu.Unlock()
	return c.coordinator != nil
}

func (c *server) GetPdClient() pd.Client {
	return c.pdClient
}

// GetCoordinatorInfo return the controller server info of current TiCDC cluster
func (c *server) GetCoordinatorInfo(ctx context.Context) (*node.Info, error) {
	_, captureInfos, err := c.EtcdClient.GetCaptures(ctx)
	if err != nil {
		return nil, err
	}

	coordinatorID, err := c.EtcdClient.GetOwnerID(ctx)
	if err != nil {
		return nil, err
	}

	for _, captureInfo := range captureInfos {
		if captureInfo.ID == coordinatorID {
			res := &node.Info{
				ID:            node.ID(captureInfo.ID),
				AdvertiseAddr: captureInfo.AdvertiseAddr,

				Version:        captureInfo.Version,
				DeployPath:     captureInfo.DeployPath,
				StartTimestamp: captureInfo.StartTimestamp,

				// Epoch is now not used in TiCDC, so we just set it to 0.
				Epoch: 0,
			}
			return res, nil
		}
	}
	return nil, errors.ErrOwnerNotFound.FastGenByArgs()
}

func isErrCompacted(err error) bool {
	return strings.Contains(err.Error(), "required revision has been compacted")
}

func (c *server) GetEtcdClient() etcd.CDCEtcdClient {
	return c.EtcdClient
}

func (c *server) GetMaintainerManager() *maintainer.Manager {
	return appctx.GetService[*maintainer.Manager](appctx.MaintainerManager)
}
