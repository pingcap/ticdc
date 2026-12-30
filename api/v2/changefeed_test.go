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

package v2

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/gin-gonic/gin"
	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/ticdc/api/middleware"
	"github.com/pingcap/ticdc/logservice/schemastore"
	"github.com/pingcap/ticdc/pkg/api"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/etcd"
	"github.com/pingcap/ticdc/pkg/eventservice"
	"github.com/pingcap/ticdc/pkg/keyspace"
	"github.com/pingcap/ticdc/pkg/server"
	"github.com/pingcap/ticdc/pkg/server/mock"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/pingcap/ticdc/pkg/util"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/store/mockstore/unistore/tikv"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	pdgc "github.com/tikv/pd/client/clients/gc"
	"github.com/twmb/franz-go/pkg/kfake"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestTemporaryGCProtectionHandoff(t *testing.T) {
	ctrl := gomock.NewController(t)
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	previous, _ := appcontext.TryGetService[keyspace.Manager](appcontext.KeyspaceManager)
	previousSchema, _ := appcontext.TryGetService[schemastore.SchemaStore](appcontext.SchemaStore)
	t.Cleanup(func() {
		appcontext.SetService(appcontext.KeyspaceManager, previous)
		appcontext.SetService(appcontext.SchemaStore, previousSchema)
	})
	manager := keyspace.NewMockManager(ctrl)
	manager.EXPECT().GetStorage(gomock.Any(), common.DefaultKeyspaceName).Return(store, nil).AnyTimes()
	appcontext.SetService[keyspace.Manager](appcontext.KeyspaceManager, manager)
	appcontext.SetService[schemastore.SchemaStore](appcontext.SchemaStore, eventservice.NewMockSchemaStore())
	if kerneltype.IsClassic() {
		testTemporaryGCProtectionHandoff(t, false)
		return
	}
	t.Run("native", func(t *testing.T) { testTemporaryGCProtectionHandoff(t, false) })
	t.Run("legacy", func(t *testing.T) { testTemporaryGCProtectionHandoff(t, true) })
}

func newTemporaryGCClient(t *testing.T, legacy bool) (*gc.MockPDClient, func() []string) {
	t.Helper()
	client := &gc.MockPDClient{}
	protected := make(map[string]bool)
	active := func() []string { return slices.Collect(maps.Keys(protected)) }
	record := func(ctx context.Context, id string, ttl int64, ts uint64) (uint64, error) {
		if ttl == 0 {
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.Greater(t, time.Until(deadline), time.Second)
			require.Contains(t, protected, id)
			delete(protected, id)
		} else {
			protected[id] = true
		}
		return ts, nil
	}
	switch {
	case kerneltype.IsClassic():
		client.UpdateServiceGCSafePointFunc = record
	case legacy:
		client.SetServiceSafePointV2Func = func(ctx context.Context, _ uint32, id string, ttl int64, ts uint64) (uint64, error) {
			return record(ctx, id, ttl, ts)
		}
		client.DeleteServiceSafePointV2Func = func(ctx context.Context, _ uint32, id string) (uint64, error) {
			return record(ctx, id, 0, 0)
		}
	default:
		native := tikv.NewMockPD(nil).GetGCStatesClient(0)
		client.GetGCStatesClientFunc = func(id uint32) pdgc.GCStatesClient {
			require.Zero(t, id)
			return native
		}
		active = func() []string {
			state, err := native.GetGCState(t.Context(), pdgc.ExcludeGCBarriers(false))
			require.NoError(t, err)
			barriers, err := state.GetGCBarriers()
			require.NoError(t, err)
			var ids []string
			for _, barrier := range barriers {
				ids = append(ids, barrier.BarrierID)
			}
			return ids
		}
	}
	return client, active
}

func testTemporaryGCProtectionHandoff(t *testing.T, legacy bool) {
	ctrl := gomock.NewController(t)
	if kerneltype.IsNextGen() {
		original := config.GetGlobalServerConfig()
		cfg := original.Clone()
		cfg.EnableLegacySafePoint = legacy
		config.StoreGlobalServerConfig(cfg)
		t.Cleanup(func() { config.StoreGlobalServerConfig(original) })
	}
	client, active := newTemporaryGCClient(t, legacy)
	kv := etcd.NewMockClient(ctrl)
	kv.EXPECT().Get(gomock.Any(), registerImportTaskPrefix, gomock.Any()).Return(&clientv3.GetResponse{}, nil).Times(2)
	meta := etcd.NewMockCDCEtcdClient(ctrl)
	meta.EXPECT().GetEtcdClient().Return(kv).Times(2)
	for _, tag := range []string{gc.EnsureGCServiceCreating, gc.EnsureGCServiceResuming} {
		meta.EXPECT().GetEnsureGCServiceID(tag).Return("test" + tag).Times(2)
	}
	info := &config.ChangeFeedInfo{
		ChangefeedID: common.NewChangefeedID4Test("default", "test"), State: config.StateStopped,
		Config: config.GetDefaultReplicaConfig(), SinkURI: "blackhole://",
	}
	co := &resumeNormalCoordinator{info: info, persistedInfo: info}
	srv := mock.NewMockServer(ctrl)
	srv.EXPECT().GetCoordinator().Return(co, nil).AnyTimes()
	srv.EXPECT().GetPdClient().Return(client).AnyTimes()
	srv.EXPECT().GetEtcdClient().Return(meta).AnyTimes()
	h := &OpenAPIV2{server: srv}
	var attempts, successful []string
	for _, resume := range []bool{false, true} {
		for _, failure := range []error{context.Canceled, nil} {
			var serviceID string
			co.handoff = func(id string) error {
				require.Contains(t, active(), id)
				serviceID = id
				return failure
			}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Set("ctx-keyspace", &keyspacepb.KeyspaceMeta{State: keyspacepb.KeyspaceState_ENABLED})
			if resume {
				co.status = &config.ChangeFeedStatus{CheckpointTs: 100}
				c.Params = gin.Params{{Key: api.APIOpVarChangefeedID, Value: "test"}}
				c.Request = httptest.NewRequest(http.MethodPost, "/changefeeds/test/resume", nil)
				h.ResumeChangefeed(c)
			} else {
				c.Request = httptest.NewRequest(http.MethodPost, "/changefeeds",
					strings.NewReader(`{"changefeed_id":"test","sink_uri":"blackhole://"}`))
				h.CreateChangefeed(c)
			}
			if failure != nil {
				require.Len(t, c.Errors, 1)
				require.ErrorIs(t, c.Errors.Last().Err, failure)
			} else {
				require.Empty(t, c.Errors)
			}
			require.Greater(t, len(serviceID), 36)
			_, err := uuid.Parse(serviceID[len(serviceID)-36:])
			require.NoError(t, err)
			require.NotContains(t, attempts, serviceID)
			attempts = append(attempts, serviceID)
			if failure == nil {
				successful = append(successful, serviceID)
			}
			require.ElementsMatch(t, successful, active())
		}
	}

	// A zero checkpoint skips registration and therefore has nothing to undo.
	co.status = &config.ChangeFeedStatus{}
	co.handoff = func(id string) error {
		require.Empty(t, id)
		return context.Canceled
	}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Set("ctx-keyspace", &keyspacepb.KeyspaceMeta{State: keyspacepb.KeyspaceState_ENABLED})
	c.Params = gin.Params{{Key: api.APIOpVarChangefeedID, Value: "test"}}
	c.Request = httptest.NewRequest(http.MethodPost, "/changefeeds/test/resume", nil)
	h.ResumeChangefeed(c)
	require.Len(t, c.Errors, 1)
	require.ErrorIs(t, c.Errors.Last().Err, context.Canceled)
	require.ElementsMatch(t, successful, active())
}

func TestCreateChangefeedRejectsRunningImport(t *testing.T) {
	_, etcdServer, err := etcd.SetupEmbedEtcd(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(etcdServer.Close)
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{etcdServer.Clients[0].Addr().String()},
		DialTimeout: 3 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cli.Close()) })
	wrappedClient := etcd.NewWrappedClient(cli)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	for _, taskType := range []string{"lightning", "restore", "import-into"} {
		t.Run(taskType, func(t *testing.T) {
			lease, err := cli.Grant(ctx, 180)
			require.NoError(t, err)
			_, err = cli.Put(ctx, registerImportTaskPrefix+"/"+taskType+"/test", "", clientv3.WithLease(lease.ID))
			require.NoError(t, err)

			ctrl := gomock.NewController(t)
			cdcEtcdClient := etcd.NewMockCDCEtcdClient(ctrl)
			cdcEtcdClient.EXPECT().GetEtcdClient().Return(wrappedClient)
			srv := mock.NewMockServer(ctrl)
			srv.EXPECT().GetCoordinator().Return(&deleteMissingCoordinator{}, nil)
			srv.EXPECT().GetPdClient().Return(&gc.MockPDClient{ClusterID: 123}).AnyTimes()
			srv.EXPECT().GetEtcdClient().Return(cdcEtcdClient)
			h := OpenAPIV2{server: srv}
			router := gin.New()
			router.Use(middleware.ErrorHandleMiddleware())
			router.POST("/changefeeds", func(c *gin.Context) {
				c.Set("ctx-keyspace", &keyspacepb.KeyspaceMeta{State: keyspacepb.KeyspaceState_ENABLED})
				h.CreateChangefeed(c)
			})
			w := httptest.NewRecorder()
			request := `{"changefeed_id":"test","sink_uri":"blackhole://"}`
			router.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/changefeeds", strings.NewReader(request)))

			require.Equal(t, http.StatusInternalServerError, w.Code, w.Body.String())
			var response api.HTTPError
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &response))
			require.Equal(t, "CDC:ErrUpstreamHasRunningImport", response.Code)
			require.Contains(t, response.Error, "upstream-id: 123")
			require.Contains(t, response.Error, "please stop or wait")

			_, err = cli.Revoke(ctx, lease.ID)
			require.NoError(t, err)
			require.NoError(t, hasRunningImport(ctx, wrappedClient, 123))
		})
	}
}

func TestDeleteMissingChangefeedRequiresAuthentication(t *testing.T) {
	gin.SetMode(gin.TestMode)

	originalConfig := config.GetGlobalServerConfig()
	t.Cleanup(func() {
		config.StoreGlobalServerConfig(originalConfig)
	})
	cfg := originalConfig.Clone()
	cfg.Security.ClientUserRequired = true
	cfg.Security.ClientAllowedUser = []string{"alice"}
	config.StoreGlobalServerConfig(cfg)

	ctrl := gomock.NewController(t)
	etcdClient := etcd.NewMockCDCEtcdClient(ctrl)
	etcdClient.EXPECT().GetEtcdClient().Return(nil)

	coordinator := &deleteMissingCoordinator{}
	handler := &OpenAPIV2{server: &deleteMissingServer{
		coordinator: coordinator,
		etcdClient:  etcdClient,
	}}

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(
		http.MethodDelete,
		"/api/v2/changefeeds/missing?keyspace=test",
		nil,
	)
	c.Params = gin.Params{{Key: api.APIOpVarChangefeedID, Value: "missing"}}

	handler.DeleteChangefeed(c)

	require.Equal(t, http.StatusUnauthorized, w.Code)
	require.False(t, coordinator.removeCalled)
}

func TestGetChangefeedRequiresAuthentication(t *testing.T) {
	gin.SetMode(gin.TestMode)

	originalConfig := config.GetGlobalServerConfig()
	t.Cleanup(func() {
		config.StoreGlobalServerConfig(originalConfig)
	})
	cfg := originalConfig.Clone()
	cfg.Security.ClientUserRequired = true
	cfg.Security.ClientAllowedUser = []string{"alice"}
	config.StoreGlobalServerConfig(cfg)

	ctrl := gomock.NewController(t)
	etcdClient := etcd.NewMockCDCEtcdClient(ctrl)
	etcdClient.EXPECT().GetEtcdClient().Return(nil)

	const keyspaceID = uint32(42)
	coordinator := &resumeNormalCoordinator{
		info: &config.ChangeFeedInfo{
			ChangefeedID: common.NewChangeFeedIDWithName("test", "keyspace-a"),
			KeyspaceID:   keyspaceID,
			State:        config.StateFailed,
			Error: &config.RunningError{
				Message: "sensitive-row-value",
			},
		},
		status: &config.ChangeFeedStatus{},
	}
	handler := &OpenAPIV2{server: &deleteMissingServer{
		coordinator: coordinator,
		etcdClient:  etcdClient,
	}}

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(
		http.MethodGet,
		"/api/v2/changefeeds/test?keyspace=keyspace-a",
		nil,
	)
	c.Params = gin.Params{{Key: api.APIOpVarChangefeedID, Value: "test"}}

	handler.GetChangeFeed(c)

	require.Equal(t, http.StatusUnauthorized, w.Code)
	require.NotContains(t, w.Body.String(), "sensitive-row-value")
	require.Equal(t, keyspaceID, middleware.GetKeyspaceFromContext(c).GetId())
}

func TestListChangefeedsRequiresAuthentication(t *testing.T) {
	gin.SetMode(gin.TestMode)

	originalConfig := config.GetGlobalServerConfig()
	t.Cleanup(func() {
		config.StoreGlobalServerConfig(originalConfig)
	})
	cfg := originalConfig.Clone()
	cfg.Security.ClientUserRequired = true
	cfg.Security.ClientAllowedUser = []string{"alice"}
	config.StoreGlobalServerConfig(cfg)

	ctrl := gomock.NewController(t)
	etcdClient := etcd.NewMockCDCEtcdClient(ctrl)
	etcdClient.EXPECT().GetEtcdClient().Return(nil)

	const keyspaceID = uint32(42)
	coordinator := &resumeNormalCoordinator{
		listInfos: []*config.ChangeFeedInfo{
			{
				ChangefeedID: common.NewChangeFeedIDWithName("test", "deleted-keyspace"),
				KeyspaceID:   keyspaceID,
				State:        config.StateFailed,
				Error: &config.RunningError{
					Message: "sensitive-row-value",
				},
			},
		},
		listStatuses: []*config.ChangeFeedStatus{{CheckpointTs: 1}},
	}
	handler := &OpenAPIV2{server: &deleteMissingServer{
		coordinator: coordinator,
		etcdClient:  etcdClient,
	}}

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(
		http.MethodGet,
		"/api/v2/changefeeds?keyspace=deleted-keyspace",
		nil,
	)

	handler.ListChangeFeeds(c)

	require.Equal(t, http.StatusUnauthorized, w.Code)
	require.NotContains(t, w.Body.String(), "sensitive-row-value")
	require.Equal(t, keyspaceID, middleware.GetKeyspaceFromContext(c).GetId())
}

func TestListChangefeedsAllowsEmptyResultWithoutAuthentication(t *testing.T) {
	gin.SetMode(gin.TestMode)

	originalConfig := config.GetGlobalServerConfig()
	t.Cleanup(func() {
		config.StoreGlobalServerConfig(originalConfig)
	})
	cfg := originalConfig.Clone()
	cfg.Security.ClientUserRequired = true
	config.StoreGlobalServerConfig(cfg)

	srv := mock.NewMockServer(gomock.NewController(t))
	srv.EXPECT().GetCoordinator().Return(&resumeNormalCoordinator{}, nil)
	handler := &OpenAPIV2{server: srv}

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(
		http.MethodGet,
		"/api/v2/changefeeds?keyspace=deleted-keyspace",
		nil,
	)

	handler.ListChangeFeeds(c)

	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, `{"total":0,"items":[]}`, w.Body.String())
}

func TestLoadKeyspaceInContext(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("keyspace authentication context is only needed in next-gen")
	}

	ctrl := gomock.NewController(t)
	keyspaceManager := keyspace.NewMockManager(ctrl)
	keyspaceManager.EXPECT().LoadKeyspace(gomock.Any(), "test").Return(&keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 1},
		Name:     "test",
	}, nil)

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodDelete, "/api/v2/changefeeds/missing?keyspace=test", nil)

	loadKeyspaceInContext(c, keyspaceManager)

	require.Equal(t, uint32(1), middleware.GetKeyspaceFromContext(c).GetId())
}

func TestVerifyTableSkipsRedoStorageIOCheck(t *testing.T) {
	gin.SetMode(gin.TestMode)

	previous, _ := appcontext.TryGetService[keyspace.Manager](appcontext.KeyspaceManager)
	t.Cleanup(func() { appcontext.SetService(appcontext.KeyspaceManager, previous) })
	manager := keyspace.NewMockManager(gomock.NewController(t))
	manager.EXPECT().GetStorage(gomock.Any(), common.DefaultKeyspaceName).
		Return(nil, errors.New("stop after replica config validation"))
	appcontext.SetService[keyspace.Manager](appcontext.KeyspaceManager, manager)

	storageDir := filepath.Join(t.TempDir(), "redo")
	replicaConfig := GetDefaultReplicaConfig()
	replicaConfig.Consistent.Level = new("eventual")
	replicaConfig.Consistent.Storage = new("nfs://" + storageDir)
	body, err := json.Marshal(&ChangefeedConfig{
		SinkURI:       "blackhole://",
		ReplicaConfig: replicaConfig,
	})
	require.NoError(t, err)

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(
		http.MethodPost,
		"/api/v2/verify_table?keyspace="+common.DefaultKeyspaceName,
		strings.NewReader(string(body)),
	)
	c.Request.Header.Set("Content-Type", "application/json")

	(&OpenAPIV2{}).VerifyTable(c)

	require.Len(t, c.Errors, 1)
	require.NoDirExists(t, storageDir)
}

// TestValidateResumeChangefeedState covers the API-side guard that runs before
// resume GC safepoint/barrier setup. Running states must fail fast, while states
// that are actually stopped can proceed to the remaining resume validation.
func TestValidateResumeChangefeedState(t *testing.T) {
	for _, state := range []config.FeedState{config.StateStopped, config.StateFailed, config.StateFinished} {
		require.NoError(t, validateResumeChangefeedState(state))
	}

	for _, state := range []config.FeedState{config.StateNormal, config.StateWarning, config.StatePending} {
		err := validateResumeChangefeedState(state)
		require.True(t, errors.ErrChangefeedUpdateRefused.Equal(err))
		require.Contains(t, err.Error(), string(state))
	}
}

// TestResumeChangefeedRejectsNormalBeforeGC covers the HTTP resume regression:
// a normal changefeed must fail before the handler requests PD/etcd clients for
// GC safepoint/barrier setup or calls the coordinator resume path.
func TestResumeChangefeedRejectsNormalBeforeGC(t *testing.T) {
	gin.SetMode(gin.TestMode)

	co := &resumeNormalCoordinator{}
	srv := mock.NewMockServer(gomock.NewController(t))
	srv.EXPECT().GetCoordinator().Return(co, nil)
	h := &OpenAPIV2{server: srv}

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/api/v2/changefeeds/test/resume?keyspace=default", nil)
	c.Params = gin.Params{{Key: api.APIOpVarChangefeedID, Value: "test"}}
	c.Set("ctx-keyspace", &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: common.DefaultKeyspaceID},
		State:    keyspacepb.KeyspaceState_ENABLED,
	})

	h.ResumeChangefeed(c)

	require.Len(t, c.Errors, 1)
	require.True(t, errors.ErrChangefeedUpdateRefused.Equal(c.Errors.Last().Err))
	require.False(t, co.resumeCalled)
}

type resumeNormalCoordinator struct {
	server.Coordinator
	handoff       func(string) error
	resumeCalled  bool
	info          *config.ChangeFeedInfo
	status        *config.ChangeFeedStatus
	listInfos     []*config.ChangeFeedInfo
	listStatuses  []*config.ChangeFeedStatus
	updated       *config.ChangeFeedInfo
	persistedInfo *config.ChangeFeedInfo
}

func (c *resumeNormalCoordinator) ListChangefeeds(ctx context.Context, keyspace string) ([]*config.ChangeFeedInfo, []*config.ChangeFeedStatus, error) {
	return c.listInfos, c.listStatuses, nil
}

func (c *resumeNormalCoordinator) GetChangefeed(ctx context.Context, changefeedDisplayName common.ChangeFeedDisplayName) (*config.ChangeFeedInfo, *config.ChangeFeedStatus, error) {
	if c.info != nil {
		info, err := c.info.Clone()
		return info, c.status, err
	}
	changefeedID := common.NewChangeFeedIDWithName(changefeedDisplayName.Name, changefeedDisplayName.Keyspace)
	return &config.ChangeFeedInfo{
		ChangefeedID: changefeedID,
		State:        config.StateNormal,
	}, &config.ChangeFeedStatus{
		CheckpointTs: 123,
	}, nil
}

func (c *resumeNormalCoordinator) GetPersistedChangefeedInfo(ctx context.Context, id common.ChangeFeedID) (*config.ChangeFeedInfo, error) {
	if c.persistedInfo != nil {
		return c.persistedInfo.Clone()
	}
	return &config.ChangeFeedInfo{
		ChangefeedID: id,
		State:        config.StateNormal,
	}, nil
}

func TestChangefeedTargetTsValidation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name      string
		resume    bool
		target    uint64
		overwrite uint64
		refused   bool
	}{
		{name: "update before checkpoint", target: 99, refused: true},
		{name: "update at checkpoint", target: 100},
		{name: "update after checkpoint", target: 101},
		{name: "resume before checkpoint", resume: true, target: 99, refused: true},
		{name: "resume overwrite beyond target", resume: true, target: 100, overwrite: 101, refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &config.ChangeFeedInfo{
				ChangefeedID: common.NewChangefeedID4Test("default", "test"), StartTs: 80,
				State: config.StateStopped, SinkURI: "blackhole://", Config: config.GetDefaultReplicaConfig(),
			}
			if tc.resume {
				info.TargetTs = tc.target
			}
			co := &resumeNormalCoordinator{info: info, persistedInfo: info, status: &config.ChangeFeedStatus{CheckpointTs: 100}}
			srv := mock.NewMockServer(gomock.NewController(t))
			srv.EXPECT().GetCoordinator().Return(co, nil)
			if !tc.refused {
				srv.EXPECT().GetPdClient().Return(&gc.MockPDClient{ClusterID: 1}).AnyTimes()
			}
			h := &OpenAPIV2{server: srv}
			body := map[string]uint64{"target_ts": tc.target}
			if tc.resume {
				body = map[string]uint64{"overwrite_checkpoint_ts": tc.overwrite}
			}
			data, err := json.Marshal(body)
			require.NoError(t, err)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/changefeeds/test", strings.NewReader(string(data)))
			c.Params = gin.Params{{Key: api.APIOpVarChangefeedID, Value: "test"}}
			c.Set("ctx-keyspace", &keyspacepb.KeyspaceMeta{State: keyspacepb.KeyspaceState_ENABLED})
			if tc.resume {
				h.ResumeChangefeed(c)
			} else {
				h.UpdateChangefeed(c)
			}
			if tc.refused {
				require.Len(t, c.Errors, 1)
				require.Nil(t, co.updated)
				require.False(t, co.resumeCalled)
				if tc.resume {
					require.True(t, errors.ErrTargetTsBeforeStartTs.Equal(c.Errors.Last().Err))
				} else {
					require.True(t, errors.ErrChangefeedUpdateRefused.Equal(c.Errors.Last().Err))
				}
			} else {
				require.Empty(t, c.Errors)
				require.Equal(t, tc.target, co.updated.TargetTs)
			}
		})
	}
}

func (c *resumeNormalCoordinator) CreateChangefeed(ctx context.Context, info *config.ChangeFeedInfo, gcServiceID string) error {
	if c.handoff != nil {
		return c.handoff(gcServiceID)
	}
	return nil
}

func (c *resumeNormalCoordinator) ResumeChangefeed(ctx context.Context, id common.ChangeFeedID, newCheckpointTs uint64, overwriteCheckpointTs bool, gcServiceID string) error {
	c.resumeCalled = true
	if c.handoff != nil {
		return c.handoff(gcServiceID)
	}
	return nil
}

func (c *resumeNormalCoordinator) UpdateChangefeed(ctx context.Context, change *config.ChangeFeedInfo) error {
	c.updated = change
	return nil
}

func (c *resumeNormalCoordinator) Initialized() bool { return true }

type deleteMissingServer struct {
	server.Server
	coordinator server.Coordinator
	etcdClient  etcd.CDCEtcdClient
}

func (s *deleteMissingServer) GetCoordinator() (server.Coordinator, error) {
	return s.coordinator, nil
}

func (s *deleteMissingServer) GetEtcdClient() etcd.CDCEtcdClient {
	return s.etcdClient
}

type deleteMissingCoordinator struct {
	server.Coordinator
	removeCalled bool
}

func (c *deleteMissingCoordinator) Initialized() bool {
	return true
}

func (c *deleteMissingCoordinator) GetChangefeed(
	_ context.Context,
	changefeedDisplayName common.ChangeFeedDisplayName,
) (*config.ChangeFeedInfo, *config.ChangeFeedStatus, error) {
	return nil, nil, errors.ErrChangeFeedNotExists.GenWithStackByArgs(changefeedDisplayName.String())
}

func (c *deleteMissingCoordinator) RemoveChangefeed(
	_ context.Context,
	_ common.ChangeFeedID,
) (uint64, error) {
	c.removeCalled = true
	return 0, nil
}

// TestMaskSinkURIForError verifies that error messages mask sensitive sink URI
// fields. It checks both a valid URI with secret query parameters and an invalid
// URI parse error that previously exposed raw credentials.
func TestMaskSinkURIForError(t *testing.T) {
	sinkURI := "kafka://127.0.0.1:9092/topic?protocol=canal-json" +
		"&sasl-user=ticdc&sasl-password=verysecure&secret-access-key=rawsecret"

	maskedURI := util.MaskSensitiveDataInURIForError(sinkURI)
	require.NotContains(t, maskedURI, "verysecure")
	require.NotContains(t, maskedURI, "rawsecret")
	require.Contains(t, maskedURI, "sasl-password=xxxxx")
	require.Contains(t, maskedURI, "secret-access-key=xxxxx")
	require.Contains(t, maskedURI, "sasl-user=ticdc")

	invalidURI := "mysql://root:verysecure@127.0.0.1/%zz"
	require.Equal(t, "<invalid uri>", util.MaskSensitiveDataInURIForError(invalidURI))

	err := genSinkURIInvalidError(invalidURI, mustParseURLError(t, invalidURI))
	require.NotContains(t, err.Error(), "verysecure")
	require.Contains(t, err.Error(), "<invalid uri>")
	require.Contains(t, err.Error(), `parse "<invalid uri>"`)
	require.Contains(t, err.Error(), "invalid URL escape")
}

func TestCfInfoToAPIModelOmitsReplicaCredentials(t *testing.T) {
	replicaConfig := config.GetDefaultReplicaConfig()
	replicaConfig.Consistent.Storage = new("s3://bucket/redo?secret-access-key=redo-secret-sentinel")
	replicaConfig.Sink.PulsarConfig = &config.PulsarConfig{
		AuthenticationToken: new("pulsar-token-sentinel"), BasicPassword: new("pulsar-password-sentinel"),
		OAuth2: &config.OAuth2{
			OAuth2PrivateKey: "pulsar-key-sentinel",
			OAuth2IssuerURL:  "https://user:pulsar-issuer-secret-sentinel@oauth.example.com",
		},
	}
	replicaConfig.Sink.SchemaRegistry = util.AddressOf(
		"https://registry-user:registry-password-sentinel@registry.example.com?access-key=registry-access-sentinel")
	replicaConfig.Sink.KafkaConfig = &config.KafkaConfig{
		SASLUser:              util.AddressOf("ticdc-user"),
		SASLPassword:          util.AddressOf("plain-password-sentinel"),
		SASLGssAPIPassword:    util.AddressOf("gssapi-password-sentinel"),
		SASLOAuthClientID:     util.AddressOf("oauth-client-id"),
		SASLOAuthClientSecret: util.AddressOf("oauth-secret-sentinel"),
		SASLOAuthTokenURL: util.AddressOf(
			"https://oauth.example.com/token?client_secret=token-url-secret-sentinel&audience=ticdc"),
		Key: util.AddressOf("private-key-sentinel"),
		LargeMessageHandle: &config.LargeMessageHandleConfig{
			ClaimCheckStorageURI: "s3://bucket/prefix?access-key=claim-check-secret-sentinel",
		},
		GlueSchemaRegistryConfig: &config.GlueSchemaRegistryConfig{
			AccessKey:       "glue-access-sentinel",
			SecretAccessKey: "glue-secret-sentinel",
			Token:           "glue-token-sentinel",
		},
	}
	info := &config.ChangeFeedInfo{
		ChangefeedID: common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName),
		SinkURI: "kafka://sink-user:sink-password-sentinel@127.0.0.1:9092/topic" +
			"?protocol=canal-json&sasl-password=uri-sasl-password-sentinel&secret-access-key=uri-secret-sentinel",
		Config: replicaConfig,
	}
	status := &config.ChangeFeedStatus{CheckpointTs: 123}
	original, err := info.Marshal()
	require.NoError(t, err)

	apiInfo := CfInfoToAPIModel(info, status, nil)
	response, err := apiInfo.Marshal()
	require.NoError(t, err)

	require.NotContains(t, response, "sentinel")
	require.Contains(t, apiInfo.SinkURI, "sink-user:xxxxx@")
	require.Contains(t, apiInfo.SinkURI, "sasl-password=xxxxx")
	require.Contains(t, apiInfo.SinkURI, "secret-access-key=xxxxx")
	for _, accept := range []string{"application/json", "application/toml"} {
		t.Run(accept, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			ctx, _ := gin.CreateTestContext(recorder)
			ctx.Request = httptest.NewRequest(http.MethodGet, "/", nil)
			ctx.Request.Header.Set("Accept", accept)
			respondWithFormat(ctx, http.StatusOK, apiInfo)
			require.Equal(t, http.StatusOK, recorder.Code)
			var decoded ChangeFeedInfo
			if accept == "application/toml" {
				_, err = toml.Decode(recorder.Body.String(), &decoded)
			} else {
				err = json.Unmarshal(recorder.Body.Bytes(), &decoded)
			}
			require.NoError(t, err)
			require.Equal(t, apiInfo.Config.Sink, decoded.Config.Sink)
		})
	}
	// Omitted credentials can be retained by an update without exposing them.
	require.Nil(t, apiInfo.Config.Sink.KafkaConfig.SASLPassword)
	require.Equal(t, "ticdc-user", *apiInfo.Config.Sink.KafkaConfig.SASLUser)

	// The display copy masks credentials without modifying the source config.
	masked, err := apiInfo.CloneWithMaskedSensitiveData()
	require.NoError(t, err)
	output, err := masked.Marshal()
	require.NoError(t, err)
	require.NotContains(t, output, "sentinel")
	require.Nil(t, apiInfo.Config.Sink.KafkaConfig.SASLPassword)
	after, err := info.Marshal()
	require.NoError(t, err)
	require.Equal(t, original, after)
}

func TestUpdateChangefeedValidatesCredentialsBeforePersistence(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	previous, _ := appcontext.TryGetService[keyspace.Manager](appcontext.KeyspaceManager)
	t.Cleanup(func() { appcontext.SetService(appcontext.KeyspaceManager, previous) })
	manager := keyspace.NewMockManager(gomock.NewController(t))
	manager.EXPECT().GetStorage(gomock.Any(), common.DefaultKeyspaceName).Return(store, nil).AnyTimes()
	appcontext.SetService[keyspace.Manager](appcontext.KeyspaceManager, manager)

	for _, tc := range []struct {
		name        string
		password    *string
		brokerPass  string
		useURI      bool
		wantFailure bool
	}{
		{name: "read modify update", brokerPass: "stored-password-sentinel"},
		{name: "new password", password: new("new-password-sentinel"), brokerPass: "new-password-sentinel"},
		{name: "invalid password", password: new("bad-password-sentinel"), brokerPass: "stored-password-sentinel", wantFailure: true},
		{name: "empty password", password: new(""), brokerPass: "stored-password-sentinel", wantFailure: true},
		{name: "literal scalar mask", password: new("******"), brokerPass: "******"},
		{name: "literal URI mask", password: new("xxxxx"), brokerPass: "xxxxx", useURI: true},
		{name: "invalid URI password", password: new("bad-password-sentinel"), brokerPass: "stored-password-sentinel", useURI: true, wantFailure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "test"),
				kfake.EnableSASL(), kfake.Superuser("PLAIN", "alice", tc.brokerPass))
			t.Cleanup(cluster.Close)
			cfg := config.GetDefaultReplicaConfig()
			cfg.Sink.Protocol = new("open-protocol")
			cfg.Sink.KafkaConfig = &config.KafkaConfig{
				SASLUser: new("alice"), SASLPassword: new("stored-password-sentinel"), SASLMechanism: new("PLAIN"),
			}
			cfg.Consistent.Storage = new("s3://bucket/redo?secret-access-key=redo-secret-sentinel")
			stored := &config.ChangeFeedInfo{
				ChangefeedID: common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName),
				SinkURI:      "kafka://" + cluster.ListenAddrs()[0] + "/test?kafka-client=franz&required-acks=1",
				State:        config.StateStopped, Config: cfg,
			}
			original, err := stored.Marshal()
			require.NoError(t, err)
			co := &resumeNormalCoordinator{info: stored, status: &config.ChangeFeedStatus{CheckpointTs: 1}}
			srv := mock.NewMockServer(gomock.NewController(t))
			srv.EXPECT().GetCoordinator().Return(co, nil)
			srv.EXPECT().GetPdClient().Return(&gc.MockPDClient{ClusterID: 1}).AnyTimes()
			h := OpenAPIV2{server: srv}
			request := &ChangefeedConfig{}
			if tc.useURI {
				request.SinkURI = stored.SinkURI + "&sasl-user=alice&sasl-mechanism=PLAIN&sasl-password=" + *tc.password
			} else {
				request.ReplicaConfig = CfInfoToAPIModel(stored, co.status, nil).Config
				request.ReplicaConfig.MemoryQuota = new(uint64(2097152))
				if tc.password != nil {
					request.ReplicaConfig.Sink.KafkaConfig.SASLPassword = tc.password
				}
			}
			body, err := json.Marshal(request)
			require.NoError(t, err)
			router := gin.New()
			router.Use(middleware.ErrorHandleMiddleware())
			router.PUT("/changefeeds/:changefeed_id", func(c *gin.Context) {
				c.Set("ctx-keyspace", &keyspacepb.KeyspaceMeta{State: keyspacepb.KeyspaceState_ENABLED})
				h.UpdateChangefeed(c)
			})
			w := httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest(http.MethodPut, "/changefeeds/test", strings.NewReader(string(body))))
			if tc.wantFailure {
				require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
				require.Nil(t, co.updated)
			} else {
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				require.NotNil(t, co.updated)
				require.Equal(t, cfg.Consistent.Storage, co.updated.Config.Consistent.Storage)
				if tc.useURI {
					require.Equal(t, request.SinkURI, co.updated.SinkURI)
				} else {
					require.Equal(t, tc.brokerPass, *co.updated.Config.Sink.KafkaConfig.SASLPassword)
				}
			}
			require.NotContains(t, w.Body.String(), "sentinel")
			after, err := stored.Marshal()
			require.NoError(t, err)
			require.Equal(t, original, after)
		})
	}
}

func mustParseURLError(t *testing.T, rawURL string) error {
	t.Helper()

	_, err := url.Parse(rawURL)
	require.Error(t, err)
	return err
}

// TestVerifyRouteConflict covers route conflict detection for eligible and
// ineligible source tables. It exercises the safe cases first, then verifies
// that conflicts report both the shared target table and conflicting sources.
func TestVerifyRouteConflict(t *testing.T) {
	t.Parallel()

	changefeedID := common.NewChangeFeedIDWithName("test-changefeed", common.DefaultKeyspaceName)
	replicaCfg := config.GetDefaultReplicaConfig()
	replicaCfg.Sink.DispatchRules = []*config.DispatchRule{
		{Matcher: []string{"db1.*"}, TargetSchema: "archive", TargetTable: "{table}"},
		{Matcher: []string{"db2.*"}, TargetSchema: "archive", TargetTable: "{table}"},
	}

	eligibleTables := []common.TableName{{Schema: "db1", Table: "orders"}}
	ineligibleTables := []common.TableName{{Schema: "db2", Table: "orders"}}

	replicaCfg.ForceReplicate = util.AddressOf(false)
	replicaCfg.IgnoreIneligibleTable = util.AddressOf(true)
	require.NoError(t, verifyRouteConflict(changefeedID, eligibleTables, ineligibleTables, replicaCfg))

	replicaCfg.IgnoreIneligibleTable = util.AddressOf(false)
	require.NoError(t, verifyRouteConflict(changefeedID, eligibleTables, ineligibleTables, replicaCfg))

	err := verifyRouteConflict(
		changefeedID,
		[]common.TableName{{Schema: "db1", Table: "orders"}, {Schema: "db2", Table: "orders"}},
		ineligibleTables,
		replicaCfg,
	)
	require.Error(t, err)
	require.True(t, errors.ErrTableRouteConflict.Equal(err))

	replicaCfg.ForceReplicate = util.AddressOf(true)
	err = verifyRouteConflict(changefeedID, eligibleTables, ineligibleTables, replicaCfg)
	require.Error(t, err)
	require.True(t, errors.ErrTableRouteConflict.Equal(err))
	require.Contains(t, err.Error(), "target `archive`.`orders`")
	require.Contains(t, err.Error(), "source `db1`.`orders`")
	require.Contains(t, err.Error(), "source `db2`.`orders`")

	replicaCfg.ForceReplicate = util.AddressOf(false)
	replicaCfg.Sink.DispatchRules = []*config.DispatchRule{
		{Matcher: []string{"db2.*"}, TargetSchema: "db1", TargetTable: "{table}"},
	}
	err = verifyRouteConflict(
		changefeedID,
		[]common.TableName{{Schema: "db1", Table: "orders"}, {Schema: "db2", Table: "orders"}},
		nil,
		replicaCfg,
	)
	require.Error(t, err)
	require.True(t, errors.ErrTableRouteConflict.Equal(err))
	require.Contains(t, err.Error(), "target `db1`.`orders`")
	require.Contains(t, err.Error(), "source `db1`.`orders`")
	require.Contains(t, err.Error(), "source `db2`.`orders`")
}

func TestRouteMatcherValidation(t *testing.T) {
	changefeedID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	for _, tc := range []struct {
		name       string
		eligible   []common.TableName
		ineligible []common.TableName
	}{
		{name: "empty"},
		{name: "eligible", eligible: []common.TableName{{Schema: "sales", Table: "orders"}}},
		{name: "ineligible", ineligible: []common.TableName{{Schema: "sales", Table: "orders"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, forceReplicate := range []bool{false, true} {
				cfg := config.GetDefaultReplicaConfig()
				cfg.ForceReplicate = util.AddressOf(forceReplicate)
				cfg.Sink.DispatchRules = []*config.DispatchRule{{
					Matcher: []string{"["}, TargetSchema: "archive",
				}}
				err := verifyRouteConflict(changefeedID, tc.eligible, tc.ineligible, cfg)
				code, ok := errors.RFCCode(err)
				require.True(t, ok)
				require.Equal(t, errors.ErrInvalidTableRoutingRule.RFCCode(), code)

				cfg.Sink.DispatchRules[0].Matcher = []string{"sales.*"}
				require.NoError(t, verifyRouteConflict(changefeedID, tc.eligible, tc.ineligible, cfg))
			}
		})
	}
}

func TestVerifyTablesForSinkValidatesStorageColumnSelectors(t *testing.T) {
	t.Parallel()

	replicaCfg := config.GetDefaultReplicaConfig()
	replicaCfg.Sink.ColumnSelectors = []*config.ColumnSelector{
		{Matcher: []string{"test.t"}, Columns: []string{"name"}},
	}
	tableInfos := []*common.TableInfo{newTableInfoWithPrimaryKeyForTest()}

	err := verifyTablesForSink(replicaCfg, config.FileScheme, "", config.ProtocolCanalJSON, tableInfos)
	require.Error(t, err)
	require.True(t, errors.ErrColumnSelectorFailed.Equal(err))

	replicaCfg.Sink.ColumnSelectors[0].Columns = []string{"id", "name"}
	require.NoError(t, verifyTablesForSink(replicaCfg, config.FileScheme, "", config.ProtocolCanalJSON, tableInfos))
}

func TestVerifyTablesForSinkCaseSensitive(t *testing.T) {
	for _, tc := range []struct {
		name          string
		caseSensitive *bool
	}{
		{name: "unset"},
		{name: "insensitive", caseSensitive: util.AddressOf(false)},
		{name: "sensitive", caseSensitive: util.AddressOf(true)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, scheme := range []string{config.FileScheme, config.KafkaScheme, config.PulsarScheme} {
				t.Run(scheme, func(t *testing.T) {
					cfg := config.GetDefaultReplicaConfig()
					cfg.CaseSensitive = tc.caseSensitive
					cfg.Sink.ColumnSelectors = []*config.ColumnSelector{{
						Matcher: []string{"Test.*"}, Columns: []string{"name"},
					}}
					// Exercise the CLI/API conversion before checking the effective matcher.
					cfg = ToAPIReplicaConfig(cfg).ToInternalReplicaConfig()
					tables := []*common.TableInfo{newTableInfoWithPrimaryKeyForTest()}
					err := verifyTablesForSink(cfg, scheme, "default-topic", config.ProtocolCanalJSON, tables)
					if util.GetOrZero(tc.caseSensitive) {
						require.NoError(t, err)
					} else {
						require.True(t, errors.ErrColumnSelectorFailed.Equal(err), "%v", err)
					}
					if config.IsMQScheme(scheme) {
						cfg.Sink.ColumnSelectors = nil
						cfg.Sink.DispatchRules = []*config.DispatchRule{{
							Matcher: []string{"Test.*"}, PartitionRule: "index-value", IndexName: "missing_index",
						}}
						err = verifyTablesForSink(cfg, scheme, "default-topic", config.ProtocolCanalJSON, tables)
						if util.GetOrZero(tc.caseSensitive) {
							require.NoError(t, err)
						} else {
							require.True(t, errors.ErrDispatcherFailed.Equal(err), "%v", err)
						}
					}
				})
			}
		})
	}
}

func newTableInfoWithPrimaryKeyForTest() *common.TableInfo {
	idFieldType := types.NewFieldType(mysql.TypeLong)
	idFieldType.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)

	return common.WrapTableInfo("test", &timodel.TableInfo{
		ID:         1,
		Name:       ast.NewCIStr("t"),
		PKIsHandle: true,
		Columns: []*timodel.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("id"),
				FieldType: *idFieldType,
				State:     timodel.StatePublic,
			},
			{
				ID:        2,
				Name:      ast.NewCIStr("name"),
				FieldType: *types.NewFieldType(mysql.TypeVarchar),
				State:     timodel.StatePublic,
			},
		},
	})
}

type syncedCoordinator struct{ resumeNormalCoordinator }

func (*syncedCoordinator) RequestResolvedTsFromLogCoordinator(context.Context, common.ChangeFeedDisplayName) {
}

// The runtime-only lookup deliberately omits the persisted bootstrap state.
func (c *syncedCoordinator) GetRuntimeChangefeed(context.Context, common.ChangeFeedDisplayName) (*config.ChangeFeedInfo, *config.ChangeFeedStatus, error) {
	status := *c.status
	status.Snapshot = nil
	return c.info, &status, nil
}

func TestSnapshotSyncedRequiresCommit(t *testing.T) {
	for _, tc := range []struct {
		name       string
		state      *protocol.State
		wantSynced bool
	}{
		{"uninitialized", nil, false},
		{"applying", &protocol.State{Phase: "APPLYING"}, false},
		{"draining", &protocol.State{Phase: "DRAINING"}, false},
		{"committed", &protocol.State{Phase: "SNAPSHOT_COMMITTED"}, true},
		{"incremental", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.GetDefaultReplicaConfig()
			if tc.name != "incremental" {
				cfg.Snapshot = &protocol.Config{BackupURI: "s3://bucket/data.packed.meta"}
			}
			ts := oracle.GoTimeToTS(time.Now().Add(-5 * time.Second))
			co := &syncedCoordinator{}
			co.info = &config.ChangeFeedInfo{Config: cfg, StartTs: ts, State: config.StateNormal}
			co.status = &config.ChangeFeedStatus{CheckpointTs: ts, Snapshot: tc.state}
			srv := mock.NewMockServer(gomock.NewController(t))
			srv.EXPECT().GetCoordinator().Return(co, nil)
			srv.EXPECT().GetPdClient().Return(&gc.MockPDClient{})
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodGet, "/changefeeds/test/synced", nil)
			h := OpenAPIV2{server: srv}
			h.synced(c)
			require.Empty(t, c.Errors)
			require.Equal(t, http.StatusOK, w.Code)
			var result SyncedStatus
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
			require.Equal(t, tc.wantSynced, result.Synced)
			require.Equal(t, tc.wantSynced, CfInfoToAPIModel(co.info, co.status, nil).BootstrapComplete)
		})
	}
}

func TestSnapshotConfigValidationByPhase(t *testing.T) {
	cfg := config.GetDefaultReplicaConfig()
	cfg.Snapshot = &protocol.Config{BackupURI: "s3://bucket/data.packed.meta"}
	cfg.Filter.IgnoreTxnStartTs = []uint64{101}
	uri, err := url.Parse("tidb://db")
	require.NoError(t, err)
	info := &config.ChangeFeedInfo{Config: cfg, SinkURI: uri.String()}
	require.ErrorContains(t, validateReplicaConfig(info, nil, uri), "ignore-txn-start-ts")
	status := &config.ChangeFeedStatus{Snapshot: &protocol.State{Phase: "APPLYING"}}
	require.ErrorContains(t, validateReplicaConfig(info, status, uri), "ignore-txn-start-ts")
	status.Snapshot.Phase = "SNAPSHOT_COMMITTED"
	require.NoError(t, validateReplicaConfig(info, status, uri))
}

func TestSnapshotUpdateRejectsInvalidWorkersBeforePersistence(t *testing.T) {
	cfg := config.GetDefaultReplicaConfig()
	cfg.Snapshot = &protocol.Config{BackupURI: "s3://bucket/data.packed.meta", BackupDigest: protocol.Digest(nil)}
	co := &resumeNormalCoordinator{
		info: &config.ChangeFeedInfo{
			ChangefeedID: common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName),
			State:        config.StateStopped, Config: cfg, SinkURI: "tidb://db",
		},
		status: &config.ChangeFeedStatus{Snapshot: &protocol.State{Phase: "APPLYING"}},
	}
	srv := mock.NewMockServer(gomock.NewController(t))
	srv.EXPECT().GetCoordinator().Return(co, nil)
	h := OpenAPIV2{server: srv}
	router := gin.New()
	router.Use(middleware.ErrorHandleMiddleware())
	router.PUT("/changefeeds/:changefeed_id", func(c *gin.Context) {
		middleware.SetKeyspaceInContext(c, &keyspacepb.KeyspaceMeta{State: keyspacepb.KeyspaceState_ENABLED})
		h.UpdateChangefeed(c)
	})
	w := httptest.NewRecorder()
	body := strings.NewReader(`{"replica_config":{"snapshot":{"export-workers":1,"apply-workers":33}}}`)
	router.ServeHTTP(w, httptest.NewRequest(http.MethodPut, "/changefeeds/test", body))
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), "apply-workers")
	require.Nil(t, co.updated)
}

func TestResolveSnapshotBeforeDefaultStartTS(t *testing.T) {
	srv := mock.NewMockServer(gomock.NewController(t))
	srv.EXPECT().GetPdClient().Return(&gc.MockPDClient{ClusterID: 123}).Times(2)
	h := OpenAPIV2{server: srv}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/changefeeds?keyspace=tenant", nil)
	middleware.SetKeyspaceInContext(c, &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 7}, Name: "tenant", State: keyspacepb.KeyspaceState_ENABLED})
	previous := config.GetGlobalServerConfig()
	server := *previous
	server.SnapshotCSEBinary = "cse-ctl"
	// PackedBackup{cluster_id:123,backup_ts:42,keyspace_id:7}
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte{0x10, 123, 0x18, 42, 0x28, 7})
	}))
	defer store.Close()
	t.Setenv("DFS_S3_ENDPOINT", store.URL)
	t.Setenv("DFS_S3_KEY_ID", "test")
	t.Setenv("DFS_S3_SECRET_KEY", "test")
	config.StoreGlobalServerConfig(&server)
	t.Cleanup(func() { config.StoreGlobalServerConfig(previous) })
	cfg := &ChangefeedConfig{ReplicaConfig: GetDefaultReplicaConfig()}
	require.NoError(t, h.resolveSnapshot(c, cfg))
	require.Zero(t, cfg.StartTs)
	require.NoError(t, json.Unmarshal([]byte(`{"snapshot":{"backup-uri":"s3://bucket/100000.packed.meta"}}`), cfg.ReplicaConfig))
	require.NoError(t, h.resolveSnapshot(c, cfg))
	require.EqualValues(t, 42, cfg.StartTs)
	require.NotEmpty(t, cfg.ReplicaConfig.Snapshot.BackupDigest)
	cfg.StartTs = 43
	require.ErrorContains(t, h.resolveSnapshot(c, cfg), "start-ts")
}
