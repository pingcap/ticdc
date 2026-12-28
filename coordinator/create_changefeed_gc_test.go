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
	"context"
	"fmt"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/coordinator/changefeed"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/stretchr/testify/require"
)

func TestCreateChangefeedDoesNotUpdateGCSafepoint(t *testing.T) {
	for _, state := range []config.FeedState{config.StateNormal, config.StateStopped} {
		t.Run(string(state), func(t *testing.T) {
			co, changefeedDB, backend, gcManager := newGCTestCoordinator(t)

			cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
			info := &config.ChangeFeedInfo{
				ChangefeedID: cfID,
				StartTs:      100,
				State:        state,
				Config:       config.GetDefaultReplicaConfig(),
				SinkURI:      "kafka://127.0.0.1:9092",
				KeyspaceID:   1,
			}

			backend.EXPECT().CreateChangefeed(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, saved *config.ChangeFeedInfo) error {
					require.Equal(t, state, saved.State)
					require.Equal(t, uint64(100), saved.StartTs)
					return nil
				}).Times(1)

			if kerneltype.IsClassic() {
				gcManager.EXPECT().
					TryUpdateServiceGCSafepoint(gomock.Any(), gomock.Any()).
					Times(0)
			} else {
				gcManager.EXPECT().
					TryUpdateKeyspaceGCBarrier(gomock.Any(), gomock.Any(), gomock.Any()).
					Times(0)
			}

			require.NoError(t, co.CreateChangefeed(context.Background(), info, "test-create"))
			if state == config.StateStopped {
				require.Equal(t, 0, changefeedDB.GetAbsentSize())
				require.Equal(t, 1, changefeedDB.GetStoppedSize())
			} else {
				require.Equal(t, 1, changefeedDB.GetAbsentSize())
				require.Equal(t, 0, changefeedDB.GetStoppedSize())
			}
			require.Equal(t, state, changefeedDB.GetByID(cfID).GetInfo().State)
			require.Equal(t, info.StartTs, changefeedDB.GetByID(cfID).GetStatus().CheckpointTs)
			require.Equal(t, info.StartTs, changefeedDB.CalculateGlobalGCSafepoint())
			require.Equal(t, info.StartTs, changefeedDB.CalculateKeyspaceGCBarrier()[common.KeyspaceMeta{ID: 1, Name: cfID.Keyspace()}])
			require.Equal(t, 1, co.gcCleaner.PendingLen())
			if state == config.StateStopped {
				cf := changefeedDB.GetByID(cfID)
				expectResumeChangefeed(t, backend, cfID, cf, info.StartTs)
				require.NoError(t, co.ResumeChangefeed(context.Background(), cfID, info.StartTs, false, "test-resume"))
				// Resume must preserve the still-pending create attempt as well.
				require.Equal(t, 2, co.gcCleaner.PendingLen())
				require.Equal(t, config.StateNormal, cf.GetInfo().State)
				require.Equal(t, info.StartTs, cf.GetStatus().CheckpointTs)
				require.Equal(t, 0, changefeedDB.GetStoppedSize())
				require.Equal(t, 1, changefeedDB.GetAbsentSize())
			}
		})
	}
}

// TestPausedCreationFirstBootstrap verifies that resume, persistence round trips,
// stale owners and failed acknowledgements cannot lose fresh-start semantics.
func TestPausedCreationFirstBootstrap(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%t", restart), func(t *testing.T) {
			co, db, backend, _ := newGCTestCoordinator(t)
			id := common.NewChangeFeedIDWithName("paused", common.DefaultKeyspaceName)
			info := &config.ChangeFeedInfo{
				ChangefeedID: id, State: config.StateStopped,
				BootstrapPending: new(true), StartTs: 100, Epoch: 1,
				Config: config.GetDefaultReplicaConfig(), SinkURI: "mysql://127.0.0.1:3306",
			}
			cf := changefeed.NewChangefeed(id, info, 100, true)
			if restart {
				// Bootstrap loads persisted metadata and constructs with isNew=false.
				data, err := info.Marshal()
				require.NoError(t, err)
				info = &config.ChangeFeedInfo{}
				require.NoError(t, info.Unmarshal([]byte(data)))
				cf = changefeed.NewChangefeed(id, info, 100, false)
			}
			db.AddStoppedChangefeed(cf)
			expectResumeChangefeed(t, backend, id, cf, 100)
			require.NoError(t, co.ResumeChangefeed(context.Background(), id, 100, false, "test-resume"))
			request := func() *heartbeatpb.AddMaintainerRequest {
				return cf.NewAddMaintainerMessage("owner").Message[0].(*heartbeatpb.AddMaintainerRequest)
			}
			require.True(t, request().IsNewChangefeed)
			// Reconstruct after resume as well, covering a failover before scheduling.
			cf = changefeed.NewChangefeed(id, cf.GetInfo(), 100, false)
			db = changefeed.NewChangefeedDB(1)
			co.controller.changefeedDB = db
			db.AddReplicatingMaintainer(cf, "owner")
			require.True(t, request().IsNewChangefeed)
			epoch := cf.GetInfo().Epoch
			status := &heartbeatpb.MaintainerStatus{
				MaintainerEpoch: epoch,
				State:           heartbeatpb.ComponentState_Working, CheckpointTs: 100, FeedState: string(config.StateNormal),
			}
			require.NotNil(t, co.controller.handleSingleMaintainerStatus("owner", status, id))
			require.True(t, request().IsNewChangefeed)
			status.BootstrapDone = true
			require.Nil(t, co.controller.handleSingleMaintainerStatus("other", status, id))
			status.MaintainerEpoch = epoch - 1
			require.Nil(t, co.controller.handleSingleMaintainerStatus("owner", status, id))
			status.MaintainerEpoch = epoch
			backend.EXPECT().FinishInit(gomock.Any(), id, epoch).
				Return(nil, errors.ErrMetaOpFailed.GenWithStackByArgs("test failure"))
			require.Nil(t, co.controller.handleSingleMaintainerStatus("owner", status, id))
			require.True(t, request().IsNewChangefeed)
			updated, err := cf.GetInfo().Clone()
			require.NoError(t, err)
			updated.BootstrapPending = nil
			backend.EXPECT().FinishInit(gomock.Any(), id, epoch).Return(updated, nil)
			require.NotNil(t, co.controller.handleSingleMaintainerStatus("owner", status, id))
			require.False(t, request().IsNewChangefeed)
			// Later resumes/restarts retain normal DDL crash recovery semantics.
			cf = changefeed.NewChangefeed(id, updated, 100, false)
			require.False(t, request().IsNewChangefeed)
		})
	}
}
