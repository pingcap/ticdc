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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package replica

import (
	"fmt"
	"testing"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
)

func TestPitrRegistrationStartBoundary(t *testing.T) {
	for _, committed := range []uint64{90, 100, 110} {
		t.Run(fmt.Sprint(committed), func(t *testing.T) {
			span := NewSpanReplication(common.NewChangeFeedIDWithName("pitr", common.DefaultKeyspaceName), common.NewDispatcherID(),
				1, getTableSpanByID(4), 100, common.DefaultMode, false)
			span.BindCommittedCheckpointTs(atomic.NewUint64(committed))
			msg := span.NewAddDispatcherMessage("node1", heartbeatpb.OperatorType_O_Add, 7)
			req := msg.Message[0].(*heartbeatpb.ScheduleDispatcherRequest)
			require.Equal(t, max(uint64(100), committed), req.Config.StartTs)
		})
	}
}
