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

package metering

import (
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/stretchr/testify/require"
)

func TestAccumulatorObserveEpochBumpAndDeletion(t *testing.T) {
	t.Parallel()

	acc := newAccumulator()
	cf1 := common.NewChangeFeedIDWithName("cf-1", "ks-1")
	cf2 := common.NewChangeFeedIDWithName("cf-2", "ks-1")

	acc.observe(cf1, 0, 0)
	acc.observe(cf2, 5, 1000)

	acc.observe(cf1, 1, 100)
	acc.observe(cf1, 1, 100)
	acc.observe(cf1, 1, 80)
	acc.observe(cf2, 5, 1400)
	acc.observe(cf2, 5, 1200)

	records, total := acc.snapshot()
	require.Equal(t, uint64(500), total)
	require.Len(t, records, 2)
	byCF := make(map[string]uint64, len(records))
	for _, rec := range records {
		byCF[rec.ChangefeedID.Name()] = rec.EffectiveBytes
	}
	require.Equal(t, map[string]uint64{"cf-1": 100, "cf-2": 400}, byCF)

	// Concurrently observe before commit so commit deducts only the snapshot (leaving 25 for cf1).
	acc.observe(cf1, 1, 125)
	acc.forget(cf1)
	acc.commit(records)

	records, total = acc.snapshot()
	require.Equal(t, uint64(25), total)
	require.Len(t, records, 1)
	require.Equal(t, "cf-1", records[0].ChangefeedID.Name())
	require.Equal(t, uint64(25), records[0].EffectiveBytes)
	acc.commit(records)

	acc.observe(cf2, 6, 120)
	records, total = acc.snapshot()
	require.Equal(t, uint64(120), total)
	require.Len(t, records, 1)
	require.Equal(t, "cf-2", records[0].ChangefeedID.Name())
	require.Equal(t, uint64(120), records[0].EffectiveBytes)
	acc.commit(records)

	records, total = acc.snapshot()
	require.Empty(t, records)
	require.Zero(t, total)
}
