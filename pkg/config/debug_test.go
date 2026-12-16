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

package config

import (
	"encoding/json"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/stretchr/testify/require"
)

func TestPullerConfigValidateAndAdjustRegionRequestWindow(t *testing.T) {
	defaultCfg := NewDefaultPullerConfig()
	require.Equal(t, 32, defaultCfg.PendingRegionRequestQueueSize)
	require.Equal(t, 4, defaultCfg.RegionRequestMaxWindowMultiplier)
	require.Equal(
		t,
		TomlDuration(DefaultOldStartTsScanLowPriorityThreshold),
		defaultCfg.OldStartTsScanLowPriorityThreshold,
	)
	require.Equal(t, uint64(1024*1024*1024), defaultCfg.MemoryQuota)
	require.Equal(t, uint64(8*1024*1024), defaultCfg.ScanBaseSize)

	cfg := &PullerConfig{
		PendingRegionRequestQueueSize:      -1,
		RegionRequestMaxWindowMultiplier:   0,
		OldStartTsScanLowPriorityThreshold: 0,
	}
	cfg.ValidateAndAdjust()
	require.Equal(t, defaultCfg.PendingRegionRequestQueueSize, cfg.PendingRegionRequestQueueSize)
	require.Equal(t, defaultCfg.RegionRequestMaxWindowMultiplier, cfg.RegionRequestMaxWindowMultiplier)
	require.Equal(t, defaultCfg.OldStartTsScanLowPriorityThreshold, cfg.OldStartTsScanLowPriorityThreshold)
	require.Equal(t, defaultCfg.MemoryQuota, cfg.MemoryQuota)
	require.Equal(t, defaultCfg.ScanBaseSize, cfg.ScanBaseSize)
}

func TestServerPullerSplitConfig(t *testing.T) {
	t.Parallel()
	cfg := GetDefaultServerConfig()
	require.Equal(t, PullerSplitConfig{EnableSpanSplit: true, RegionThreshold: 500000, RegionCountPerSpan: 100000}, cfg.Debug.Puller.SpanSplit)
	meta, err := toml.Decode(`[debug.puller.span-split]
region-threshold = 600000
region-count-per-span = 200000
`, cfg)
	require.NoError(t, err)
	require.Empty(t, meta.Undecoded())
	require.NoError(t, cfg.ValidateAndAdjust())
	require.Equal(t, PullerSplitConfig{EnableSpanSplit: true, RegionThreshold: 600000, RegionCountPerSpan: 200000}, cfg.Debug.Puller.SpanSplit)
	data, err := json.Marshal(cfg.Debug.Puller.SpanSplit)
	require.NoError(t, err)
	require.JSONEq(t, `{"enabled":true,"region_threshold":600000,"region_count_per_span":200000}`, string(data))
	clone := cfg.Clone()
	require.Equal(t, cfg.Debug.Puller, clone.Debug.Puller)
	clone.Debug.Puller.SpanSplit.EnableSpanSplit = false
	require.True(t, cfg.Debug.Puller.SpanSplit.EnableSpanSplit)

	cfg = GetDefaultServerConfig()
	cfg.Debug.Puller = nil
	require.NoError(t, cfg.ValidateAndAdjust())
	require.Equal(t, *NewDefaultPullerSplitConfig(), cfg.Debug.Puller.SpanSplit)

	meta, err = toml.Decode(`[debug.puller.span-split]
enabled = false
`, cfg)
	require.NoError(t, err)
	require.Empty(t, meta.Undecoded())
	require.NoError(t, cfg.ValidateAndAdjust())
	require.Equal(t, PullerSplitConfig{EnableSpanSplit: false, RegionThreshold: 500000, RegionCountPerSpan: 100000}, cfg.Debug.Puller.SpanSplit)

	const (
		thresholdErr = "[CDC:ErrInvalidServerOption]debug.puller.span-split.region-threshold must be at least 200000"
		perSpanErr   = "[CDC:ErrInvalidServerOption]debug.puller.span-split.region-count-per-span must be at least 50000"
	)
	for _, test := range []struct {
		threshold int
		perSpan   int
		wantErr   string
	}{
		{500000, 100000, ""},
		{200000, 50000, ""},
		{200000, 200000, ""},
		{500000, 500001, ""},
		{199999, 50000, thresholdErr},
		{200000, 49999, perSpanErr},
		{0, 100000, thresholdErr},
		{-1, 100000, thresholdErr},
		{500000, 0, perSpanErr},
		{500000, -1, perSpanErr},
	} {
		cfg := GetDefaultServerConfig()
		cfg.Debug.Puller.SpanSplit.RegionThreshold = test.threshold
		cfg.Debug.Puller.SpanSplit.RegionCountPerSpan = test.perSpan
		err := cfg.ValidateAndAdjust()
		if test.wantErr == "" {
			require.NoError(t, err)
			require.Equal(t, test.perSpan, cfg.Debug.Puller.SpanSplit.RegionCountPerSpan)
		} else {
			require.True(t, errors.ErrInvalidServerOption.Equal(err))
			require.EqualError(t, err, test.wantErr)
		}
	}
}

func TestDefaultEventServiceScanLimit(t *testing.T) {
	require.Equal(t, 512*1024*1024, GetDefaultServerConfig().Debug.EventService.ScanLimitInBytes)
}
