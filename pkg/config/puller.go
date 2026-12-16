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

import "github.com/pingcap/ticdc/pkg/errors"

// PullerSplitConfig controls how this server pulls a table key range that covers
// many TiKV Regions. When enabled, one subscription can use several internal
// spans, each with its own event processing and Region progress tracking.
// The caller still receives events and resolved timestamps for the original
// subscription through its existing callbacks. These settings apply to new
// subscriptions for all changefeeds served by this server.
type PullerSplitConfig struct {
	// EnableSpanSplit counts Regions at subscription creation and enables
	// splitting when the count exceeds RegionThreshold. Enabled by default.
	EnableSpanSplit bool `toml:"enabled" json:"enabled"`
	// RegionThreshold is the Region count above which one subscription is split.
	// A subscription covering exactly this many Regions keeps its original span.
	RegionThreshold int `toml:"region-threshold" json:"region_threshold"`
	// RegionCountPerSpan is the target number of Regions per internal span at
	// creation; the last span may have fewer. The chosen key boundaries remain
	// fixed when TiKV later splits or merges Regions.
	RegionCountPerSpan int `toml:"region-count-per-span" json:"region_count_per_span"`
}

// NewDefaultPullerSplitConfig returns the server's default split settings.
func NewDefaultPullerSplitConfig() *PullerSplitConfig {
	return &PullerSplitConfig{
		EnableSpanSplit:    true,
		RegionThreshold:    500000,
		RegionCountPerSpan: 100000,
	}
}

// Validate checks the minimum Region counts and rejects targets above the split threshold.
func (c *PullerSplitConfig) Validate() error {
	if c.RegionThreshold < 200000 {
		return errors.ErrInvalidServerOption.GenWithStackByArgs(
			"debug.puller.span-split.region-threshold must be at least 200000")
	}
	if c.RegionCountPerSpan < 50000 || c.RegionCountPerSpan > c.RegionThreshold {
		return errors.ErrInvalidServerOption.GenWithStackByArgs(
			"debug.puller.span-split.region-count-per-span must be at least 50000 and no greater than debug.puller.span-split.region-threshold")
	}
	return nil
}
