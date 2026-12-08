// Copyright 2023 PingCAP, Inc.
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

package logpuller

import (
	"context"
	"time"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/logservice/logpuller/regionlock"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/tikv/client-go/v2/tikv"
	"go.uber.org/zap"
)

const loadRegionRetryInterval = 100 * time.Millisecond

// forEachRegion visits the Regions covering the entire subscribed span. The
// subscription supplies both the key range and the cancellation/logging identity.
func forEachRegion(
	ctx context.Context,
	regionCache *tikv.RegionCache,
	subscribedSpan *subscribedSpan,
	visit func(*metapb.Region),
) error {
	return forEachRegionInRange(ctx, regionCache, subscribedSpan.span, subscribedSpan, visit)
}

// forEachRegionInRange calls visit for the Regions covering span, in key order. It
// loads metadata in batches and retries gaps before visiting later ranges, so
// the callbacks cover a continuous range from span.StartKey to span.EndKey.
// span may be a subrange of subscribedSpan.span when retrying Region requests;
// subscribedSpan supplies the owning subscription's ID and stopped flag.
// Stopping the subscription ends the walk with nil; context cancellation
// returns the context error.
func forEachRegionInRange(
	ctx context.Context,
	regionCache *tikv.RegionCache,
	span heartbeatpb.TableSpan,
	subscribedSpan *subscribedSpan,
	visit func(*metapb.Region),
) error {
	// Bound the metadata loaded per request, even for subscriptions that cover
	// millions of Regions.
	limit := 1024
	nextSpan := span
	backoffBeforeLoad := false
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if subscribedSpan.stopped.Load() {
			return nil
		}
		if backoffBeforeLoad {
			if err := util.Hang(ctx, loadRegionRetryInterval); err != nil {
				return err
			}
			backoffBeforeLoad = false
		}
		log.Debug("subscription client is going to load regions",
			zap.Uint64("subscriptionID", uint64(subscribedSpan.subID)),
			zap.String("startKey", util.RedactKey(nextSpan.StartKey)),
			zap.String("endKey", util.RedactKey(nextSpan.EndKey)))

		backoff := tikv.NewBackoffer(ctx, tikvRequestMaxBackoff)
		regions, err := regionCache.BatchLoadRegionsWithKeyRange(
			backoff, nextSpan.StartKey, nextSpan.EndKey, limit)
		if err != nil {
			log.Warn("subscription client load regions failed",
				zap.Uint64("subscriptionID", uint64(subscribedSpan.subID)),
				zap.String("startKey", util.RedactKey(nextSpan.StartKey)),
				zap.String("endKey", util.RedactKey(nextSpan.EndKey)),
				zap.Error(err))
			backoffBeforeLoad = true
			continue
		}
		regionMetas := make([]*metapb.Region, 0, len(regions))
		for _, region := range regions {
			if meta := region.GetMeta(); meta != nil {
				regionMetas = append(regionMetas, meta)
			}
		}
		regionMetas = regionlock.CutRegionsLeftCoverSpan(regionMetas, nextSpan)
		if len(regionMetas) == 0 {
			log.Warn("subscription client load regions with holes",
				zap.Uint64("subscriptionID", uint64(subscribedSpan.subID)),
				zap.String("startKey", util.RedactKey(nextSpan.StartKey)),
				zap.String("endKey", util.RedactKey(nextSpan.EndKey)))
			backoffBeforeLoad = true
			continue
		}

		for _, regionMeta := range regionMetas {
			if subscribedSpan.stopped.Load() {
				return nil
			}
			visit(regionMeta)

			nextSpan.StartKey = regionMeta.EndKey
			// The last Region may extend past the requested range. Once its end
			// reaches span.EndKey, the full range has been visited.
			if common.EndCompare(nextSpan.StartKey, span.EndKey) >= 0 {
				return nil
			}
		}
	}
}
