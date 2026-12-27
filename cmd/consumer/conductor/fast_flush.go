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

package conductor

import (
	"strings"
	"weak"

	"github.com/pingcap/ticdc/cmd/consumer/source"
	"github.com/pingcap/ticdc/downstreamadapter/sink/eventrouter"
	"github.com/pingcap/ticdc/downstreamadapter/sink/eventrouter/partition"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
)

const maxFastFlushCacheEntries = 4096

type cachedFastFlush struct {
	info    weak.Pointer[common.TableInfo]
	allowed bool
}

// FastFlushPolicy determines whether independent DDLs and per-(table, partition)
// DML streams may flush ahead of effectiveWatermark.
// All methods are single-goroutine owned by Conductor.
type FastFlushPolicy struct {
	allowDDL             bool
	gateDML              bool
	partitionZero        bool
	outputRawChangeEvent bool
	router               *eventrouter.EventRouter
	cache                map[int64]cachedFastFlush
}

// NewFastFlushPolicy constructs the runtime fast-flush policy from source topology
// and routing rules. A nil policy allows fast flush unconditionally unless a table
// is dynamically gated at runtime. Independent CREATE DDLs can still flush
// ahead of the watermark when Kafka DMLs require cross-partition ordering.
func NewFastFlushPolicy(
	sourceType source.Kind,
	reader source.Reader,
	protocol config.Protocol,
	replicaConfig *config.ReplicaConfig,
) *FastFlushPolicy {
	switch sourceType {
	case source.KindStorage:
		return nil
	case source.KindKafka:
		if reader.Partitions() == 1 {
			return nil
		}
		if protocol == config.ProtocolSimple {
			// Even table routing hashes the original spelling. After a filtered
			// DDL, a write to T can arrive before an older write to t on another
			// partition. A bootstrap carries no ordering boundary between them.
			return &FastFlushPolicy{allowDDL: true, gateDML: true}
		}
	default:
		// Pulsar sends DDLs unkeyed round-robin to an arbitrary partition.
		return &FastFlushPolicy{allowDDL: false}
	}

	partitionZero := config.ResolveDDLDispatchRule(protocol, replicaConfig.Sink.DDLDispatchRule) == config.DDLDispatchRulePartitionZero
	hasSplit := hasSplittingKafkaDispatchRule(replicaConfig)
	if !partitionZero && !hasSplit {
		return nil
	}
	if !hasSplit {
		return &FastFlushPolicy{
			allowDDL:      true,
			partitionZero: true,
		}
	}

	router := reader.(interface {
		EventRouter() *eventrouter.EventRouter
	}).EventRouter()
	return &FastFlushPolicy{
		allowDDL:             true,
		partitionZero:        partitionZero,
		outputRawChangeEvent: replicaConfig.Sink.KafkaConfig.GetOutputRawChangeEvent(),
		router:               router,
		cache:                make(map[int64]cachedFastFlush),
	}
}

// AllowDDL reports whether independent DDLs may flush ahead of effectiveWatermark.
func (p *FastFlushPolicy) AllowDDL() bool {
	return p == nil || p.allowDDL
}

// AllowTable reports whether DML rows for info arriving on partitionID may flush
// ahead of effectiveWatermark.
func (p *FastFlushPolicy) AllowTable(info *common.TableInfo, partitionID int32) bool {
	if p == nil {
		return true
	}
	if !p.allowDDL || p.gateDML || (p.partitionZero && partitionID != 0) {
		return false
	}
	if p.router == nil {
		return true
	}

	tableID := info.TableName.TableID
	if tableID != 0 {
		if entry, ok := p.cache[tableID]; ok && entry.info.Value() == info {
			return entry.allowed
		}
	}

	var allowed bool
	switch g := p.router.GetPartitionGenerator(info.GetSchemaName(), info.GetTableName()).(type) {
	case *partition.TablePartitionGenerator:
		allowed = true
	case *partition.IndexValuePartitionGenerator:
		allowed = !p.partitionZero && !p.outputRawChangeEvent && g.IndexName == "" && !hasSecondaryUniqueKey(info)
	default:
		allowed = false
	}

	if tableID != 0 {
		if len(p.cache) >= maxFastFlushCacheEntries {
			clear(p.cache)
		}
		p.cache[tableID] = cachedFastFlush{
			info:    weak.Make(info),
			allowed: allowed,
		}
	}
	return allowed
}

func hasSplittingKafkaDispatchRule(replicaConfig *config.ReplicaConfig) bool {
	if replicaConfig == nil || replicaConfig.Sink == nil {
		return false
	}
	for _, rule := range replicaConfig.Sink.DispatchRules {
		if rule == nil {
			continue
		}
		if rule.IndexName != "" || len(rule.Columns) > 0 {
			return true
		}
		switch strings.ToLower(rule.PartitionRule) {
		case "", "default", "table":
		default:
			return true
		}
	}
	return false
}

func hasSecondaryUniqueKey(info *common.TableInfo) bool {
	hasPK := info.HasPrimaryKey()
	uniqueCount := 0
	for _, idx := range info.GetIndices() {
		if !idx.Unique {
			continue
		}
		if hasPK && !idx.Primary {
			return true
		}
		uniqueCount++
		if uniqueCount > 1 {
			return true
		}
	}
	return false
}
