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
	"maps"
	"strings"

	"github.com/pingcap/ticdc/cmd/consumer/source"
	"github.com/pingcap/ticdc/downstreamadapter/sink/eventrouter"
	"github.com/pingcap/ticdc/downstreamadapter/sink/eventrouter/partition"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
)

type cachedFastFlush struct {
	schema  string
	info    *common.TableInfo
	allowed bool
}

// FastFlushPolicy determines whether independent DDLs and per-(table, partition)
// DML streams may flush ahead of effectiveWatermark.
// All methods are single-goroutine owned by Conductor.
type FastFlushPolicy struct {
	allowDDL             bool
	partitionZero        bool
	outputRawChangeEvent bool
	router               *eventrouter.EventRouter
	tableMatcher         func(info *common.TableInfo, partition int32) bool
	lastInfo             *common.TableInfo
	lastAllowed          bool
	cache                map[int64]cachedFastFlush
}

// NewFastFlushPolicy constructs the runtime fast-flush policy from source topology
// and routing rules. A nil policy allows fast flush unconditionally unless a table
// is dynamically gated at runtime.
func NewFastFlushPolicy(
	sourceType source.Kind,
	partitions int32,
	protocol config.Protocol,
	replicaConfig *config.ReplicaConfig,
	router *eventrouter.EventRouter,
) *FastFlushPolicy {
	switch sourceType {
	case source.KindStorage:
		return nil
	case source.KindKafka:
		if partitions == 1 {
			return nil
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
			partitionZero: partitionZero,
		}
	}

	return &FastFlushPolicy{
		allowDDL:             true,
		partitionZero:        partitionZero,
		outputRawChangeEvent: replicaConfig.Sink.KafkaConfig.GetOutputRawChangeEvent(),
		router:               router,
		cache:                make(map[int64]cachedFastFlush),
	}
}

// NewStaticFastFlushPolicy builds a test or static policy with explicit DDL and
// per-table fast-flush decisions.
func NewStaticFastFlushPolicy(allowDDL bool, tableMatcher func(info *common.TableInfo, partition int32) bool) *FastFlushPolicy {
	return &FastFlushPolicy{
		allowDDL:     allowDDL,
		tableMatcher: tableMatcher,
	}
}

// AllowDDL reports whether independent DDLs may flush ahead of effectiveWatermark.
func (p *FastFlushPolicy) AllowDDL() bool {
	return p == nil || p.allowDDL
}

// PerTable reports whether per-table or per-partition fast-flush rules are active.
func (p *FastFlushPolicy) PerTable() bool {
	return p != nil && p.allowDDL
}

// AllowTable reports whether DML rows for info arriving from partition may flush
// ahead of effectiveWatermark.
func (p *FastFlushPolicy) AllowTable(info *common.TableInfo, partitionID int32) bool {
	if p == nil {
		return true
	}
	if p.tableMatcher != nil {
		return p.tableMatcher(info, partitionID)
	}
	if !p.allowDDL {
		return false
	}
	if p.partitionZero && partitionID != 0 {
		return false
	}
	if p.router == nil || info == nil {
		return p.router == nil
	}
	if info == p.lastInfo {
		return p.lastAllowed
	}

	tableID := info.TableName.TableID
	if tableID != 0 {
		if entry, ok := p.cache[tableID]; ok && entry.info == info {
			p.lastInfo, p.lastAllowed = info, entry.allowed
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
		if p.cache == nil {
			p.cache = make(map[int64]cachedFastFlush)
		}
		p.cache[tableID] = cachedFastFlush{
			schema:  info.GetSchemaName(),
			info:    info,
			allowed: allowed,
		}
	}
	p.lastInfo, p.lastAllowed = info, allowed
	return allowed
}

func (p *FastFlushPolicy) evictTable(tableID int64) {
	if p == nil || tableID == 0 {
		return
	}
	delete(p.cache, tableID)
	if p.lastInfo != nil && p.lastInfo.TableName.TableID == tableID {
		p.lastInfo = nil
	}
}

func (p *FastFlushPolicy) evictTables(barrier ddlBarrier) {
	if p == nil {
		return
	}
	maps.DeleteFunc(p.cache, func(tableID int64, entry cachedFastFlush) bool {
		return barrier.matchesTable(tableID, event.SchemaTableName{
			SchemaName: entry.schema,
			TableName:  entry.info.GetTableName(),
		})
	})
	if p.lastInfo != nil && barrier.matchesTable(p.lastInfo.TableName.TableID, event.SchemaTableName{
		SchemaName: p.lastInfo.GetSchemaName(),
		TableName:  p.lastInfo.GetTableName(),
	}) {
		p.lastInfo = nil
	}
}

func (p *FastFlushPolicy) evictSchema(schema string) {
	if p == nil {
		return
	}
	maps.DeleteFunc(p.cache, func(_ int64, entry cachedFastFlush) bool {
		return strings.EqualFold(entry.schema, schema)
	})
	if p.lastInfo != nil && strings.EqualFold(p.lastInfo.GetSchemaName(), schema) {
		p.lastInfo = nil
	}
}

func (p *FastFlushPolicy) evictAll() {
	if p == nil {
		return
	}
	clear(p.cache)
	p.lastInfo = nil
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
