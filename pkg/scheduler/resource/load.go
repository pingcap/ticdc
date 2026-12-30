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

// Package resource defines process-wide scheduling resource measurements.
package resource

import (
	"math"
	"slices"

	"github.com/pingcap/ticdc/heartbeatpb"
)

type Type = heartbeatpb.ResourceType

const (
	Sink            = heartbeatpb.ResourceType_RESOURCE_SINK
	EventStoreWrite = heartbeatpb.ResourceType_RESOURCE_EVENT_STORE_WRITE
	EventStoreRead  = heartbeatpb.ResourceType_RESOURCE_EVENT_STORE_READ
)

// Load keeps resource rates separate: byte counts from different stages are
// not interchangeable and must never be added into one raw traffic score.
type Load map[Type]float64

func Rates(resources []*heartbeatpb.ResourceUsage) (Load, bool) {
	rates := make(Load, len(resources))
	for _, usage := range resources {
		if usage == nil || usage.Resource <= heartbeatpb.ResourceType_RESOURCE_UNKNOWN || !validRate(usage.BytesPerSecond) {
			return nil, false
		}
		if _, exists := rates[usage.Resource]; exists {
			return nil, false
		}
		rates[usage.Resource] = usage.BytesPerSecond
	}
	_, hasSink := rates[Sink]
	return rates, hasSink
}

func (l Load) SameResources(other Load) bool {
	if len(l) != len(other) {
		return false
	}
	for kind := range l {
		if _, ok := other[kind]; !ok {
			return false
		}
	}
	return true
}

func validRate(rate float64) bool {
	return rate >= 0 && !math.IsNaN(rate) && !math.IsInf(rate, 0)
}

func (l Load) ToNodeLoad(id string, latest Load) *heartbeatpb.NodeLoad {
	return &heartbeatpb.NodeLoad{NodeId: id, Resources: l.toResources(), LatestResources: latest.toResources()}
}

func (l Load) toResources() []*heartbeatpb.ResourceUsage {
	kinds := make([]Type, 0, len(l))
	for kind := range l {
		kinds = append(kinds, kind)
	}
	slices.Sort(kinds)
	resources := make([]*heartbeatpb.ResourceUsage, 0, len(kinds))
	for _, kind := range kinds {
		resources = append(resources, &heartbeatpb.ResourceUsage{Resource: kind, BytesPerSecond: l[kind]})
	}
	return resources
}
