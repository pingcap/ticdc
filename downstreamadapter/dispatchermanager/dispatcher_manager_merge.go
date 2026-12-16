// Copyright 2025 PingCAP, Inc.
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

package dispatchermanager

import (
	"github.com/gogo/protobuf/proto"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/dispatcher"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"go.uber.org/zap"
)

// mergeOperator is immutable. Binding a target or tracking another request
// replaces the entry, so cleanup can compare against the exact journal it read.
type mergeOperator struct {
	request *heartbeatpb.MergeDispatcherRequest
	target  dispatcher.Dispatcher
}

// trackMergeOperator records an in-flight merge request so bootstrap can restore it after maintainer failover.
func (e *DispatcherManager) trackMergeOperator(req *heartbeatpb.MergeDispatcherRequest) *mergeOperator {
	if req == nil || req.MergedDispatcherID == nil {
		return nil
	}
	mergedID := common.NewDispatcherIDFromPB(req.MergedDispatcherID)
	if mergedID.IsZero() {
		log.Warn("ignore merge operator with invalid merged dispatcher ID",
			zap.Stringer("changefeedID", e.changefeedID),
			zap.Int64("mode", req.Mode))
		return nil
	}
	operator := &mergeOperator{request: proto.Clone(req).(*heartbeatpb.MergeDispatcherRequest)}
	e.writePathMu.Lock()
	defer e.writePathMu.Unlock()
	operator.target = e.getMergedDispatcher(req)
	if target := operator.target; target != nil && isProvisionalState(target.GetComponentStatus()) &&
		(target.GetTryRemoving() || target.GetRemovingStatus()) {
		// An uncommitted target being removed cannot accept another merge intent.
		// Keep any existing evidence until its task completes rollback.
		return nil
	}
	e.mergeOperatorMap.Store(mergedID.String(), operator)
	return operator
}

// bindMergeOperator associates a journal with the target registered by this
// attempt. The caller holds writePathMu across registration and binding.
func (e *DispatcherManager) bindMergeOperator(target dispatcher.Dispatcher) {
	key := target.GetId().String()
	if value, ok := e.mergeOperatorMap.Load(key); ok {
		e.mergeOperatorMap.Store(key, &mergeOperator{
			request: value.(*mergeOperator).request,
			target:  target,
		})
	}
}

// maybeCleanupMergeOperator only removes the journal tracked by this request.
func (e *DispatcherManager) maybeCleanupMergeOperator(operator *mergeOperator) {
	if operator == nil {
		return
	}
	req := operator.request
	mergedID := common.NewDispatcherIDFromPB(req.MergedDispatcherID)
	e.writePathMu.Lock()
	defer e.writePathMu.Unlock()
	value, ok := e.mergeOperatorMap.Load(mergedID.String())
	if !ok || value != operator {
		return
	}
	if e.isMergeOperatorFinished(req) {
		e.mergeOperatorMap.CompareAndDelete(mergedID.String(), operator)
		return
	}
	if e.hasMergedDispatcher(req) {
		return
	}
	log.Info("cleanup merge operator because merged dispatcher not found",
		zap.Stringer("changefeedID", e.changefeedID),
		zap.String("dispatcherID", mergedID.String()),
		zap.Int64("mode", req.Mode))
	e.mergeOperatorMap.CompareAndDelete(mergedID.String(), operator)
}

func (e *DispatcherManager) cleanupFinishedMergeOperators() {
	e.mergeOperatorMap.Range(func(_, value any) bool {
		operator := value.(*mergeOperator)
		req := operator.request
		e.writePathMu.Lock()
		defer e.writePathMu.Unlock()
		if !e.isMergeOperatorFinished(req) {
			return true
		}
		mergedID := common.NewDispatcherIDFromPB(req.MergedDispatcherID)
		log.Info("cleanup finished merge operator",
			zap.Stringer("changefeedID", e.changefeedID),
			zap.String("dispatcherID", mergedID.String()),
			zap.Int64("mode", req.Mode))
		e.mergeOperatorMap.CompareAndDelete(mergedID.String(), operator)
		return true
	})
}

func (e *DispatcherManager) isMergeOperatorFinished(req *heartbeatpb.MergeDispatcherRequest) bool {
	if req == nil || req.MergedDispatcherID == nil || len(req.DispatcherIDs) < 2 {
		return true
	}
	if common.IsRedoMode(req.Mode) {
		if !e.IsRedoReady() {
			return false
		}
		return isMergeOperatorFinished(req, e.redoDispatcherMap)
	}
	return isMergeOperatorFinished(req, e.dispatcherMap)
}

func isMergeOperatorFinished[T dispatcher.Dispatcher](
	req *heartbeatpb.MergeDispatcherRequest,
	dispatcherMap *DispatcherMap[T],
) bool {
	for _, idPB := range req.DispatcherIDs {
		if idPB == nil {
			continue
		}
		dispatcherID := common.NewDispatcherIDFromPB(idPB)
		if _, ok := dispatcherMap.Get(dispatcherID); ok {
			// Keep the merge journal while any source dispatcher still exists. A maintainer failover
			// in this window must restore the merge intent so late source terminal statuses do not
			// recreate spans that are already covered by the merged dispatcher.
			return false
		}
	}

	mergedID := common.NewDispatcherIDFromPB(req.MergedDispatcherID)
	mergedDispatcher, ok := dispatcherMap.Get(mergedID)
	if !ok {
		return true
	}
	return mergedDispatcher.GetComponentStatus() == heartbeatpb.ComponentState_Working
}

func (e *DispatcherManager) hasMergedDispatcher(req *heartbeatpb.MergeDispatcherRequest) bool {
	return e.getMergedDispatcher(req) != nil
}

func (e *DispatcherManager) getMergedDispatcher(req *heartbeatpb.MergeDispatcherRequest) dispatcher.Dispatcher {
	if req == nil || req.MergedDispatcherID == nil {
		return nil
	}
	mergedID := common.NewDispatcherIDFromPB(req.MergedDispatcherID)
	if common.IsRedoMode(req.Mode) {
		if !e.IsRedoReady() {
			return nil
		}
		if target, ok := e.redoDispatcherMap.Get(mergedID); ok {
			return target
		}
		return nil
	}
	if target, ok := e.dispatcherMap.Get(mergedID); ok {
		return target
	}
	return nil
}

// GetMergeOperators returns cloned in-flight merge requests for maintainer bootstrap.
func (e *DispatcherManager) GetMergeOperators() []*heartbeatpb.MergeDispatcherRequest {
	operators := make([]*heartbeatpb.MergeDispatcherRequest, 0)
	e.mergeOperatorMap.Range(func(_, value any) bool {
		req := value.(*mergeOperator).request
		operators = append(operators, proto.Clone(req).(*heartbeatpb.MergeDispatcherRequest))
		return true
	})
	return operators
}
