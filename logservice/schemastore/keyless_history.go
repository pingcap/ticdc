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

package schemastore

import (
	"cmp"
	"encoding/json"
	"slices"

	"github.com/cockroachdb/pebble"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
)

const (
	maxKeylessHistoryJobs   = 16384
	maxKeylessHistoryBytes  = 16 << 20
	keylessHistoryBatchSize = 16
)

type keylessHistorySchema struct {
	job  *model.Job
	info *model.TableInfo
}

// TiDB also keeps completed jobs in metadata history. Read that retained source
// at a pre-event snapshot: a fresh capture has no local eligibility witness,
// even when the loss DDL has already passed the upstream MVCC GC boundary.
func (p *persistentStorage) recoverKeylessRepairBase(event *PersistedDDLEvent) error {
	reader := getSnapshotMeta(p.kvStorage, event.FinishedTs-1)
	iter, err := reader.GetLastHistoryDDLJobsIterator()
	if err != nil {
		return errors.WrapError(errors.ErrMetaOpFailed, err)
	}
	var history []keylessHistorySchema
	complete, origin, gap := false, false, false
	historyBytes := 0
	for scanned := 0; scanned < maxKeylessHistoryJobs && !complete; scanned += keylessHistoryBatchSize {
		if err := p.ctx.Err(); err != nil {
			return err
		}
		jobs, err := iter.GetLastJobs(keylessHistoryBatchSize, nil)
		if err != nil {
			return errors.WrapError(errors.ErrMetaOpFailed, err)
		}
		if len(jobs) == 0 {
			complete = true
			break
		}
		for _, job := range jobs {
			if !job.IsDone() && !job.IsSynced() {
				continue
			}
			if job.BinlogInfo == nil {
				if job.TableID == event.TableID && allDDLHandlers[job.Type] != nil {
					gap = true
				}
				continue
			}
			if job.BinlogInfo.FinishedTS >= event.FinishedTs {
				continue
			}
			info, err := keylessHistoryTableInfo(job, event.TableID)
			if err != nil {
				return err
			}
			if info == nil {
				if job.TableID == event.TableID && allDDLHandlers[job.Type] != nil {
					gap = true
				}
				continue
			}
			// Bound retained job data too, including SQL and recovery arguments.
			encoded, err := json.Marshal(job)
			if err != nil {
				return errors.WrapError(errors.ErrMarshalFailed, err)
			}
			historyBytes += len(encoded)
			if historyBytes > maxKeylessHistoryBytes {
				return errors.ErrChangefeedUnretryable.GenWithStack(
					"keyless repair history for table %d exceeds %d bytes", event.TableID, maxKeylessHistoryBytes)
			}
			history = append(history, keylessHistorySchema{job: job, info: info})
			switch job.Type {
			case model.ActionCreateTable, model.ActionCreateTables, model.ActionRecoverTable,
				model.ActionRecoverSchema, model.ActionTruncateTable:
				origin, complete = true, true
			}
			// An earlier eligible schema plus later keyless schemas is positive
			// evidence. Older jobs cannot change that most recent lifetime.
			if common.OriginalHasPKOrNotNullUK(info) {
				complete = true
			}
			if complete {
				break
			}
		}
	}
	slices.SortFunc(history, func(a, b keylessHistorySchema) int {
		return cmp.Or(cmp.Compare(a.job.BinlogInfo.FinishedTS, b.job.BinlogInfo.FinishedTS), cmp.Compare(a.job.ID, b.job.ID))
	})
	var previous *model.TableInfo
	var base *keylessRepairBase
	everEligible := false
	for _, entry := range history {
		if common.OriginalHasPKOrNotNullUK(entry.info) {
			everEligible, base = true, nil
		} else if previous != nil && common.OriginalHasPKOrNotNullUK(previous) {
			switch entry.job.Type {
			case model.ActionDropColumn, model.ActionDropIndex, model.ActionDropPrimaryKey,
				model.ActionModifyColumn, model.ActionMultiSchemaChange:
			default:
				return errors.ErrChangefeedUnretryable.GenWithStack(
					"cannot prove replication key loss for table %d from DDL type %s", event.TableID, entry.job.Type)
			}
			schema := entry.job.SchemaName
			if schema == "" {
				schema = event.SchemaName
			}
			base = &keylessRepairBase{
				Before: previous, After: entry.info, SchemaName: schema, TableName: entry.info.Name.O,
				Query: entry.job.Query, Type: byte(entry.job.Type), StartTs: entry.job.StartTS,
				FinishedTs: entry.job.BinlogInfo.FinishedTS,
			}
		}
		previous = entry.info
	}
	if gap || (base == nil && (!origin || everEligible)) {
		return errors.ErrChangefeedUnretryable.GenWithStack(
			"cannot prove keyless repair history for table %d before %d within %d retained DDL jobs",
			event.TableID, event.FinishedTs, maxKeylessHistoryJobs)
	}
	if base != nil {
		event.RepairBase = base
		event.ExtraTableInfo = common.WrapTableInfo(base.SchemaName, base.Before)
	}
	return p.persistRecoveredKeylessState(event.TableID, event.FinishedTs-1, base)
}

// This writes only independent proof, never a synthetic DDL or admission event.
func (p *persistentStorage) persistRecoveredKeylessState(tableID int64, snapshotTs uint64, base *keylessRepairBase) error {
	value := compactKeylessRetirement(snapshotTs)
	if base != nil {
		before := common.WrapTableInfo(base.SchemaName, base.Before)
		beforeValue, err := before.Marshal()
		if err != nil {
			return errors.WrapError(errors.ErrMarshalFailed, err)
		}
		afterValue, err := json.Marshal(base.After)
		if err != nil {
			return errors.WrapError(errors.ErrMarshalFailed, err)
		}
		state := PersistedDDLEvent{
			TableID: tableID, SchemaName: base.SchemaName, TableName: base.TableName, Query: base.Query,
			Type: base.Type, StartTs: base.StartTs, FinishedTs: base.FinishedTs,
			TableLostReplicationKey: true, TableInfoValue: afterValue, ExtraTableInfoValue: beforeValue,
		}
		value, err = state.MarshalMsg(nil)
		if err != nil {
			return errors.WrapError(errors.ErrMarshalFailed, err)
		}
		snapshotTs = base.FinishedTs
	}
	mask := uint64(0)
	if p.encryptionManager != nil {
		var err error
		value, err = p.encryptionManager.EncryptData(p.ctx, p.keyspaceID, value)
		if err != nil {
			return errors.WrapError(errors.ErrMarshalFailed, err)
		}
		mask = encryptionLayerKeyMask
	}
	if err := p.db.Set(keyWithMask(keylessRepairVersionKey(tableID, snapshotTs), mask), value, pebble.NoSync); err != nil {
		return errors.WrapError(errors.ErrMetaOpFailed, err)
	}
	return errors.WrapError(errors.ErrMetaOpFailed, p.db.Flush())
}

func keylessHistoryTableInfo(job *model.Job, tableID int64) (*model.TableInfo, error) {
	if info := job.BinlogInfo.TableInfo; info != nil && info.ID == tableID {
		return info, nil
	}
	for _, info := range job.BinlogInfo.MultipleTableInfos {
		if info != nil && info.ID == tableID {
			return info, nil
		}
	}
	// Recovery can reuse a logical ID. Its schema is in the job arguments,
	// and the recovered lifetime must not inherit proof from before the DROP.
	if job.Type == model.ActionRecoverSchema || job.Type == model.ActionRecoverTable {
		args, err := model.GetRecoverArgs(job)
		if err != nil {
			return nil, errors.WrapError(errors.ErrDDLEventError, err)
		}
		if args != nil && args.RecoverInfo != nil {
			for _, recovered := range args.RecoverInfo.RecoverTableInfos {
				if recovered != nil && recovered.TableInfo != nil && recovered.TableInfo.ID == tableID {
					return recovered.TableInfo, nil
				}
			}
		}
	}
	return nil, nil
}
