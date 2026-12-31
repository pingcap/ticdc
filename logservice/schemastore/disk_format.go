// Copyright 2024 PingCAP, Inc.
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

package schemastore

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
<<<<<<< HEAD
=======
	"io"
	"iter"
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
	"math"
	"strings"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/ordering"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"go.uber.org/zap"
)

// Data format:
//  1. snapshot data
//     {prefix11}{snapshot_ts}{table_id} -> table info and schema id
//     {prefix12}{snapshot_ts}{schema_id} -> database info
//  2. ddl jobs
//     {prefix21}{finished_ddl_ts} -> ddl job
//     NOTE: {finished_ddl_ts} must be unique
//  3. metadata
//     {key31} -> {snapshot_ts}
//     {key32} -> {max_finished_ddl_ts}{schema_version}{resolved_ts}
//     the valid data keys on disk includes snapshot data at `snapshot_ts`
//     and ddl jobs in the range (snapshot_ts, max_finished_ddl_ts]
//     and we will pull ddl job from `resolved_ts` at restart if the current gc ts is smaller than resolved_ts.

const (
	snapshotSchemaKeyPrefix      = "ss_"
	snapshotTableKeyPrefix       = "st_"
	snapshotPartitionKeyPrefix   = "sp_"
	ddlKeyPrefix                 = "ds_"
	schemaSnapshotBatchFlushSize = 512 * 1024
)

func gcTsKey() []byte {
	return []byte("gc")
}

func upperBoundKey() []byte {
	return []byte("up")
}

func schemaInfoKey(ts uint64, schemaID int64) ([]byte, error) {
	buf := new(bytes.Buffer)
	buf.WriteString(snapshotSchemaKeyPrefix)
	if err := binary.Write(buf, binary.BigEndian, ts); err != nil {
		return nil, err
	}
	if err := binary.Write(buf, binary.BigEndian, schemaID); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func tableInfoKey(ts uint64, tableID int64) ([]byte, error) {
	buf := new(bytes.Buffer)
	buf.WriteString(snapshotTableKeyPrefix)
	if err := binary.Write(buf, binary.BigEndian, ts); err != nil {
		return nil, err
	}
	if err := binary.Write(buf, binary.BigEndian, tableID); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func partitionInfoKey(ts uint64, partitionID int64) ([]byte, error) {
	buf := new(bytes.Buffer)
	buf.WriteString(snapshotPartitionKeyPrefix)
	if err := binary.Write(buf, binary.BigEndian, ts); err != nil {
		return nil, err
	}
	if err := binary.Write(buf, binary.BigEndian, partitionID); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func ddlJobKey(ts uint64) ([]byte, error) {
	buf := new(bytes.Buffer)
	buf.WriteString(ddlKeyPrefix)
	if err := binary.Write(buf, binary.BigEndian, ts); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func readGcTs(db *pebble.DB) (uint64, error) {
	snap := db.NewSnapshot()
	defer snap.Close()
	value, closer, err := snap.Get(gcTsKey())
	if err != nil {
		return 0, err
	}
	defer closer.Close()
	var gcTs uint64
	buf := bytes.NewBuffer(value)
	if err := binary.Read(buf, binary.BigEndian, &gcTs); err != nil {
		log.Fatal("read gc ts failed", zap.Error(err))
	}
	return gcTs, nil
}

func writeGcTs(db *pebble.DB, gcTs uint64) {
	batch := db.NewBatch()
	buf := new(bytes.Buffer)
	err := binary.Write(buf, binary.BigEndian, gcTs)
	if err != nil {
		log.Fatal("marshal gc ts failed")
	}
	batch.Set(gcTsKey(), buf.Bytes(), pebble.NoSync)
	if err := batch.Commit(pebble.NoSync); err != nil {
		log.Fatal("write gc ts failed")
	}
}

func readUpperBoundMeta(db *pebble.DB) (UpperBoundMeta, error) {
	snap := db.NewSnapshot()
	defer snap.Close()
	value, closer, err := snap.Get(upperBoundKey())
	if err != nil {
		return UpperBoundMeta{}, err
	}
	defer closer.Close()
	var meta UpperBoundMeta
	_, err = meta.UnmarshalMsg(value)
	if err != nil {
		log.Fatal("unmarshal upper bound meta failed", zap.Error(err))
	}
	return meta, nil
}

func writeUpperBoundMeta(db *pebble.DB, upperBound UpperBoundMeta) {
	batch := db.NewBatch()
	value, err := upperBound.MarshalMsg(nil)
	if err != nil {
		log.Fatal("marshal upper bound failed")
	}
	batch.Set(upperBoundKey(), value, pebble.NoSync)
	if err := batch.Commit(pebble.NoSync); err != nil {
		log.Fatal("write upper bound failed")
	}
}

func loadDatabasesInKVSnap(snap *pebble.Snapshot, gcTs uint64) (map[int64]*BasicDatabaseInfo, error) {
	databaseMap := make(map[int64]*BasicDatabaseInfo)

	startKey, err := schemaInfoKey(gcTs, 0)
	if err != nil {
		log.Fatal("generate lower bound failed", zap.Error(err))
	}
	endKey, err := schemaInfoKey(gcTs, math.MaxInt64)
	if err != nil {
		log.Fatal("generate upper bound failed", zap.Error(err))
	}
	snapIter, err := snap.NewIter(&pebble.IterOptions{
		LowerBound: startKey,
		UpperBound: endKey,
	})
	if err != nil {
		log.Fatal("new iterator failed", zap.Error(err))
	}
	defer snapIter.Close()
	for snapIter.First(); snapIter.Valid(); snapIter.Next() {
		var dbInfo model.DBInfo
		if err := json.Unmarshal(snapIter.Value(), &dbInfo); err != nil {
			log.Fatal("unmarshal db info failed", zap.Error(err))
		}

		databaseInfo := &BasicDatabaseInfo{
			Name:   dbInfo.Name.O,
			Tables: make(map[int64]bool),
		}
		databaseMap[dbInfo.ID] = databaseInfo
	}

	return databaseMap, nil
}

func loadTablesInKVSnap(
	snap *pebble.Snapshot,
	gcTs uint64,
	databaseMap map[int64]*BasicDatabaseInfo,
) (map[int64]*BasicTableInfo, map[int64]BasicPartitionInfo, error) {
<<<<<<< HEAD
	return loadTablesInKVSnapWithCallback(snap, gcTs, databaseMap, nil)
}

func loadTablesInKVSnapWithCallback(
	snap *pebble.Snapshot,
	gcTs uint64,
	databaseMap map[int64]*BasicDatabaseInfo,
	onTable func(*model.TableInfo),
) (map[int64]*BasicTableInfo, map[int64]BasicPartitionInfo, error) {
=======
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
	tablesInKVSnap := make(map[int64]*BasicTableInfo)
	partitionsInKVSnap := make(map[int64]BasicPartitionInfo)

	startKey, err := tableInfoKey(gcTs, 0)
	if err != nil {
		log.Fatal("generate lower bound failed", zap.Error(err))
	}
	endKey, err := tableInfoKey(gcTs, math.MaxInt64)
	if err != nil {
		log.Fatal("generate upper bound failed", zap.Error(err))
	}
	snapIter, err := snap.NewIter(&pebble.IterOptions{
		LowerBound: startKey,
		UpperBound: endKey,
	})
	if err != nil {
		log.Fatal("new iterator failed", zap.Error(err))
	}
	defer snapIter.Close()
	for snapIter.First(); snapIter.Valid(); snapIter.Next() {
		var table_info_entry PersistedTableInfoEntry
		if _, err := table_info_entry.UnmarshalMsg(snapIter.Value()); err != nil {
			log.Fatal("unmarshal table info entry failed", zap.Error(err))
		}

		tableInfo := model.TableInfo{}
		if err := json.Unmarshal(table_info_entry.TableInfoValue, &tableInfo); err != nil {
			log.Fatal("unmarshal table info failed", zap.Error(err))
		}
		if tableInfo.IsSequence() {
			continue
		}
		databaseInfo, ok := databaseMap[table_info_entry.SchemaID]
		if !ok {
			log.Panic("database not found",
				zap.Int64("schemaID", table_info_entry.SchemaID),
				zap.String("schemaName", table_info_entry.SchemaName),
				zap.String("tableName", tableInfo.Name.O))
		}
		// TODO: add a unit test for this case
		databaseInfo.Tables[tableInfo.ID] = true
<<<<<<< HEAD
		tablesInKVSnap[tableInfo.ID] = &BasicTableInfo{
			SchemaID: table_info_entry.SchemaID,
			Name:     tableInfo.Name.O,
		}
		if onTable != nil {
			onTable(&tableInfo)
		}
=======
		table := basicTableInfo(table_info_entry.SchemaID, &tableInfo)
		tablesInKVSnap[tableInfo.ID] = &table
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
		if tableInfo.Partition != nil {
			partitionInfo := make(BasicPartitionInfo)
			for _, partition := range tableInfo.Partition.Definitions {
				partitionInfo[partition.ID] = nil
			}
			partitionsInKVSnap[tableInfo.ID] = partitionInfo
		}
	}
	return tablesInKVSnap, partitionsInKVSnap, nil
}

<<<<<<< HEAD
type physicalTableTraits struct {
	isView    bool
	eligible  bool
	splitable bool
}

func physicalTableTraitsFromTiDBTableInfo(tableInfo *model.TableInfo, tableFilter filter.Filter) physicalTableTraits {
	eligible := true
	if tableFilter != nil {
		compactTableInfo := &common.TableInfo{
			HasPKOrNotNullUK: common.OriginalHasPKOrNotNullUK(tableInfo),
			View:             tableInfo.View,
			Sequence:         tableInfo.Sequence,
		}
		eligible = tableFilter.IsEligibleTable(compactTableInfo)
	}
	return physicalTableTraits{
		isView:    tableInfo.View != nil,
		eligible:  eligible,
		splitable: isSplitable(tableInfo),
	}
}

func physicalTableTraitsFromCommonTableInfo(tableInfo *common.TableInfo, tableFilter filter.Filter) physicalTableTraits {
	eligible := true
	if tableFilter != nil {
		eligible = tableFilter.IsEligibleTable(tableInfo)
	}
	return physicalTableTraits{
		isView:    tableInfo.IsView(),
		eligible:  eligible,
		splitable: commonEvent.IsSplitable(tableInfo),
=======
// Both recovery and changefeed bootstrap consume the same ordered DDL records
// in (gcTs, maxFinishedDDLTs]. Only recovery needs per-table history.
func readDDLHistory(
	snap *pebble.Snapshot, gcTs, maxFinishedDDLTs uint64,
	encMgr encryption.EncryptionManager, keyspaceID uint32,
) iter.Seq2[*PersistedDDLEvent, error] {
	return func(yield func(*PersistedDDLEvent, error) bool) {
		startKey, err := ddlJobKey(gcTs + 1)
		if err != nil {
			log.Fatal("generate lower bound failed", zap.Error(err))
		}
		// FinishedDDLTs is inclusive. Pebble's upper bound excludes the key
		// and every version with its encryption mask suffix.
		upper := maxFinishedDDLTs
		if upper < math.MaxUint64 {
			upper++
		}
		endKey, err := ddlJobKey(upper)
		if err != nil {
			log.Fatal("generate upper bound failed", zap.Error(err))
		}
		snapIter, err := snap.NewIter(&pebble.IterOptions{
			LowerBound: startKey,
			UpperBound: endKey,
		})
		if err != nil {
			log.Fatal("new iterator failed", zap.Error(err))
		}
		defer func() { _ = snapIter.Close() }()
		for snapIter.First(); snapIter.Valid(); snapIter.Next() {
			ddlValue := snapIter.Value()
			ddlValue, err = decryptValueIfNeeded(snapIter.Key(), ddlValue, encMgr, keyspaceID)
			if err != nil {
				yield(nil, errors.WrapError(errors.ErrDecryptionFailed, err, "DDL history"))
				return
			}
			ddlEvent := unmarshalPersistedDDLEvent(ddlValue)
			if !yield(&ddlEvent, nil) {
				return
			}
		}
		if err := snapIter.Error(); err != nil {
			yield(nil, errors.WrapError(errors.ErrUnexpected, err, "read DDL history"))
		}
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
	}
}

// load the ddl jobs in the range (gcTs, upperBound] and apply the ddl job to update database and table info
func loadAndApplyDDLHistory(
	snap *pebble.Snapshot,
	gcTs uint64,
	maxFinishedDDLTs uint64,
	databaseMap map[int64]*BasicDatabaseInfo,
	tableMap map[int64]*BasicTableInfo,
	partitionMap map[int64]BasicPartitionInfo,
) (map[int64][]uint64, []uint64, error) {
	tablesDDLHistory := make(map[int64][]uint64)
	tableTriggerDDLHistory := make([]uint64, 0)

<<<<<<< HEAD
	// apply ddl jobs
	startKey, err := ddlJobKey(gcTs + 1)
	if err != nil {
		log.Fatal("generate lower bound failed", zap.Error(err))
	}
	endKey, err := ddlJobKey(maxFinishedDDLTs)
	if err != nil {
		log.Fatal("generate upper bound failed", zap.Error(err))
	}
	snapIter, err := snap.NewIter(&pebble.IterOptions{
		LowerBound: startKey,
		UpperBound: endKey,
	})
	if err != nil {
		log.Fatal("new iterator failed", zap.Error(err))
	}
	defer snapIter.Close()
	for snapIter.First(); snapIter.Valid(); snapIter.Next() {
		ddlEvent := unmarshalPersistedDDLEvent(snapIter.Value())
		// Note: no need to skip ddl here
		// 1. for create table and create tables, we always store the ddl with smaller commit ts, so the ddl won't conflict with the tables in the gc snapshot.
		// 2. for other ddls to be ignored, they are already filtered before write to disk.
		handler, ok := allDDLHandlers[model.ActionType(ddlEvent.Type)]
		if !ok {
			log.Panic("unknown ddl type", zap.Any("ddlType", ddlEvent.Type), zap.String("query", ddlEvent.Query))
=======
	for ddlEvent, err := range readDDLHistory(snap, gcTs, maxFinishedDDLTs, encMgr, keyspaceID) {
		if err != nil {
			return nil, nil, err
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
		}
		handler := getDDLHandler(ddlEvent)
		tableTriggerDDLHistory = handler.updateDDLHistoryFunc(updateDDLHistoryFuncArgs{
			ddlEvent:               ddlEvent,
			databaseMap:            databaseMap,
			tableMap:               tableMap,
			partitionMap:           partitionMap,
			tablesDDLHistory:       tablesDDLHistory,
			tableTriggerDDLHistory: tableTriggerDDLHistory,
		})
		handler.updateSchemaMetadataFunc(updateSchemaMetadataFuncArgs{
			event:        ddlEvent,
			databaseMap:  databaseMap,
			tableMap:     tableMap,
			partitionMap: partitionMap,
		})
	}

	return tablesDDLHistory, tableTriggerDDLHistory, nil
}

// if tableID is a physical partition id, return the logic table id of it
func tryReadLogicalTableID(snap *pebble.Snapshot, tableID int64, version uint64) int64 {
	key, err := partitionInfoKey(version, tableID)
	if err != nil {
		return 0
	}
	val, closer, err := snap.Get(key)
	if err == pebble.ErrNotFound {
		return 0
	}
	if err != nil {
		log.Fatal("read partition meta failed", zap.Error(err))
		return 0
	}
	defer closer.Close()

	if len(val) != 8 {
		log.Fatal("invalid meta value length", zap.Int("len", len(val)))
		return 0
	}
	return int64(binary.BigEndian.Uint64(val))
}

func readTableInfoInKVSnap(snap *pebble.Snapshot, tableID int64, version uint64) *common.TableInfo {
	readRawTableInfo := func(targetTableID int64) (string, *model.TableInfo) {
		targetKey, err := tableInfoKey(version, targetTableID)
		if err != nil {
			log.Fatal("generate table info failed", zap.Error(err))
		}
		value, closer, err := snap.Get(targetKey)
		if err == pebble.ErrNotFound {
			return "", nil
		}
		if err != nil {
			log.Fatal("get table info failed", zap.Error(err))
		}
		defer closer.Close()

		var table_info_entry PersistedTableInfoEntry
		if _, err := table_info_entry.UnmarshalMsg(value); err != nil {
			log.Fatal("unmarshal table info entry failed", zap.Error(err))
		}

		tableInfo := &model.TableInfo{}
		err = json.Unmarshal(table_info_entry.TableInfoValue, tableInfo)
		if err != nil {
			log.Fatal("unmarshal table info failed", zap.Error(err))
		}
		return table_info_entry.SchemaName, tableInfo
	}
	schemaName, tableInfo := readRawTableInfo(tableID)
	if tableInfo == nil {
		// check whether it a physical partition id
		logicalTableID := tryReadLogicalTableID(snap, tableID, version)
		if logicalTableID != 0 {
			schemaName, tableInfo = readRawTableInfo(logicalTableID)
			if tableInfo == nil {
				return nil
			}
		} else {
			return nil
		}
	}
	return common.WrapTableInfo(schemaName, tableInfo)
}

func unmarshalPersistedDDLEvent(value []byte) PersistedDDLEvent {
	var ddlEvent PersistedDDLEvent
	if _, err := ddlEvent.UnmarshalMsg(value); err != nil {
		log.Fatal("unmarshal ddl job failed", zap.Error(err))
	}

	ddlEvent.TableInfo = &model.TableInfo{}
	if err := json.Unmarshal(ddlEvent.TableInfoValue, &ddlEvent.TableInfo); err != nil {
		log.Fatal("unmarshal table info failed", zap.Error(err))
	}
	ddlEvent.TableInfoValue = nil

	if ddlEvent.ExtraTableInfoValue != nil {
		var err error
		ddlEvent.ExtraTableInfo, err = common.UnmarshalJSONToTableInfo(ddlEvent.ExtraTableInfoValue)
		if err != nil {
			log.Fatal("unmarshal pre table info failed", zap.Error(err))
		}
		ddlEvent.ExtraTableInfoValue = nil
	}

	if len(ddlEvent.MultipleTableInfosValue) > 0 {
		ddlEvent.MultipleTableInfos = make([]*model.TableInfo, len(ddlEvent.MultipleTableInfosValue))
		for i := range ddlEvent.MultipleTableInfosValue {
			if err := json.Unmarshal(ddlEvent.MultipleTableInfosValue[i], &ddlEvent.MultipleTableInfos[i]); err != nil {
				log.Fatal("unmarshal multi table info failed", zap.Error(err))
			}
		}
	}
	ddlEvent.MultipleTableInfosValue = nil
	if len(ddlEvent.CatalogValue) > 0 {
		if err := json.Unmarshal(ddlEvent.CatalogValue, &ddlEvent.Catalog); err != nil {
			log.Fatal("unmarshal catalog failed", zap.Error(err))
		}
		ddlEvent.CatalogValue = nil
	}
	if len(ddlEvent.CatalogBeforeValue) > 0 {
		if err := json.Unmarshal(ddlEvent.CatalogBeforeValue, &ddlEvent.CatalogBefore); err != nil {
			log.Fatal("unmarshal previous table membership failed", zap.Error(err))
		}
		ddlEvent.CatalogBeforeValue = nil
	}
	return ddlEvent
}

func readPersistedDDLEvent(snap *pebble.Snapshot, version uint64) PersistedDDLEvent {
<<<<<<< HEAD
	ddlKey, err := ddlJobKey(version)
=======
	return readPersistedDDLEventWithEncryption(snap, version, nil, 0)
}

// readPersistedDDLEventWithEncryption reads a DDL event and decrypts it when
// its persisted key says the value passed through the encryption layer.
func readPersistedDDLEventWithEncryption(snap *pebble.Snapshot, version uint64, encMgr encryption.EncryptionManager, keyspaceID uint32) PersistedDDLEvent {
	raw, err := lookupPersistedDDLEvent(snap, version, encMgr, keyspaceID)
	if err != nil {
		log.Fatal("read persisted ddl event failed", zap.Uint64("version", version),
			zap.Uint32("keyspaceID", keyspaceID), zap.String("errorCode", string(errors.ErrorCode(err))))
	}
	if raw == nil {
		log.Fatal("missing persisted ddl event", zap.Uint64("version", version), zap.Uint32("keyspaceID", keyspaceID))
	}
	return *raw
}

// lookupPersistedDDLEvent returns nil when a refresh has not been recorded yet.
func lookupPersistedDDLEvent(
	snap *pebble.Snapshot, version uint64, encMgr encryption.EncryptionManager, keyspaceID uint32,
) (*PersistedDDLEvent, error) {
	plainKey, err := ddlJobKey(version)
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
	if err != nil {
		return nil, errors.WrapError(errors.ErrMarshalFailed, err)
	}
	value, closer, key, err := getValueWithMaskKey(snap, plainKey)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
<<<<<<< HEAD
	ddlValue, closer, err := snap.Get(ddlKey)
=======
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
	if err != nil {
		return nil, errors.WrapError(errors.ErrMetaOpFailed, err)
	}
	defer closer.Close()
<<<<<<< HEAD
	return unmarshalPersistedDDLEvent(ddlValue)
=======
	value, err = decryptValueIfNeeded(key, value, encMgr, keyspaceID)
	if err != nil {
		return nil, errors.WrapError(errors.ErrDecryptionFailed, err, "persisted DDL")
	}
	raw := unmarshalPersistedDDLEvent(value)
	return &raw, nil
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
}

func writePersistedDDLEvent(db *pebble.DB, ddlEvent *PersistedDDLEvent) error {
	batch := db.NewBatch()
	ddlKey, err := ddlJobKey(ddlEvent.FinishedTs)
	if err != nil {
		return err
	}
	ddlEvent.TableInfoValue, err = json.Marshal(ddlEvent.TableInfo)
	if err != nil {
		return err
	}
	if ddlEvent.ExtraTableInfo != nil {
		ddlEvent.ExtraTableInfoValue, err = ddlEvent.ExtraTableInfo.Marshal()
		if err != nil {
			return err
		}
	}
	if len(ddlEvent.MultipleTableInfos) > 0 {
		ddlEvent.MultipleTableInfosValue = make([][]byte, len(ddlEvent.MultipleTableInfos))
		for i := range ddlEvent.MultipleTableInfos {
			ddlEvent.MultipleTableInfosValue[i], err = json.Marshal(ddlEvent.MultipleTableInfos[i])
			if err != nil {
				return err
			}
		}
	}
	if len(ddlEvent.Catalog) > 0 {
		ddlEvent.CatalogValue, err = json.Marshal(ddlEvent.Catalog)
		if err != nil {
			return errors.WrapError(errors.ErrMarshalFailed, err)
		}
	}
	if len(ddlEvent.CatalogBefore) > 0 {
		ddlEvent.CatalogBeforeValue, err = json.Marshal(ddlEvent.CatalogBefore)
		if err != nil {
			return errors.WrapError(errors.ErrMarshalFailed, err)
		}
	}
	ddlValue, err := ddlEvent.MarshalMsg(nil)
	ddlEvent.CatalogValue, ddlEvent.CatalogBeforeValue = nil, nil
	if err != nil {
		return err
	}
	batch.Set(ddlKey, ddlValue, pebble.NoSync)
	if err := batch.Commit(pebble.NoSync); err != nil {
		return errors.WrapError(errors.ErrMetaOpFailed, err)
	}
	return nil
}

const mTablePrefix = "Table"

func isTableRawKey(key []byte) bool {
	return strings.HasPrefix(string(key), mTablePrefix)
}

func addSchemaInfoToBatch(batch *pebble.Batch, ts uint64, info *model.DBInfo) {
	schemaKey, err := schemaInfoKey(ts, info.ID)
	if err != nil {
		log.Fatal("generate schema key failed", zap.Error(err))
	}
	schemaValue, err := json.Marshal(info)
	if err != nil {
		log.Fatal("marshal schema info failed", zap.Error(err))
	}
	batch.Set(schemaKey, schemaValue, pebble.NoSync)
}

func addTableInfoToBatch(
	batch *pebble.Batch,
	ts uint64,
	dbInfo *model.DBInfo,
	tableInfo *model.TableInfo,
	marshalBuf []byte,
) (int64, string, []int64, []byte, error) {
	tableInfoValue, err := json.Marshal(tableInfo)
	if err != nil {
		return 0, "", nil, marshalBuf, errors.WrapError(errors.ErrMarshalFailed, err)
	}
	// write table info to batch
	tableKey, err := tableInfoKey(ts, tableInfo.ID)
	if err != nil {
		log.Fatal("generate table key failed", zap.Error(err))
	}
	tableInfoEntry := PersistedTableInfoEntry{
		SchemaID:       dbInfo.ID,
		SchemaName:     dbInfo.Name.O,
		TableInfoValue: tableInfoValue,
	}
	tableInfoEntryValue, err := tableInfoEntry.MarshalMsg(marshalBuf[:0])
	if err != nil {
		log.Fatal("marshal table info entry failed", zap.Error(err))
	}
	marshalBuf = tableInfoEntryValue
	batch.Set(tableKey, tableInfoEntryValue, pebble.NoSync)

	// write partition info to batch if the table is a partition table
	var partitionIDs []int64
	if tableInfo.Partition != nil {
		for _, partition := range tableInfo.Partition.Definitions {
			partitionKey, err := partitionInfoKey(ts, partition.ID)
			if err != nil {
				log.Fatal("generate partition key failed", zap.Error(err))
			}
			valueBuf := new(bytes.Buffer)
			if err := binary.Write(valueBuf, binary.BigEndian, tableInfo.ID); err != nil {
				log.Fatal("generate partition value failed", zap.Error(err))
			}
			batch.Set(partitionKey, valueBuf.Bytes(), pebble.NoSync)
			partitionIDs = append(partitionIDs, partition.ID)
		}
	}
	return tableInfo.ID, tableInfo.Name.O, partitionIDs, marshalBuf, nil
}

// persistSchemaSnapshot write database/table/partition info to disks.
// Notes: The GC may happens during the snapshotMeta is using, so the caller must be careful.
func persistSchemaSnapshot(
	ctx context.Context,
	db *pebble.DB,
	tiStore kv.Storage,
	snapTs uint64,
	collectMetaInfo bool,
) (map[int64]*BasicDatabaseInfo, map[int64]*BasicTableInfo, map[int64]BasicPartitionInfo, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, err
		}
		meta := getSnapshotMeta(tiStore, snapTs)
		start := time.Now()
		dbInfos, err := meta.ListDatabases()
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, nil, nil, ctxErr
			}
			// The snapshot is already GC'ed and retrying the same ts cannot recover.
			if isGCLifeTimeError(err) {
				return nil, nil, nil, err
			}
			if err := waitSchemaSnapshotRetry(ctx); err != nil {
				return nil, nil, nil, err
			}
			log.Warn("list databases failed, retrying", zap.Error(err))
			continue
		}

		var databaseMap map[int64]*BasicDatabaseInfo
		var tableMap map[int64]*BasicTableInfo
		var partitionMap map[int64]BasicPartitionInfo
		if collectMetaInfo {
			databaseMap = make(map[int64]*BasicDatabaseInfo)
			tableMap = make(map[int64]*BasicTableInfo)
			partitionMap = make(map[int64]BasicPartitionInfo)
		}
		var tableInfoEntryMarshalBuf []byte
		for _, dbInfo := range dbInfos {
			if err := ctx.Err(); err != nil {
				return nil, nil, nil, err
			}
			if filter.IsSysSchema(dbInfo.Name.O) {
				continue
			}
			for {
				batch := db.NewBatch()
				addSchemaInfoToBatch(batch, snapTs, dbInfo)
				var tablesInDB map[int64]bool
				if collectMetaInfo {
					tablesInDB = make(map[int64]bool)
				}
				var callbackErr error
				err := meta.IterTables(dbInfo.ID, func(tableInfo *model.TableInfo) error {
					if err := ctx.Err(); err != nil {
						callbackErr = err
						return err
					}
<<<<<<< HEAD
					tableID, tableName, partitionIDs, marshalBuf, err := addTableInfoToBatch(
						batch, snapTs, dbInfo, tableInfo, tableInfoEntryMarshalBuf)
=======
					// Sequence DDLs are ignored by the incremental schema history.
					if tableInfo.IsSequence() {
						return nil
					}
					tableID, _, partitionIDs, marshalBuf, err := addTableInfoToBatchWithEncryption(
						ctx, batch, snapTs, dbInfo, tableInfo, encMgr, keyspaceID,
						tableInfoEntryMarshalBuf)
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
					tableInfoEntryMarshalBuf = marshalBuf
					if err != nil {
						callbackErr = err
						return err
					}
					if collectMetaInfo {
<<<<<<< HEAD
						tableMap[tableID] = &BasicTableInfo{SchemaID: dbInfo.ID, Name: tableName}
=======
						table := basicTableInfo(dbInfo.ID, tableInfo)
						tableMap[tableID] = &table
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
						tablesInDB[tableID] = true
						if len(partitionIDs) > 0 {
							partitionMap[tableID] = make(BasicPartitionInfo)
							partitionMap[tableID].AddPartitionIDs(partitionIDs...)
						}
					}
					if batch.Len() >= schemaSnapshotBatchFlushSize {
						if err := batch.Commit(pebble.NoSync); err != nil {
							callbackErr = errors.WrapError(errors.ErrUnexpected, err, "commit schema snapshot batch")
							return callbackErr
						}
						batch.Reset()
					}
					return nil
				})
				if callbackErr != nil {
					_ = batch.Close()
					return nil, nil, nil, callbackErr
				}
				if ctxErr := ctx.Err(); ctxErr != nil {
					_ = batch.Close()
					return nil, nil, nil, ctxErr
				}
				if err == nil {
					if err := batch.Commit(pebble.NoSync); err != nil {
						_ = batch.Close()
						return nil, nil, nil, errors.WrapError(errors.ErrUnexpected, err, "commit schema snapshot batch")
					}
					if err := batch.Close(); err != nil {
						return nil, nil, nil, errors.WrapError(errors.ErrUnexpected, err, "close schema snapshot batch")
					}
					if collectMetaInfo {
						databaseMap[dbInfo.ID] = &BasicDatabaseInfo{Name: dbInfo.Name.O, Tables: tablesInDB}
					}
					break
				}
				_ = batch.Close()

				// If this error is caused by the GC life time is shorter than transaction duration,
				// it means the snapshot is lost forever, so we should return the error to the caller.
				if isGCLifeTimeError(err) {
					return nil, nil, nil, err
				}

				if err := waitSchemaSnapshotRetry(ctx); err != nil {
					return nil, nil, nil, err
				}
				log.Warn("get tables failed", zap.Error(err))
			}
		}

		if err := ctx.Err(); err != nil {
			return nil, nil, nil, err
		}
		writeGcTs(db, snapTs)

		log.Info("finish write schema snapshot",
			zap.Any("duration", time.Since(start).Seconds()))
		return databaseMap, tableMap, partitionMap, nil
	}
}

func waitSchemaSnapshotRetry(ctx context.Context) error {
	timer := time.NewTimer(100 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func isGCLifeTimeError(err error) bool {
	return strings.Contains(err.Error(), "GC life time is shorter than transaction duration")
}

func cleanObsoleteData(db *pebble.DB, oldGcTs uint64, gcTs uint64) {
	batch := db.NewBatch()
	defer batch.Close()

	// table info
	{
		startKey, err := tableInfoKey(oldGcTs, 0)
		if err != nil {
			log.Fatal("generate lower bound failed", zap.Error(err))
		}
		endKey, err := tableInfoKey(gcTs, 0)
		if err != nil {
			log.Fatal("generate upper bound failed", zap.Error(err))
		}
		batch.DeleteRange(startKey, endKey, pebble.NoSync)
	}
	// database info
	{
		startKey, err := schemaInfoKey(oldGcTs, 0)
		if err != nil {
			log.Fatal("generate lower bound failed", zap.Error(err))
		}
		endKey, err := schemaInfoKey(gcTs, 0)
		if err != nil {
			log.Fatal("generate upper bound failed", zap.Error(err))
		}
		batch.DeleteRange(startKey, endKey, pebble.NoSync)
	}
	// ddl job
	{
		startKey, err := ddlJobKey(oldGcTs)
		if err != nil {
			log.Fatal("generate lower bound failed", zap.Error(err))
		}
		endKey, err := ddlJobKey(gcTs)
		if err != nil {
			log.Fatal("generate upper bound failed", zap.Error(err))
		}
		batch.DeleteRange(startKey, endKey, pebble.NoSync)
	}

	if err := batch.Commit(pebble.NoSync); err != nil {
		log.Fatal("clean obsolete data failed", zap.Error(err))
	}
}

<<<<<<< HEAD
// loadPhysicalTableTraitsAtTs rebuilds one table's traits from its DDL history.
func loadPhysicalTableTraitsAtTs(
	storageSnap *pebble.Snapshot,
	gcTs uint64,
	snapVersion uint64,
	physicalTableID int64,
	ddlHistory []uint64,
	tableFilter filter.Filter,
) (physicalTableTraits, error) {
	store := newEmptyVersionedTableInfoStore(physicalTableID)
	if err := addTableInfoFromKVSnap(store, gcTs, storageSnap); err != nil {
		return physicalTableTraits{}, err
	}
	for _, version := range ddlHistory {
		ddlEvent := readPersistedDDLEvent(storageSnap, version)
		store.applyDDLFromPersistStorage(&ddlEvent)
	}
	store.setTableInfoInitialized()
	tableInfo, err := store.getTableInfo(snapVersion)
	if err != nil {
		return physicalTableTraits{}, err
	}
	return physicalTableTraitsFromCommonTableInfo(tableInfo, tableFilter), nil
}

=======
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
func loadAllPhysicalTablesAtTs(
	storageSnap *pebble.Snapshot,
	gcTs uint64,
	snapVersion uint64,
	tableFilter filter.Filter,
	txnOrderMatcher *ordering.TxnOrderMatcher,
) ([]commonEvent.Table, error) {
	// Replay DDLs before applying the filter to the final physical table list.
	databaseMap, err := loadDatabasesInKVSnap(storageSnap, gcTs)
	if err != nil {
		return nil, err
	}

<<<<<<< HEAD
	tableTraits := make(map[int64]physicalTableTraits)
	tableMap, partitionMap, err := loadTablesInKVSnapWithCallback(
		storageSnap, gcTs, databaseMap, func(tableInfo *model.TableInfo) {
			tableTraits[tableInfo.ID] = physicalTableTraitsFromTiDBTableInfo(tableInfo, tableFilter)
		})
	if err != nil {
		return nil, err
	}
	log.Info("after load tables in kv snap",
		zap.Int("tableTraitsLen", len(tableTraits)),
		zap.Int("tableMapLen", len(tableMap)),
		zap.Int("partitionMapLen", len(partitionMap)))

	// apply ddl jobs in range (gcTs, snapVersion]
	startKey, err := ddlJobKey(gcTs + 1)
	if err != nil {
		log.Fatal("generate lower bound failed", zap.Error(err))
	}
	endKey, err := ddlJobKey(snapVersion + 1)
	if err != nil {
		log.Fatal("generate upper bound failed", zap.Error(err))
	}
	snapIter, err := storageSnap.NewIter(&pebble.IterOptions{
		LowerBound: startKey,
		UpperBound: endKey,
	})
	if err != nil {
		log.Fatal("new iterator failed", zap.Error(err))
	}
	defer snapIter.Close()
	tablesDDLHistory := make(map[int64][]uint64)
	tableTriggerDDLHistory := make([]uint64, 0)
	for snapIter.First(); snapIter.Valid(); snapIter.Next() {
		ddlEvent := unmarshalPersistedDDLEvent(snapIter.Value())
		handler, ok := allDDLHandlers[model.ActionType(ddlEvent.Type)]
		if !ok {
			log.Panic("unknown ddl type", zap.Any("ddlType", ddlEvent.Type), zap.String("query", ddlEvent.Query))
=======
	tableMap, partitionMap, err := loadTablesInKVSnapWithEncryption(storageSnap, gcTs, databaseMap, encMgr, keyspaceID)
	if err != nil {
		return nil, err
	}
	// The ordinary DDL handlers keep the table traits current. No second
	// per-table replay is needed to decide eligibility or splitting.
	restoreTs := make(map[int64]uint64)
	for ddlEvent, err := range readDDLHistory(storageSnap, gcTs, snapVersion, encMgr, keyspaceID) {
		if err != nil {
			return nil, err
		}
		// Recover snapshot boundaries even when downstream DDL timestamps
		// are unavailable. Do not revalidate ordinary DDLs with today's filter.
		if ddlEvent.isRestoreDDL() {
			ddl, ok, err := buildDDLEvent(ddlEvent, tableFilter, nil, common.DDLSpanTableID)
			if err != nil {
				return nil, err
			}
			if ok {
				for _, table := range ddl.NeedAddedTables {
					restoreTs[table.TableID] = ddlEvent.FinishedTs
				}
			}
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
		}
		getDDLHandler(ddlEvent).updateSchemaMetadataFunc(updateSchemaMetadataFuncArgs{
			event:        ddlEvent,
			databaseMap:  databaseMap,
			tableMap:     tableMap,
			partitionMap: partitionMap,
		})
	}
	tables := make([]commonEvent.Table, 0)
	for tableID, tableInfo := range tableMap {
		if tableInfo.Restoring || tableInfo.NonPhysical {
			continue
		}
		if _, ok := databaseMap[tableInfo.SchemaID]; !ok {
			log.Panic("database not found",
				zap.Int64("schemaID", tableInfo.SchemaID),
				zap.Int64("tableID", tableID),
				zap.String("tableName", tableInfo.Name),
				zap.Any("databaseMapLen", len(databaseMap)))
		}
		schemaName := databaseMap[tableInfo.SchemaID].Name
<<<<<<< HEAD
		physicalTableID := tableID
		if partitionInfo, ok := partitionMap[tableID]; ok {
			for partitionID := range partitionInfo {
				physicalTableID = partitionID
				break
			}
		}
		traits, ok := tableTraits[tableID]
		ddlHistory := tablesDDLHistory[physicalTableID]
		if !ok || len(ddlHistory) > 0 {
			traits, err = loadPhysicalTableTraitsAtTs(
				storageSnap, gcTs, snapVersion, physicalTableID, ddlHistory, tableFilter)
			if err != nil {
				return nil, err
			}
		}
		// Views have no physical KV events. Their DDLs are replicated by the
		// table-trigger dispatcher, so creating a table dispatcher for a view can
		// only leave an orphan after the view is dropped.
		if traits.isView {
			continue
		}
=======
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
		if tableFilter != nil && tableFilter.ShouldIgnoreTable(schemaName, tableInfo.Name) {
			continue
		}
		if !tableInfo.eligible(tableFilter) {
			log.Info("table is not eligible, should ignore this table",
				zap.String("schema", schemaName), zap.String("table", tableInfo.Name))
			continue
		}

		splitable := tableInfo.Splitable
		if txnOrderMatcher.Match(schemaName, tableInfo.Name) {
			_, isPartition := partitionMap[tableID]
			if err := verifyTxnOrderTable(txnOrderMatcher, &common.TableInfo{TableName: common.TableName{
				Schema: schemaName, Table: tableInfo.Name, TableID: tableID, IsPartition: isPartition,
			}}); err != nil {
				return nil, err
			}
			splitable = false
		}
		if partitionInfo, ok := partitionMap[tableID]; ok {
			for partitionID := range partitionInfo {
				tables = append(tables, commonEvent.Table{
					SchemaID:  tableInfo.SchemaID,
					TableID:   partitionID,
					RestoreTs: restoreTs[partitionID],
					Splitable: splitable,
					SchemaTableName: &commonEvent.SchemaTableName{
						SchemaName: schemaName,
						TableName:  tableInfo.Name,
					},
				})
			}
		} else {
			tables = append(tables, commonEvent.Table{
				SchemaID:  tableInfo.SchemaID,
				TableID:   tableID,
				RestoreTs: restoreTs[tableID],
				Splitable: splitable,
				SchemaTableName: &commonEvent.SchemaTableName{
					SchemaName: schemaName,
					TableName:  tableInfo.Name,
				},
			})
		}
	}
	log.Info("loadAllPhysicalTablesAtTs",
		zap.Int("tableLen", len(tables)))
	return tables, nil
}
