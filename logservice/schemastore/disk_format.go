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
	"io"
	"math"
	"strings"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/encryption"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/ordering"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/tinylib/msgp/msgp"
	"go.uber.org/zap"
)

// Data format:
//  1. snapshot data
//     {prefix11}{snapshot_ts}{table_id} -> table info and schema id
//     {prefix12}{snapshot_ts}{schema_id} -> database info
//  2. ddl jobs
//     {prefix21}{finished_ddl_ts} -> ddl job
//     NOTE: {finished_ddl_ts} must be unique
//  3. logical table keyless repair provenance
//     {kr_}{logical_table_id}{ddl_ts} -> keyless repair state, retained across schema GC
//  4. metadata
//     {key31} -> {snapshot_ts}
//     {key32} -> {max_finished_ddl_ts}{schema_version}{resolved_ts}
//     the valid data keys on disk includes snapshot data at `snapshot_ts`
//     and ddl jobs in the range (snapshot_ts, max_finished_ddl_ts]
//     and we will pull ddl job from `resolved_ts` at restart if the current gc ts is smaller than resolved_ts.
//
// Persisted schema and DDL keys append an 8-byte mask. Bit 0 marks that the
// value passed through the encryption layer; other bits are reserved. Readers
// also accept legacy keys without the mask.

const (
	snapshotSchemaKeyPrefix    = "ss_"
	snapshotTableKeyPrefix     = "st_"
	snapshotPartitionKeyPrefix = "sp_"
	ddlKeyPrefix               = "ds_"

	schemaStoreKeyMaskLen        = 8
	schemaSnapshotBatchFlushSize = 512 * 1024
)

const (
	// encryptionLayerKeyMask indicates that the value passed through the encryption layer.
	// Other mask bits are reserved.
	encryptionLayerKeyMask uint64 = 1 << iota
)

func keyWithMask(key []byte, mask uint64) []byte {
	result := make([]byte, len(key)+schemaStoreKeyMaskLen)
	copy(result, key)
	binary.BigEndian.PutUint64(result[len(key):], mask)
	return result
}

// keyWithEncryptionLayer marks that the value stored under key passed through
// the encryption layer. The marker is persisted in the key so readers do not
// infer the value format from whether an encryption manager is configured.
func keyWithEncryptionLayer(key []byte) []byte {
	return keyWithMask(key, encryptionLayerKeyMask)
}

func keyUsesEncryptionLayer(key []byte) bool {
	var plainKeyLen int
	switch {
	case bytes.HasPrefix(key, []byte(snapshotSchemaKeyPrefix)):
		plainKeyLen = len(snapshotSchemaKeyPrefix) + 8 + 8
	case bytes.HasPrefix(key, []byte(snapshotTableKeyPrefix)):
		plainKeyLen = len(snapshotTableKeyPrefix) + 8 + 8
	case bytes.HasPrefix(key, []byte(keylessRepairKeyPrefix)):
		plainKeyLen = len(keylessRepairKeyPrefix) + 8
		if len(key) == plainKeyLen+8+schemaStoreKeyMaskLen {
			plainKeyLen += 8
		}
	case bytes.HasPrefix(key, []byte(ddlKeyPrefix)):
		plainKeyLen = len(ddlKeyPrefix) + 8
	default:
		return false
	}
	return len(key) == plainKeyLen+schemaStoreKeyMaskLen &&
		binary.BigEndian.Uint64(key[plainKeyLen:])&encryptionLayerKeyMask != 0
}

func decryptValueIfNeeded(
	key []byte,
	value []byte,
	encMgr encryption.EncryptionManager,
	keyspaceID uint32,
) ([]byte, error) {
	if !keyUsesEncryptionLayer(key) {
		return value, nil
	}
	if encMgr == nil {
		log.Panic("encountered encryption-layer value but no encryption manager is configured",
			zap.Uint32("keyspaceID", keyspaceID),
			zap.Binary("key", append([]byte(nil), key...)))
	}
	return encMgr.DecryptData(context.Background(), keyspaceID, value)
}

func getValueWithMaskKey(
	snap *pebble.Snapshot,
	plainKey []byte,
) (value []byte, closer io.Closer, key []byte, err error) {
	encryptionLayerKey := keyWithEncryptionLayer(plainKey)
	value, closer, err = snap.Get(encryptionLayerKey)
	if !errors.Is(err, pebble.ErrNotFound) {
		return value, closer, encryptionLayerKey, err
	}

	unencryptedKey := keyWithMask(plainKey, 0)
	value, closer, err = snap.Get(unencryptedKey)
	if !errors.Is(err, pebble.ErrNotFound) {
		return value, closer, unencryptedKey, err
	}

	value, closer, err = snap.Get(plainKey)
	return value, closer, plainKey, err
}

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

// loadDatabasesInKVSnapWithEncryption decrypts and loads databases from snapshot if encryption is enabled
func loadDatabasesInKVSnapWithEncryption(snap *pebble.Snapshot, gcTs uint64, encMgr encryption.EncryptionManager, keyspaceID uint32) (map[int64]*BasicDatabaseInfo, error) {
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
		value := snapIter.Value()

		value, err = decryptValueIfNeeded(snapIter.Key(), value, encMgr, keyspaceID)
		if err != nil {
			log.Fatal("decrypt db info failed", zap.Error(err))
		}

		var dbInfo model.DBInfo
		if err := json.Unmarshal(value, &dbInfo); err != nil {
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

func loadTablesInKVSnapWithEncryption(
	snap *pebble.Snapshot,
	gcTs uint64,
	databaseMap map[int64]*BasicDatabaseInfo,
	encMgr encryption.EncryptionManager,
	keyspaceID uint32,
) (map[int64]*BasicTableInfo, map[int64]BasicPartitionInfo, error) {
	return loadTablesInKVSnapWithEncryptionAndCallback(
		snap, gcTs, databaseMap, encMgr, keyspaceID, nil)
}

func loadTablesInKVSnapWithEncryptionAndCallback(
	snap *pebble.Snapshot,
	gcTs uint64,
	databaseMap map[int64]*BasicDatabaseInfo,
	encMgr encryption.EncryptionManager,
	keyspaceID uint32,
	onTable func(schemaName string, tableInfo *model.TableInfo),
) (map[int64]*BasicTableInfo, map[int64]BasicPartitionInfo, error) {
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
		value := snapIter.Value()
		value, err = decryptValueIfNeeded(snapIter.Key(), value, encMgr, keyspaceID)
		if err != nil {
			log.Fatal("decrypt table info failed", zap.Error(err))
		}

		var table_info_entry PersistedTableInfoEntry
		if _, err := table_info_entry.UnmarshalMsg(value); err != nil {
			log.Fatal("unmarshal table info entry failed", zap.Error(err))
		}

		tableInfo := model.TableInfo{}
		if err := json.Unmarshal(table_info_entry.TableInfoValue, &tableInfo); err != nil {
			log.Fatal("unmarshal table info failed", zap.Error(err))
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
		tablesInKVSnap[tableInfo.ID] = &BasicTableInfo{
			SchemaID: table_info_entry.SchemaID,
			Name:     tableInfo.Name.O,
		}
		if onTable != nil {
			onTable(table_info_entry.SchemaName, &tableInfo)
		}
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

type physicalTableTraits struct {
	// isView indicates whether the table is a view without physical KV data.
	isView bool
	// eligible indicates whether the table can be replicated by the changefeed.
	eligible bool
	// splitable indicates whether the table can be split across dispatchers.
	splitable bool
}

func physicalTableTraitsFromTiDBTableInfo(
	tableInfo *model.TableInfo,
	tableFilter filter.Filter,
) physicalTableTraits {
	eligible := true
	if tableFilter != nil {
		// IsEligible only needs these structural fields. Avoid WrapTableInfo here,
		// which would build and retain a full column schema for every table.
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

func physicalTableTraitsFromCommonTableInfo(
	tableInfo *common.TableInfo,
	tableFilter filter.Filter,
) physicalTableTraits {
	eligible := true
	if tableFilter != nil {
		eligible = tableFilter.IsEligibleTable(tableInfo)
	}
	return physicalTableTraits{
		isView:    tableInfo.IsView(),
		eligible:  eligible,
		splitable: commonEvent.IsSplitable(tableInfo),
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
	encMgr encryption.EncryptionManager,
	keyspaceID uint32,
) (map[int64][]uint64, []uint64, error) {
	tablesDDLHistory := make(map[int64][]uint64)
	tableTriggerDDLHistory := make([]uint64, 0)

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
		ddlValue := snapIter.Value()
		ddlValue, err = decryptValueIfNeeded(snapIter.Key(), ddlValue, encMgr, keyspaceID)
		if err != nil {
			log.Fatal("decrypt ddl job failed when loading ddl history",
				zap.Uint32("keyspaceID", keyspaceID),
				zap.Binary("ddlKey", append([]byte(nil), snapIter.Key()...)),
				zap.Error(err))
		}
		ddlEvent := unmarshalPersistedDDLEvent(ddlValue)
		// Note: no need to skip ddl here
		// 1. for create table and create tables, we always store the ddl with smaller commit ts, so the ddl won't conflict with the tables in the gc snapshot.
		// 2. for other ddls to be ignored, they are already filtered before write to disk.
		handler, ok := allDDLHandlers[model.ActionType(ddlEvent.Type)]
		if !ok {
			log.Panic("unknown ddl type", zap.Any("ddlType", ddlEvent.Type), zap.String("query", ddlEvent.Query))
		}
		tableTriggerDDLHistory = handler.updateDDLHistoryFunc(updateDDLHistoryFuncArgs{
			ddlEvent:               &ddlEvent,
			databaseMap:            databaseMap,
			tableMap:               tableMap,
			partitionMap:           partitionMap,
			tablesDDLHistory:       tablesDDLHistory,
			tableTriggerDDLHistory: tableTriggerDDLHistory,
		})
		handler.updateSchemaMetadataFunc(updateSchemaMetadataFuncArgs{
			event:        &ddlEvent,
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

func readTableInfoInKVSnapWithEncryption(
	snap *pebble.Snapshot,
	tableID int64,
	version uint64,
	encMgr encryption.EncryptionManager,
	keyspaceID uint32,
) *common.TableInfo {
	readRawTableInfo := func(targetTableID int64) (string, *model.TableInfo) {
		plainKey, err := tableInfoKey(version, targetTableID)
		if err != nil {
			log.Fatal("generate table info failed", zap.Error(err))
		}
		value, closer, targetKey, err := getValueWithMaskKey(snap, plainKey)
		if err == pebble.ErrNotFound {
			return "", nil
		}
		if err != nil {
			log.Fatal("get table info failed", zap.Error(err))
		}
		defer closer.Close()
		value, err = decryptValueIfNeeded(targetKey, value, encMgr, keyspaceID)
		if err != nil {
			log.Fatal("decrypt table info failed", zap.Error(err))
		}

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
		// Table metadata is stored under the logical table ID. If the caller
		// gives a physical partition ID, use the partition mapping to find it.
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

	if len(ddlEvent.RepairBaseValue) > 0 {
		if err := json.Unmarshal(ddlEvent.RepairBaseValue, &ddlEvent.RepairBase); err != nil {
			log.Fatal("unmarshal keyless repair base failed", zap.Error(err))
		}
		ddlEvent.RepairBaseValue = nil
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
	for _, catalogs := range [][]SchemaCatalog{ddlEvent.Catalog, ddlEvent.CatalogBefore} {
		for i := range catalogs {
			catalog := &catalogs[i]
			for _, value := range catalog.TableValues {
				var info model.TableInfo
				if err := json.Unmarshal(value, &info); err != nil {
					log.Fatal("unmarshal catalog table info failed", zap.Error(err))
				}
				catalog.Tables = append(catalog.Tables, &info)
			}
			catalog.TableValues = nil
		}
	}
	return ddlEvent
}

func readPersistedDDLEvent(snap *pebble.Snapshot, version uint64) PersistedDDLEvent {
	return readPersistedDDLEventWithEncryption(snap, version, nil, 0)
}

// readPersistedDDLEventWithEncryption reads a DDL event and decrypts it when
// its persisted key says the value passed through the encryption layer.
func readPersistedDDLEventWithEncryption(snap *pebble.Snapshot, version uint64, encMgr encryption.EncryptionManager, keyspaceID uint32) PersistedDDLEvent {
	plainKey, err := ddlJobKey(version)
	if err != nil {
		log.Fatal("generate ddl job key failed", zap.Error(err))
	}
	ddlValue, closer, ddlKey, err := getValueWithMaskKey(snap, plainKey)
	if err != nil {
		log.Fatal("get ddl job failed",
			zap.Uint64("version", version),
			zap.Error(err))
	}
	defer closer.Close()

	ddlValue, err = decryptValueIfNeeded(ddlKey, ddlValue, encMgr, keyspaceID)
	if err != nil {
		log.Fatal("decrypt ddl event failed",
			zap.Uint64("version", version),
			zap.Uint32("keyspaceID", keyspaceID),
			zap.Error(err))
	}

	return unmarshalPersistedDDLEvent(ddlValue)
}

func writePersistedDDLEvent(db *pebble.DB, ddlEvent *PersistedDDLEvent) error {
	return writePersistedDDLEventWithEncryption(db, ddlEvent, nil, 0)
}

// writePersistedDDLEventWithEncryption encrypts and writes DDL event if encryption is enabled
func writePersistedDDLEventWithEncryption(
	db *pebble.DB, ddlEvent *PersistedDDLEvent, encMgr encryption.EncryptionManager, keyspaceID uint32, retiredTableIDs ...int64,
) error {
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
	for _, catalogs := range [][]SchemaCatalog{ddlEvent.Catalog, ddlEvent.CatalogBefore} {
		for i := range catalogs {
			catalog := &catalogs[i]
			catalog.TableValues = make([][]byte, len(catalog.Tables))
			for j, info := range catalog.Tables {
				catalog.TableValues[j], err = json.Marshal(info)
				if err != nil {
					return errors.WrapError(errors.ErrMarshalFailed, err)
				}
			}
		}
	}
	if ddlEvent.RepairBase != nil {
		ddlEvent.RepairBaseValue, err = marshalKeylessRepairBase(ddlEvent.RepairBase)
		if err != nil {
			return err
		}
	}
	ddlValue, err := ddlEvent.MarshalMsg(nil)
	if err != nil {
		return err
	}

	keyMask := uint64(0)
	// Encrypt if encryption is enabled
	if encMgr != nil {
		encryptedValue, err := encMgr.EncryptData(context.Background(), keyspaceID, ddlValue)
		if err != nil {
			return errors.Trace(err)
		}
		ddlValue = encryptedValue
		keyMask |= encryptionLayerKeyMask
	}

	ddlKey = keyWithMask(ddlKey, keyMask)
	batch.Set(ddlKey, ddlValue, pebble.NoSync)
	// Record loss and retirement transitions atomically with the DDL. Keep
	// history so initialization at an earlier snapshot sees the correct state.
	repairStateChanged := ddlEvent.TableLostReplicationKey
	if ddlEvent.TableLostReplicationKey {
		repairKey := keyWithMask(keylessRepairVersionKey(ddlEvent.TableID, ddlEvent.FinishedTs), keyMask)
		if err := batch.Set(repairKey, ddlValue, pebble.NoSync); err != nil {
			return errors.WrapError(errors.ErrMetaOpFailed, err)
		}
	} else if ddlEvent.TableAcquiredReplicationKey || model.ActionType(ddlEvent.Type) == model.ActionDropTable ||
		model.ActionType(ddlEvent.Type) == model.ActionTruncateTable {
		retiredTableIDs = append(retiredTableIDs, ddlEvent.TableID)
	}
	if model.ActionType(ddlEvent.Type) == model.ActionRefreshMeta {
		after := make(map[int64]bool)
		for _, db := range ddlEvent.Catalog {
			for _, info := range db.Tables {
				after[info.ID] = true
				if common.OriginalHasPKOrNotNullUK(info) {
					retiredTableIDs = append(retiredTableIDs, info.ID)
				}
			}
		}
		for _, db := range ddlEvent.CatalogBefore {
			for _, info := range db.Tables {
				if !after[info.ID] {
					retiredTableIDs = append(retiredTableIDs, info.ID)
				}
			}
		}
	}
	var retirementValue []byte
	for _, id := range retiredTableIDs {
		iter, err := db.NewIter(&pebble.IterOptions{LowerBound: keylessRepairKey(id), UpperBound: keylessRepairKey(id + 1)})
		if err != nil {
			return errors.WrapError(errors.ErrMetaOpFailed, err)
		}
		exists := iter.First()
		err = iter.Error()
		_ = iter.Close()
		if err != nil {
			return errors.WrapError(errors.ErrMetaOpFailed, err)
		}
		if !exists {
			continue // Ordinary table retirement needs no independent repair state.
		}
		repairStateChanged = true
		if retirementValue == nil {
			retirementValue = compactKeylessRetirement(ddlEvent.FinishedTs)
			if encMgr != nil {
				retirementValue, err = encMgr.EncryptData(context.Background(), keyspaceID, retirementValue)
				if err != nil {
					return errors.WrapError(errors.ErrMarshalFailed, err)
				}
			}
		}
		repairKey := keyWithMask(keylessRepairVersionKey(id, ddlEvent.FinishedTs), keyMask)
		if err := batch.Set(repairKey, retirementValue, pebble.NoSync); err != nil {
			return errors.WrapError(errors.ErrMetaOpFailed, err)
		}
	}
	if err := batch.Commit(pebble.NoSync); err != nil {
		return errors.WrapError(errors.ErrMetaOpFailed, err)
	}
	if repairStateChanged || model.ActionType(ddlEvent.Type) == model.ActionRefreshMeta {
		// Production disables WAL for the rebuildable catalog. Repair state and
		// restore boundaries must reach SSTs before acknowledging persistence.
		return errors.WrapError(errors.ErrMetaOpFailed, db.Flush())
	}
	return nil
}

const mTablePrefix = "Table"

// addSchemaInfoToBatchWithEncryption encrypts and adds schema info to batch if encryption is enabled
func addSchemaInfoToBatchWithEncryption(
	ctx context.Context,
	batch *pebble.Batch,
	ts uint64,
	info *model.DBInfo,
	encMgr encryption.EncryptionManager,
	keyspaceID uint32,
) error {
	schemaKey, err := schemaInfoKey(ts, info.ID)
	if err != nil {
		log.Fatal("generate schema key failed", zap.Error(err))
	}
	schemaValue, err := json.Marshal(info)
	if err != nil {
		log.Fatal("marshal schema info failed", zap.Error(err))
	}

	keyMask := uint64(0)
	// Encrypt if encryption is enabled
	if encMgr != nil {
		encryptedValue, err := encMgr.EncryptData(ctx, keyspaceID, schemaValue)
		if err != nil {
			return err
		}
		schemaValue = encryptedValue
		keyMask |= encryptionLayerKeyMask
	}

	schemaKey = keyWithMask(schemaKey, keyMask)
	batch.Set(schemaKey, schemaValue, pebble.NoSync)
	return nil
}

// addTableInfoToBatchWithEncryption encrypts and adds table info to batch if encryption is enabled
func addTableInfoToBatchWithEncryption(
	ctx context.Context,
	batch *pebble.Batch,
	ts uint64,
	dbInfo *model.DBInfo,
	tableInfo *model.TableInfo,
	encMgr encryption.EncryptionManager,
	keyspaceID uint32,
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

	keyMask := uint64(0)
	// Encrypt if encryption is enabled
	if encMgr != nil {
		encryptedValue, err := encMgr.EncryptData(ctx, keyspaceID, tableInfoEntryValue)
		if err != nil {
			return 0, "", nil, marshalBuf, err
		}
		tableInfoEntryValue = encryptedValue
		keyMask |= encryptionLayerKeyMask
	}

	tableKey = keyWithMask(tableKey, keyMask)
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
	return persistSchemaSnapshotWithEncryption(ctx, db, tiStore, snapTs, collectMetaInfo, nil, 0)
}

func persistSchemaSnapshotWithEncryption(
	ctx context.Context,
	db *pebble.DB,
	tiStore kv.Storage,
	snapTs uint64,
	collectMetaInfo bool,
	encMgr encryption.EncryptionManager,
	keyspaceID uint32,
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
				if err := addSchemaInfoToBatchWithEncryption(
					ctx, batch, snapTs, dbInfo, encMgr, keyspaceID,
				); err != nil {
					_ = batch.Close()
					return nil, nil, nil, err
				}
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
					tableID, tableName, partitionIDs, marshalBuf, err := addTableInfoToBatchWithEncryption(
						ctx, batch, snapTs, dbInfo, tableInfo, encMgr, keyspaceID,
						tableInfoEntryMarshalBuf)
					tableInfoEntryMarshalBuf = marshalBuf
					if err != nil {
						callbackErr = err
						return callbackErr
					}
					if collectMetaInfo {
						tableMap[tableID] = &BasicTableInfo{
							SchemaID: dbInfo.ID,
							Name:     tableName,
						}
						tablesInDB[tableID] = true
						if len(partitionIDs) > 0 {
							partitionMap[tableID] = make(BasicPartitionInfo)
							partitionMap[tableID].AddPartitionIDs(partitionIDs...)
						}
					}
					// Keep the batch below Pebble's 1 MiB retention limit so Reset
					// can reuse the backing buffer instead of allocating it again.
					if batch.Len() >= schemaSnapshotBatchFlushSize {
						if err := batch.Commit(pebble.NoSync); err != nil {
							callbackErr = errors.WrapError(
								errors.ErrUnexpected, err, "commit schema snapshot batch")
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
						return nil, nil, nil, errors.WrapError(
							errors.ErrUnexpected, err, "commit schema snapshot batch")
					}
					if err := batch.Close(); err != nil {
						return nil, nil, nil, errors.WrapError(
							errors.ErrUnexpected, err, "close schema snapshot batch")
					}
					if collectMetaInfo {
						databaseMap[dbInfo.ID] = &BasicDatabaseInfo{
							Name:   dbInfo.Name.O,
							Tables: tablesInDB,
						}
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

	if err := gcKeylessRepairHistory(db, batch, gcTs); err != nil {
		log.Fatal("clean obsolete data failed", zap.Error(err))
	}
	if err := batch.Commit(pebble.NoSync); err != nil {
		log.Fatal("clean obsolete data failed", zap.Error(err))
	}
}

// loadPhysicalTableTraitsAtTs rebuilds the traits of one table at snapVersion.
// physicalTableID can be a normal table ID or a physical partition ID. In the
// latter case, addTableInfoFromKVSnap resolves the partition ID to the logical
// table metadata, while the versioned store keeps the physical ID so that the
// DDL extractors can match the per-partition DDL history correctly.
func loadPhysicalTableTraitsAtTs(
	storageSnap *pebble.Snapshot,
	gcTs uint64,
	snapVersion uint64,
	physicalTableID int64,
	ddlHistory []uint64,
	catalogs map[uint64]*catalogIndex,
	tableFilter filter.Filter,
	encMgr encryption.EncryptionManager,
	keyspaceID uint32,
) (physicalTableTraits, error) {
	store := newEmptyVersionedTableInfoStore(physicalTableID)
	if err := addTableInfoFromKVSnap(store, gcTs, storageSnap, encMgr, keyspaceID); err != nil {
		return physicalTableTraits{}, err
	}
	for _, version := range ddlHistory {
		var ddlEvent PersistedDDLEvent
		if idx := catalogs[version]; idx != nil {
			// Trait reconstruction needs only this physical table, even for
			// moves and deletions. Scheduling barriers are built separately.
			if entry, ok := idx.after[physicalTableID]; ok {
				ddlEvent = idx.single(entry, false)
			} else if entry, ok := idx.before[physicalTableID]; ok {
				ddlEvent = idx.single(entry, true)
			} else {
				continue
			}
		} else {
			ddlEvent = readPersistedDDLEventWithEncryption(storageSnap, version, encMgr, keyspaceID)
		}
		store.applyDDLFromPersistStorage(&ddlEvent)
	}
	store.setTableInfoInitialized()
	tableInfo, err := store.getTableInfo(snapVersion)
	if err != nil {
		return physicalTableTraits{}, err
	}
	return physicalTableTraitsFromCommonTableInfo(tableInfo, tableFilter), nil
}

func loadAllPhysicalTablesAtTs(
	storageSnap *pebble.Snapshot,
	gcTs uint64,
	snapVersion uint64,
	tableFilter filter.Filter,
	txnOrderMatcher *ordering.TxnOrderMatcher,
	encMgr encryption.EncryptionManager,
	keyspaceID uint32,
) ([]commonEvent.Table, error) {
	// Replay all DDLs to reconstruct the table metadata before applying the
	// table filter to the final physical table list.
	databaseMap, err := loadDatabasesInKVSnapWithEncryption(storageSnap, gcTs, encMgr, keyspaceID)
	if err != nil {
		return nil, err
	}

	tableTraits := make(map[int64]physicalTableTraits)
	tableMap, partitionMap, err := loadTablesInKVSnapWithEncryptionAndCallback(
		storageSnap, gcTs, databaseMap, encMgr, keyspaceID,
		func(_ string, tableInfo *model.TableInfo) {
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
	catalogs := make(map[uint64]*catalogIndex)
	tablesDDLHistory := make(map[int64][]uint64)
	tableTriggerDDLHistory := make([]uint64, 0)
	for snapIter.First(); snapIter.Valid(); snapIter.Next() {
		ddlValue := snapIter.Value()
		ddlValue, err = decryptValueIfNeeded(snapIter.Key(), ddlValue, encMgr, keyspaceID)
		if err != nil {
			log.Fatal("decrypt ddl job failed when loading all physical tables",
				zap.Uint32("keyspaceID", keyspaceID),
				zap.Binary("ddlKey", append([]byte(nil), snapIter.Key()...)),
				zap.Error(err))
		}
		ddlEvent := unmarshalPersistedDDLEvent(ddlValue)
		// Reuse the catalog decoded by this snapshot's iterator, not a second
		// full decode per table or a cache from a different Pebble revision.
		if model.ActionType(ddlEvent.Type) == model.ActionRefreshMeta {
			catalogs[ddlEvent.FinishedTs] = newCatalogIndex(&ddlEvent)
		}
		handler, ok := allDDLHandlers[model.ActionType(ddlEvent.Type)]
		if !ok {
			log.Panic("unknown ddl type", zap.Any("ddlType", ddlEvent.Type), zap.String("query", ddlEvent.Query))
		}
		tableTriggerDDLHistory = handler.updateDDLHistoryFunc(updateDDLHistoryFuncArgs{
			ddlEvent:               &ddlEvent,
			databaseMap:            databaseMap,
			tableMap:               tableMap,
			partitionMap:           partitionMap,
			tablesDDLHistory:       tablesDDLHistory,
			tableTriggerDDLHistory: tableTriggerDDLHistory,
		})
		handler.updateSchemaMetadataFunc(updateSchemaMetadataFuncArgs{
			event:        &ddlEvent,
			databaseMap:  databaseMap,
			tableMap:     tableMap,
			partitionMap: partitionMap,
		})
	}
	log.Info("after load tables from ddl",
		zap.Int("tableTraitsLen", len(tableTraits)),
		zap.Int("tableMapLen", len(tableMap)),
		zap.Int("partitionMapLen", len(partitionMap)))
	tables := make([]commonEvent.Table, 0)
	for tableID, tableInfo := range tableMap {
		if _, ok := databaseMap[tableInfo.SchemaID]; !ok {
			log.Panic("database not found",
				zap.Int64("schemaID", tableInfo.SchemaID),
				zap.Int64("tableID", tableID),
				zap.String("tableName", tableInfo.Name),
				zap.Any("databaseMapLen", len(databaseMap)))
		}
		schemaName := databaseMap[tableInfo.SchemaID].Name
		physicalTableID := tableID
		if partitionInfo, ok := partitionMap[tableID]; ok {
			// tableMap is keyed by logical table ID, but DDL history for a
			// partition table is keyed by physical partition ID. All partitions
			// share the same table traits, so any current partition can be used
			// to select the history needed to rebuild those traits.
			for partitionID := range partitionInfo {
				physicalTableID = partitionID
				break
			}
		}
		traits, ok := tableTraits[tableID]
		ddlHistory := tablesDDLHistory[physicalTableID]
		if !ok || len(ddlHistory) > 0 {
			traits, err = loadPhysicalTableTraitsAtTs(
				storageSnap, gcTs, snapVersion, physicalTableID, ddlHistory, catalogs,
				tableFilter, encMgr, keyspaceID)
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
		if tableFilter != nil && tableFilter.ShouldIgnoreTable(schemaName, tableInfo.Name) {
			continue
		}
		if !traits.eligible {
			log.Info("table is not eligible, should ignore this table",
				zap.String("schema", schemaName), zap.String("table", tableInfo.Name))
			continue
		}

		splitable := traits.splitable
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

// Catalog snapshots and DDLs can be rebuilt from KV. Repair provenance cannot
// be inferred from a keyless snapshot, so retain its separate key range.
func resetSchemaCatalog(db *pebble.DB, storageID string) error {
	batch := db.NewBatch()
	defer func() { _ = batch.Close() }()
	const storageKey = "keyless_repair_storage"
	previous, closer, err := db.Get([]byte(storageKey))
	if err != nil && !errors.Is(err, pebble.ErrNotFound) {
		return errors.WrapError(errors.ErrMetaOpFailed, err)
	}
	keepProvenance := err == nil && string(previous) == storageID
	if closer != nil {
		_ = closer.Close()
	}
	if !keepProvenance {
		if err := batch.DeleteRange([]byte(keylessRepairKeyPrefix), []byte("ks"), pebble.NoSync); err != nil {
			return errors.WrapError(errors.ErrMetaOpFailed, err)
		}
	}
	if err := batch.Set([]byte(storageKey), []byte(storageID), pebble.NoSync); err != nil {
		return errors.WrapError(errors.ErrMetaOpFailed, err)
	}
	for _, prefix := range []string{snapshotSchemaKeyPrefix, snapshotTableKeyPrefix, snapshotPartitionKeyPrefix, ddlKeyPrefix} {
		end := []byte(prefix)
		end[len(end)-1]++
		if err := batch.DeleteRange([]byte(prefix), end, pebble.NoSync); err != nil {
			return errors.WrapError(errors.ErrMetaOpFailed, err)
		}
	}
	for _, key := range [][]byte{gcTsKey(), upperBoundKey()} {
		if err := batch.Delete(key, pebble.NoSync); err != nil {
			return errors.WrapError(errors.ErrMetaOpFailed, err)
		}
	}
	return errors.WrapError(errors.ErrMetaOpFailed, batch.Commit(pebble.NoSync))
}

// The ordinary event decoder accepts absent fields. Keep the mandatory null
// table payload while retirement itself needs only its timestamp and key.
func compactKeylessRetirement(ts uint64) []byte {
	value := msgp.AppendMapHeader(nil, 2)
	value = msgp.AppendString(value, "finished_ts")
	value = msgp.AppendUint64(value, ts)
	value = msgp.AppendString(value, "table_info_value")
	return msgp.AppendBytes(value, []byte("null"))
}
