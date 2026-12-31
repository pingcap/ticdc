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
// See the License for the specific language governing permissions and
// limitations under the License.

package schemastore

import (
	"context"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	parser_model "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/stretchr/testify/require"
)

func TestPersistSchemaSnapshotReturnsWhenListDatabasesSnapshotLost(t *testing.T) {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	require.NoError(t, err)
	defer db.Close()

	snapshotLostErr := snapshotLostByGCError{}
	_, _, _, err = persistSchemaSnapshot(context.Background(), db, &snapshotLostStorage{err: snapshotLostErr}, 100, true)
	require.ErrorIs(t, err, snapshotLostErr)
}

func TestPersistSchemaSnapshotStopsRetryingWhenCanceled(t *testing.T) {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	attempted := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, _, _, err := persistSchemaSnapshot(ctx, db, &snapshotLostStorage{
			err:       errors.New("retryable snapshot error"),
			attempted: attempted,
		}, 100, true)
		done <- err
	}()

	select {
	case <-attempted:
	case <-time.After(time.Second):
		require.FailNow(t, "schema snapshot initialization did not start")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		require.FailNow(t, "schema snapshot initialization did not stop")
	}
}

func TestGetAllPhysicalTablesSkipsViews(t *testing.T) {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, db.Close())
	}()

	const snapshotTs = uint64(100)
	dbInfo := &model.DBInfo{ID: 100, Name: parser_model.NewCIStr("test")}
	tableInfo := newEligibleTableInfoForTest(200, "t1")
	viewInfo := &model.TableInfo{
		ID:   201,
		Name: parser_model.NewCIStr("v1"),
		View: &model.ViewInfo{},
	}
	mockWriteKVSnapOnDisk(db, snapshotTs, []mockDBInfo{
		{
			dbInfo: dbInfo,
			tables: []*model.TableInfo{tableInfo, viewInfo},
		},
	})

	snapshot := db.NewSnapshot()
	defer func() {
		require.NoError(t, snapshot.Close())
	}()

	tables, err := loadAllPhysicalTablesAtTs(snapshot, snapshotTs, snapshotTs, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []commonEvent.Table{
		{
			SchemaID:  100,
			TableID:   200,
			Splitable: true,
			SchemaTableName: &commonEvent.SchemaTableName{
				SchemaName: "test",
				TableName:  "t1",
			},
		},
	}, tables)
}

<<<<<<< HEAD
func TestPhysicalTableTraitsFromTiDBTableInfo(t *testing.T) {
	noKeyTable := &model.TableInfo{ID: 201, Name: parser_model.NewCIStr("t_no_key")}
	view := &model.TableInfo{ID: 202, Name: parser_model.NewCIStr("v1"), View: &model.ViewInfo{}}
	sequence := &model.TableInfo{ID: 203, Name: parser_model.NewCIStr("s1"), Sequence: &model.SequenceInfo{}}
=======
func TestBasicTableEligibility(t *testing.T) {
	noKeyTable := &model.TableInfo{
		ID:   201,
		Name: ast.NewCIStr("t_no_key"),
	}
	view := &model.TableInfo{
		ID:   202,
		Name: ast.NewCIStr("v1"),
		View: &model.ViewInfo{},
	}
	sequence := &model.TableInfo{
		ID:       203,
		Name:     ast.NewCIStr("s1"),
		Sequence: &model.SequenceInfo{},
	}

>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
	testCases := []struct {
		name           string
		tableInfo      *model.TableInfo
		forceReplicate bool
		eligible       bool
		splitable      bool
	}{
<<<<<<< HEAD
		{"table with primary key", newEligibleTableInfoForTest(200, "t1"), false, physicalTableTraits{eligible: true, splitable: true}},
		{"table without key", noKeyTable, false, physicalTableTraits{}},
		{"table without key with force replicate", noKeyTable, true, physicalTableTraits{eligible: true}},
		{"view", view, false, physicalTableTraits{isView: true, eligible: true}},
		{"sequence with force replicate", sequence, true, physicalTableTraits{}},
=======
		{"primary key", newEligibleTableInfoForTest(200, "t1"), false, true, true},
		{"no key", noKeyTable, false, false, false},
		{"forced", noKeyTable, true, true, false},
		{"view", view, false, false, false},
		{"sequence", sequence, true, false, false},
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			tableFilter, err := filter.NewFilter(config.NewDefaultFilterConfig(), "", false, testCase.forceReplicate)
			require.NoError(t, err)
<<<<<<< HEAD
			require.Equal(t, testCase.want, physicalTableTraitsFromTiDBTableInfo(testCase.tableInfo, tableFilter))
=======

			table := basicTableInfo(1, testCase.tableInfo)
			require.Equal(t, testCase.eligible, table.eligible(tableFilter))
			require.Equal(t, testCase.splitable, table.Splitable)
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
		})
	}
}

func TestAddTableInfoToBatchReusesMarshalBuffer(t *testing.T) {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	const snapshotTs = uint64(100)
	dbInfo := &model.DBInfo{ID: 100, Name: parser_model.NewCIStr("test")}
	tableInfo := newEligibleTableInfoForTest(200, "t1")
	batch := db.NewBatch()
	defer func() { require.NoError(t, batch.Close()) }()
	_, _, _, marshalBuf, err := addTableInfoToBatch(batch, snapshotTs, dbInfo, tableInfo, nil)
	require.NoError(t, err)
	require.NotEmpty(t, marshalBuf)
	firstByte := &marshalBuf[0]
	_, _, _, marshalBuf, err = addTableInfoToBatch(batch, snapshotTs, dbInfo, tableInfo, marshalBuf)
	require.NoError(t, err)
	require.NotEmpty(t, marshalBuf)
	require.Same(t, firstByte, &marshalBuf[0])
}

type snapshotLostByGCError struct{}

func (snapshotLostByGCError) Error() string {
	return "GC life time is shorter than transaction duration"
}

type snapshotLostStorage struct {
	kv.Storage
	err       error
	attempted chan struct{}
}

func (s *snapshotLostStorage) GetSnapshot(kv.Version) kv.Snapshot {
	return &snapshotLostSnapshot{err: s.err, attempted: s.attempted}
}

type snapshotLostSnapshot struct {
	err       error
	attempted chan struct{}
}

func (s *snapshotLostSnapshot) Get(context.Context, kv.Key, ...kv.GetOption) (kv.ValueEntry, error) {
	return kv.ValueEntry{}, s.err
}

func (s *snapshotLostSnapshot) Iter(kv.Key, kv.Key) (kv.Iterator, error) {
	if s.attempted != nil {
		select {
		case s.attempted <- struct{}{}:
		default:
		}
	}
	return nil, s.err
}

func (s *snapshotLostSnapshot) IterReverse(kv.Key, kv.Key) (kv.Iterator, error) {
	return nil, s.err
}

func (s *snapshotLostSnapshot) BatchGet(context.Context, []kv.Key, ...kv.BatchGetOption) (map[string]kv.ValueEntry, error) {
	return nil, s.err
}

func (s *snapshotLostSnapshot) SetOption(int, any) {}
