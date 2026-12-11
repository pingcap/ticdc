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

package canal

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	commonType "github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/sink/kafka/claimcheck"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestIntegerContentCompatible(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	createTableSQL := `	create table tp_int
	(
		id          int auto_increment,
		c_tinyint   tinyint   null,
		c_smallint  smallint  null,
		c_mediumint mediumint null,
		c_int       int       null,
		c_bigint    bigint    null,
		constraint pk
	primary key (id)
	)`
	_ = helper.DDL2Event(createTableSQL)

	insertSQL := `insert into tp_int() values ()`
	insertDMLEvent := helper.DML2Event("test", "tp_int", insertSQL)

	insertRow, ok := insertDMLEvent.GetNextRow()
	require.True(t, ok)

	insertRowEvent := &commonEvent.RowEvent{
		TableInfo:      insertDMLEvent.TableInfo,
		CommitTs:       insertDMLEvent.GetCommitTs(),
		Event:          insertRow,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON)
	codecConfig.EnableTiDBExtension = true
	codecConfig.ContentCompatible = true
	codecConfig.OnlyOutputUpdatedColumns = true

	encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)

	err = encoder.AppendRowChangedEvent(ctx, "", insertRowEvent)
	require.NoError(t, err)

	messages := encoder.Build()
	require.Len(t, messages, 1)

	decoder, err := NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	decoder.AddKeyValue(messages[0].Key, messages[0].Value)
	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)

	decodedInsert := decoder.NextDMLEvent()
	require.NotNil(t, decodedInsert)
}

func TestIntegerTypes(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	createTableDDL := `create table test.t(
		id int primary key auto_increment,
 		a tinyint, b tinyint unsigned,
 		c smallint, d smallint unsigned,
 		e mediumint, f mediumint unsigned,
 		g int, h int unsigned,
 		i bigint, j bigint unsigned)`

	job := helper.DDL2Job(createTableDDL)
	tableInfo := helper.GetTableInfo(job)

	sql := `insert into test.t values(
		1,
		-128, 0,
		-32768, 0,
		-8388608, 0,
		-2147483648, 0,
		-9223372036854775808, 0)`
	minValues := helper.DML2Event("test", "t", sql)
	minRow, ok := minValues.GetNextRow()
	require.True(t, ok)

	columnSelector := columnselector.NewDefaultColumnSelector()

	minValueEvent := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       minValues.GetCommitTs(),
		Event:          minRow,
		ColumnSelector: columnSelector,
		Callback:       func() {},
	}

	sql = `insert into test.t values (
		2,
		127, 255,
		32767, 65535,
		8388607, 16777215,
		2147483647, 4294967295,
	9223372036854775807, 18446744073709551615)`
	maxValues := helper.DML2Event("test", "t", sql)
	maxRow, ok := maxValues.GetNextRow()

	maxValueEvent := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       maxValues.GetCommitTs(),
		Event:          maxRow,
		ColumnSelector: columnSelector,
		Callback:       func() {},
	}

	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON)
	codecConfig.ContentCompatible = true
	codecConfig.OnlyOutputUpdatedColumns = true
	for _, enableTiDBExtension := range []bool{true, false} {
		for _, event := range []*commonEvent.RowEvent{minValueEvent, maxValueEvent} {
			codecConfig.EnableTiDBExtension = enableTiDBExtension
			encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
			require.NoError(t, err)

			err = encoder.AppendRowChangedEvent(ctx, "", event)
			require.NoError(t, err)

			messages := encoder.Build()
			require.Len(t, messages, 1)

			decoder, err := NewDecoder(ctx, codecConfig, nil, nil)
			require.NoError(t, err)

			decoder.AddKeyValue(messages[0].Key, messages[0].Value)

			messageType, hasNext := decoder.HasNext()
			require.True(t, hasNext)
			require.Equal(t, common.MessageTypeRow, messageType)

			decoded := decoder.NextDMLEvent()
			if enableTiDBExtension {
				require.Equal(t, event.CommitTs, decoded.GetCommitTs())
			}

			require.NotZero(t, decoded.TableInfo.GetPreInsertSQL())
			require.NotZero(t, decoded.TableInfo.GetPreUpdateSQL())
			require.NotZero(t, decoded.TableInfo.GetPreReplaceSQL())

			change, ok := decoded.GetNextRow()
			require.True(t, ok)

			common.CompareRow(t, event.Event, event.TableInfo, change, decoded.TableInfo)
		}
	}
}

func TestFloatTypes(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	job := helper.DDL2Job(`create table test.t(
    	id int primary key auto_increment,
	    a float, b float(10, 3), c float(10),
	    d double, e double(20, 3))`)

	dmlEvent := helper.DML2Event("test", "t", `insert into test.t(a,b,c,d,e) values (1.23, 4.56, 7.89, 10.11, 12.13)`)
	require.NotNil(t, dmlEvent)
	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)

	tableInfo := helper.GetTableInfo(job)
	rowEvent := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON)

	encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)

	err = encoder.AppendRowChangedEvent(ctx, "", rowEvent)
	require.NoError(t, err)

	m := encoder.Build()[0]

	decoder, err := NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	decoder.AddKeyValue(m.Key, m.Value)

	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)

	event := decoder.NextDMLEvent()
	change, ok := event.GetNextRow()
	require.True(t, ok)

	common.CompareRow(t, rowEvent.Event, rowEvent.TableInfo, change, event.TableInfo)
}

func TestTimeTypes(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	job := helper.DDL2Job(`create table test.t(id int primary key auto_increment, a timestamp, b datetime, c date, d time)`)

	dmlEvent := helper.DML2Event("test", "t",
		`insert into test.t(a,b,c,d) values ("2020-01-01 12:00:00", "2020-01-01 12:00:00", "2020-01-01", "12:00:00")`)
	require.NotNil(t, dmlEvent)
	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)

	tableInfo := helper.GetTableInfo(job)
	rowEvent := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON)

	encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)

	err = encoder.AppendRowChangedEvent(ctx, "", rowEvent)
	require.NoError(t, err)

	m := encoder.Build()[0]

	decoder, err := NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	decoder.AddKeyValue(m.Key, m.Value)

	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)

	event := decoder.NextDMLEvent()
	change, ok := event.GetNextRow()
	require.True(t, ok)

	common.CompareRow(t, rowEvent.Event, rowEvent.TableInfo, change, event.TableInfo)
}

func TestStringTypes(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	job := helper.DDL2Job(`create table test.t(
    	id int primary key auto_increment, a char(10) , b varchar(10), c binary(10), d varbinary(10))`)

	// dmlEvent := helper.DML2Event("test", "t", `insert into test.t(a,b,c,d) values ("char","varchar","binary","varbinary")`)
	dmlEvent := helper.DML2Event("test", "t", `insert into test.t() values (1, "", "", "", "")`)
	require.NotNil(t, dmlEvent)
	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)

	tableInfo := helper.GetTableInfo(job)
	rowEvent := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       dmlEvent.GetCommitTs(),
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON)

	encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)

	err = encoder.AppendRowChangedEvent(ctx, "", rowEvent)
	require.NoError(t, err)

	m := encoder.Build()[0]

	decoder, err := NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	decoder.AddKeyValue(m.Key, m.Value)

	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)

	event := decoder.NextDMLEvent()
	change, ok := event.GetNextRow()
	require.True(t, ok)

	common.CompareRow(t, rowEvent.Event, rowEvent.TableInfo, change, event.TableInfo)
}

func TestBlobTypes(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	job := helper.DDL2Job(`create table test.t(
    	id int primary key auto_increment,
		a tinyblob, b blob, c mediumblob, d longblob)`)

	dmlEvent := helper.DML2Event("test", "t", `insert into test.t(a,b,c,d) values (0x010201,0x010202,0x010203,0x010204)`)
	require.NotNil(t, dmlEvent)
	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)

	tableInfo := helper.GetTableInfo(job)
	rowEvent := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON)

	encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)

	err = encoder.AppendRowChangedEvent(ctx, "", rowEvent)
	require.NoError(t, err)

	m := encoder.Build()[0]

	decoder, err := NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	decoder.AddKeyValue(m.Key, m.Value)

	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)

	event := decoder.NextDMLEvent()
	change, ok := event.GetNextRow()
	require.True(t, ok)

	common.CompareRow(t, rowEvent.Event, rowEvent.TableInfo, change, event.TableInfo)
}

func TestTextTypes(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	job := helper.DDL2Job(`create table test.t(
    	id int primary key auto_increment,
		a tinytext, b text, c mediumtext, d longtext)`)

	dmlEvent := helper.DML2Event("test", "t", `insert into test.t(a,b,c,d) values ("tinytext","text","mediumtext","longtext")`)
	require.NotNil(t, dmlEvent)
	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)

	tableInfo := helper.GetTableInfo(job)
	rowEvent := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON)

	encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)

	err = encoder.AppendRowChangedEvent(ctx, "", rowEvent)
	require.NoError(t, err)

	m := encoder.Build()[0]

	decoder, err := NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	decoder.AddKeyValue(m.Key, m.Value)

	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)

	event := decoder.NextDMLEvent()
	change, ok := event.GetNextRow()
	require.True(t, ok)

	common.CompareRow(t, rowEvent.Event, rowEvent.TableInfo, change, event.TableInfo)
}

func TestOtherTypes(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	job := helper.DDL2Job(`create table test.t(
    	id int primary key auto_increment,
    	a bool, b bool, c year,
		d bit(10), e json,
		f decimal(10,2),
		g enum('a','b','c'), h set('a','b','c'))`)
	tableInfo := helper.GetTableInfo(job)

	dmlEvent := helper.DML2Event("test", "t", `insert into test.t(a, b, c, d, e, f, g, h) values (
   		true, false, 2000,
	    0b0101010101, '{"key1": "value1"}',
	    153.123,
	    'a', 'a,b')`)

	require.NotNil(t, dmlEvent)
	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)

	rowEvent := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON)
	codecConfig.ContentCompatible = true

	encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)

	err = encoder.AppendRowChangedEvent(ctx, "", rowEvent)
	require.NoError(t, err)

	m := encoder.Build()[0]

	decoder, err := NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	decoder.AddKeyValue(m.Key, m.Value)

	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)

	event := decoder.NextDMLEvent()
	change, ok := event.GetNextRow()
	require.True(t, ok)

	common.CompareRow(t, rowEvent.Event, rowEvent.TableInfo, change, event.TableInfo)
}

func TestDMLEventWithColumnSelector(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	job := helper.DDL2Job(`create table test.t(a tinyint primary key, b tinyint)`)

	dmlEvent := helper.DML2Event("test", "t", `insert into test.t(a) values (1)`)
	require.NotNil(t, dmlEvent)
	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)
	tableInfo := helper.GetTableInfo(job)

	replicaConfig := config.GetDefaultReplicaConfig()
	replicaConfig.Sink.ColumnSelectors = []*config.ColumnSelector{
		{
			Matcher: []string{"test.*"},
			Columns: []string{"a"},
		},
	}
	selectors, err := columnselector.New(replicaConfig.Sink, false)
	require.NoError(t, err)

	rowEvent := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: selectors.Get("test", "t"),
		Callback:       func() {},
	}

	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON)

	encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)

	err = encoder.AppendRowChangedEvent(ctx, "", rowEvent)
	require.NoError(t, err)

	m := encoder.Build()[0]

	decoder, err := NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	decoder.AddKeyValue(m.Key, m.Value)

	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)

	event := decoder.NextDMLEvent()
	change, ok := event.GetNextRow()
	require.True(t, ok)

	require.Len(t, event.TableInfo.GetColumns(), 1)
	require.Equal(t, "a", event.TableInfo.GetColumns()[0].Name.O)

	origin := rowEvent.GetRows().GetDatumRow(rowEvent.TableInfo.GetFieldSlice())

	originColID := rowEvent.TableInfo.ForceGetColumnIDByName("a")
	originColOffset := rowEvent.TableInfo.MustGetColumnOffsetByID(originColID)
	expected := origin[originColOffset]

	obtained := change.Row.GetDatumRow(event.TableInfo.GetFieldSlice())
	require.Equal(t, expected, obtained[0])
}

func TestDMLMultiplePK(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	job := helper.DDL2Job(`create table test.t(a tinyint, c int, b tinyint, PRIMARY KEY (a, b))`)

	dmlEvent := helper.DML2Event("test", "t", `insert into test.t values (1,2,3)`)
	require.NotNil(t, dmlEvent)
	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)
	tableInfo := helper.GetTableInfo(job)

	rowEvent := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON)
	codecConfig.ContentCompatible = true

	encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)

	err = encoder.AppendRowChangedEvent(ctx, "", rowEvent)
	require.NoError(t, err)

	m := encoder.Build()[0]

	decoder, err := NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	decoder.AddKeyValue(m.Key, m.Value)

	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)

	event := decoder.NextDMLEvent()
	change, ok := event.GetNextRow()
	require.True(t, ok)

	common.CompareRow(t, rowEvent.Event, rowEvent.TableInfo, change, event.TableInfo)
}

func TestDMLMessageTooLarge(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	job := helper.DDL2Job(`create table test.t(
			a tinyint primary key, b tinyint,
			c bool, d bool,
			e smallint, f smallint,
			g int, h int,
			i float, j float,
			k double, l double,
			m timestamp, n timestamp,
			o bigint, p bigint,
			q mediumint, r mediumint,
			s date, t date,
			u time, v time,
			w datetime, x datetime,
			y year, z year,
			aa varchar(10), ab varchar(10),
			ac varbinary(10), ad varbinary(10),
			ae bit(10), af bit(10),
			ag json, ah json,
			ai decimal(10,2), aj decimal(10,2),
			ak enum('a','b','c'), al enum('a','b','c'),
			am set('a','b','c'), an set('a','b','c'),
			ao tinytext, ap tinytext,
			aq tinyblob, ar tinyblob,
			as1 mediumtext, at mediumtext,
			au mediumblob, av mediumblob,
			aw longtext, ax longtext,
			ay longblob, az longblob,
			ba text, bb text,
			bc blob, bd blob,
			be char(10), bf char(10),
			bg binary(10), bh binary(10))`)

	dmlEvent := helper.DML2Event("test", "t", `insert into test.t(
			a,c,e,g,i,k,m,o,q,s,u,w,y,aa,ac,ae,ag,ai,ak,am,ao,aq,as1,au,aw,ay,ba,bc,be,bg) values (
				1, true, -1, 123, 153.123,153.123,
				"1973-12-30 15:30:00",123,123,"2000-01-01","23:59:59",
				"2015-12-20 23:58:58",1970,"测试",0x0102030405060708090A,81,
				'{"key1": "value1"}', 129012.12, 'a', 'b', "5rWL6K+VdGV4dA==",
				0x89504E470D0A1A0A,"5rWL6K+VdGV4dA==",0x4944330300000000,
				"5rWL6K+VdGV4dA==",0x504B0304140000000800,"5rWL6K+VdGV4dA==",
				0x255044462D312E34,"Alice",0x0102030405060708090A)`)
	require.NotNil(t, dmlEvent)
	tableInfo := helper.GetTableInfo(job)

	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)
	rowEvent := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	codecConfig := common.NewConfig(config.ProtocolCanalJSON)
	codecConfig = codecConfig.WithMaxMessageBytes(300)
	codecConfig.EnableTiDBExtension = true
	encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)
	err = encoder.AppendRowChangedEvent(context.Background(), "", rowEvent)
	require.ErrorIs(t, err, errors.ErrMessageTooLarge)
}

func TestLargeMessageClaimCheck(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	_ = helper.DDL2Event(`create table t (
		id          int primary key auto_increment,

		c_tinyint   tinyint   null,
		c_smallint  smallint  null,
		c_mediumint mediumint null,
		c_int       int       null,
		c_bigint    bigint    null,

		c_unsigned_tinyint   tinyint   unsigned null,
		c_unsigned_smallint  smallint  unsigned null,
		c_unsigned_mediumint mediumint unsigned null,
		c_unsigned_int       int       unsigned null,
		c_unsigned_bigint    bigint    unsigned null,

		c_float   float   null,
		c_double  double  null,
		c_decimal decimal null,
		c_decimal_2 decimal(10, 4) null,

		c_unsigned_float     float unsigned   null,
		c_unsigned_double    double unsigned  null,
		c_unsigned_decimal   decimal unsigned null,
		c_unsigned_decimal_2 decimal(10, 4) unsigned null,

		c_date      date      null,
		c_datetime  datetime  null,
		c_timestamp timestamp null,
		c_time      time      null,
		c_year      year      null,

		c_tinytext   tinytext      null,
		c_text       text          null,
		c_mediumtext mediumtext    null,
		c_longtext   longtext      null,

		c_tinyblob   tinyblob      null,
		c_blob       blob          null,
		c_mediumblob mediumblob    null,
		c_longblob   longblob      null,

		c_char       char(16)      null,
		c_varchar    varchar(16)   null,
		c_binary     binary(16)    null,
		c_varbinary  varbinary(16) null,

		c_enum enum ('a','b','c') null,
		c_set  set ('a','b','c')  null,
		c_bit  bit(64)            null,
		c_json json               null
	);`)

	dmlEvent := helper.DML2Event("test", "t", `insert into t values (
		1,
		1, 2, 3, 4, 5,
		1, 2, 3, 4, 5,
		2020.0202, 2020.0303, 2020.0404, 2021.1208,
		3.1415, 2.7182, 8000, 179394.233,
		'2020-02-20', '2020-02-20 02:20:20', '2020-02-20 02:20:20', '02:20:20', '2020',
		'89504E470D0A1A0A', '89504E470D0A1A0A', '89504E470D0A1A0A', '89504E470D0A1A0A',
		x'89504E470D0A1A0A', x'89504E470D0A1A0A', x'89504E470D0A1A0A', x'89504E470D0A1A0A',
		'89504E470D0A1A0A', '89504E470D0A1A0A', x'89504E470D0A1A0A', x'89504E470D0A1A0A',
		'b', 'b,c', b'1000001', '{
			"key1": "value1",
			"key2": "value2",
			"key3": "123"
		}'
	);`)

	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)
	insertEvent := &commonEvent.RowEvent{
		TableInfo:      dmlEvent.TableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON).WithMaxMessageBytes(1000)
	codecConfig.EnableTiDBExtension = true
	codecConfig.LargeMessageHandle.LargeMessageHandleOption = config.LargeMessageHandleOptionClaimCheck
	codecConfig.LargeMessageHandle.LargeMessageHandleCompression = "snappy"
	codecConfig.LargeMessageHandle.ClaimCheckStorageURI = "file:///tmp/canal-json-claim-check"

	claimCheck, err := claimcheck.New(ctx, codecConfig.LargeMessageHandle, codecConfig.ChangefeedID)
	require.NoError(t, err)
	t.Cleanup(claimCheck.Close)
	encoder, err := NewJSONRowEventEncoder(codecConfig, claimCheck)
	require.NoError(t, err)

	err = encoder.AppendRowChangedEvent(ctx, "", insertEvent)
	require.NoError(t, err)

	m := encoder.Build()[0]
	require.NotNil(t, m.Callback)

	dec, err := NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	dec.AddKeyValue(m.Key, m.Value)

	messageType, hasNext := dec.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)

	decodedInsert := dec.NextDMLEvent()
	require.NotNil(t, decodedInsert)

	change, ok := decodedInsert.GetNextRow()

	require.True(t, ok)
	common.CompareRow(t, insertEvent.Event, insertEvent.TableInfo, change, decodedInsert.TableInfo)
}

func TestMessageLargeHandleKeyOnly(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	job := helper.DDL2Job(`create table test.t(
			a tinyint primary key, b tinyint,
			c bool, d bool,
			e smallint, f smallint,
			g int, h int,
			i float, j float,
			k double, l double,
			m timestamp, n timestamp,
			o bigint, p bigint,
			q mediumint, r mediumint,
			s date, t date,
			u time, v time,
			w datetime, x datetime,
			y year, z year,
			aa varchar(10), ab varchar(10),
			ac varbinary(10), ad varbinary(10),
			ae bit(10), af bit(10),
			ag json, ah json,
			ai decimal(10,2), aj decimal(10,2),
			ak enum('a','b','c'), al enum('a','b','c'),
			am set('a','b','c'), an set('a','b','c'),
			ao tinytext, ap tinytext,
			aq tinyblob, ar tinyblob,
			as1 mediumtext, at mediumtext,
			au mediumblob, av mediumblob,
			aw longtext, ax longtext,
			ay longblob, az longblob,
			ba text, bb text,
			bc blob, bd blob,
			be char(10), bf char(10),
			bg binary(10), bh binary(10))`)

	dmlEvent := helper.DML2Event("test", "t", `insert into test.t(
			a,c,e,g,i,k,m,o,q,s,u,w,y,aa,ac,ae,ag,ai,ak,am,ao,aq,as1,au,aw,ay,ba,bc,be,bg) values (
				1, true, -1, 123, 153.123,153.123,
				"1973-12-30 15:30:00",123,123,"2000-01-01","23:59:59",
				"2015-12-20 23:58:58",1970,"测试",0x0102030405060708090A,81,
				'{"key1": "value1"}', 129012.12, 'a', 'b', "5rWL6K+VdGV4dA==",
				0x89504E470D0A1A0A,"5rWL6K+VdGV4dA==",0x4944330300000000,
				"5rWL6K+VdGV4dA==",0x504B0304140000000800,"5rWL6K+VdGV4dA==",
				0x255044462D312E34,"Alice",0x0102030405060708090A)`)
	require.NotNil(t, dmlEvent)
	tableInfo := helper.GetTableInfo(job)

	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)
	rowEvent := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON).WithMaxMessageBytes(300)
	codecConfig.LargeMessageHandle.LargeMessageHandleOption = config.LargeMessageHandleOptionHandleKeyOnly
	codecConfig.EnableTiDBExtension = true

	encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)

	err = encoder.AppendRowChangedEvent(ctx, "", rowEvent)
	require.NoError(t, err)

	m := encoder.Build()[0]
	require.NotNil(t, m.Callback)

	decoder, err := NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	decoder.AddKeyValue(m.Key, m.Value)

	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)

	event := decoder.NextDMLEvent()
	change, ok := event.GetNextRow()
	require.True(t, ok)

	require.Len(t, event.TableInfo.GetColumns(), 1)
	require.Equal(t, "a", event.TableInfo.GetColumns()[0].Name.O)

	origin := rowEvent.GetRows().GetDatumRow(rowEvent.TableInfo.GetFieldSlice())

	originColID := rowEvent.TableInfo.ForceGetColumnIDByName("a")
	originColOffset := rowEvent.TableInfo.MustGetColumnOffsetByID(originColID)
	expected := origin[originColOffset]

	obtained := change.Row.GetDatumRow(event.TableInfo.GetFieldSlice())
	require.Equal(t, expected, obtained[0])
}

func TestDMLTypeEvent(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	job := helper.DDL2Job(`create table test.t(a tinyint primary key, b tinyint)`)
	tableInfo := helper.GetTableInfo(job)

	insert := helper.DML2Event("test", "t", `insert into test.t(a,b) values (1,3)`)
	require.NotNil(t, insert)
	insertRow, ok := insert.GetNextRow()
	require.True(t, ok)

	columnSelector := columnselector.NewDefaultColumnSelector()
	insertEvent := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       insert.GetCommitTs(),
		Event:          insertRow,
		ColumnSelector: columnSelector,
		Callback:       func() {},
	}

	update := helper.DML2Event("test", "t", `update test.t set b = 2 where a = 1`)
	require.NotNil(t, update)
	updateRow, ok := update.GetNextRow()
	require.True(t, ok)
	updateRow.PreRow = insertRow.Row

	updateEvent := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       update.GetCommitTs(),
		Event:          updateRow,
		ColumnSelector: columnSelector,
		Callback:       func() {},
	}

	// delete
	deleteRow := updateRow
	deleteRow.PreRow = updateRow.Row
	deleteRow.Row = chunk.Row{}

	deleteEvent := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       update.GetCommitTs(),
		Event:          deleteRow,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON)
	encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)

	decoder, err := NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	for _, event := range []*commonEvent.RowEvent{
		insertEvent,
		deleteEvent,
		updateEvent,
	} {

		err = encoder.AppendRowChangedEvent(ctx, "", event)
		require.NoError(t, err)

		message := encoder.Build()[0]

		decoder.AddKeyValue(message.Key, message.Value)

		messageType, hasNext := decoder.HasNext()
		require.True(t, hasNext)
		require.Equal(t, common.MessageTypeRow, messageType)

		decoded := decoder.NextDMLEvent()
		change, ok := decoded.GetNextRow()
		require.True(t, ok)

		common.CompareRow(t, event.Event, event.TableInfo, change, decoded.TableInfo)
	}

	// update with only updated columns
	codecConfig.OnlyOutputUpdatedColumns = true
	encoder, err = NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)

	err = encoder.AppendRowChangedEvent(ctx, "", updateEvent)
	require.NoError(t, err)

	message := encoder.Build()[0]

	decoder, err = NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	decoder.AddKeyValue(message.Key, message.Value)

	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)

	decoded := decoder.NextDMLEvent()
	change, ok := decoded.GetNextRow()
	require.True(t, ok)

	common.CompareRow(t, updateEvent.Event, updateEvent.TableInfo, change, decoded.TableInfo)
}

func TestDDLSequence(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON)

	encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)

	dec, err := NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	createDB := helper.DDL2Event(`create database abc`)

	m, err := encoder.EncodeDDLEvent(createDB)
	require.NoError(t, err)

	dec.AddKeyValue(m.Key, m.Value)

	messageType, hasNext := dec.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeDDL, messageType)

	obtained := dec.NextDDLEvent()
	require.Equal(t, createDB.Query, obtained.Query)
	require.Equal(t, createDB.Type, obtained.Type)
	require.Equal(t, obtained.GetBlockedTables().InfluenceType, commonEvent.InfluenceTypeNormal)

	dropDB := helper.DDL2Event(`drop database abc`)

	m, err = encoder.EncodeDDLEvent(dropDB)
	require.NoError(t, err)

	dec.AddKeyValue(m.Key, m.Value)

	messageType, hasNext = dec.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeDDL, messageType)

	obtained = dec.NextDDLEvent()
	require.Equal(t, dropDB.Query, obtained.Query)
	require.Equal(t, dropDB.Type, obtained.Type)
	require.Equal(t, obtained.GetBlockedTables().InfluenceType, commonEvent.InfluenceTypeDB)

	helper.Tk().MustExec("use test")

	createTable := helper.DDL2Event(`create table t(a int primary key, b int)`)

	m, err = encoder.EncodeDDLEvent(createTable)
	require.NoError(t, err)

	dec.AddKeyValue(m.Key, m.Value)

	messageType, hasNext = dec.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeDDL, messageType)

	obtained = dec.NextDDLEvent()
	require.Equal(t, createTable.Query, obtained.Query)
	require.Equal(t, createTable.Type, obtained.Type)
	require.Equal(t, obtained.GetBlockedTables().InfluenceType, commonEvent.InfluenceTypeNormal)

	insert := helper.DML2Event("test", "t", `insert into test.t(a,b) values (1,1)`)
	require.NotNil(t, insert)
	insertRow, ok := insert.GetNextRow()
	require.True(t, ok)

	columnSelector := columnselector.NewDefaultColumnSelector()
	insertEvent := &commonEvent.RowEvent{
		TableInfo:      insert.TableInfo,
		CommitTs:       insert.GetCommitTs(),
		Event:          insertRow,
		ColumnSelector: columnSelector,
		Callback:       func() {},
	}

	err = encoder.AppendRowChangedEvent(ctx, "", insertEvent)
	require.NoError(t, err)

	m = encoder.Build()[0]

	dec.AddKeyValue(m.Key, m.Value)
	messageType, hasNext = dec.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)

	decodedInsert := dec.NextDMLEvent()
	require.NotZero(t, decodedInsert.GetTableID())

	addColumn := helper.DDL2Event(`alter table t add column c int`)

	m, err = encoder.EncodeDDLEvent(addColumn)
	require.NoError(t, err)

	dec.AddKeyValue(m.Key, m.Value)

	messageType, hasNext = dec.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeDDL, messageType)

	obtained = dec.NextDDLEvent()
	require.Equal(t, addColumn.Query, obtained.Query)
	require.Equal(t, addColumn.Type, obtained.Type)
	require.Equal(t, obtained.GetBlockedTables().InfluenceType, commonEvent.InfluenceTypeNormal)
	require.Equal(t, decodedInsert.GetTableID(), obtained.GetBlockedTables().TableIDs[0])

	dropTable := helper.DDL2Event(`drop table t`)

	m, err = encoder.EncodeDDLEvent(dropTable)
	require.NoError(t, err)

	dec.AddKeyValue(m.Key, m.Value)

	messageType, hasNext = dec.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeDDL, messageType)

	obtained = dec.NextDDLEvent()
	require.Equal(t, dropTable.Query, obtained.Query)
	require.Equal(t, dropTable.Type, obtained.Type)
	require.Equal(t, obtained.GetBlockedTables().InfluenceType, commonEvent.InfluenceTypeNormal)
}

func TestDecoderTableInfoCacheUsesDDLCommitTsAcrossColumnChanges(t *testing.T) {
	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON)
	codecConfig.EnableTiDBExtension = true

	decoder, err := NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	buildRowMessage := func(commitTs uint64, mysqlTypes map[string]string) *canalJSONMessageWithTiDBExtension {
		data := map[string]any{
			"data": "insert_1",
			"id":   "525",
		}
		if _, ok := mysqlTypes["new_col"]; ok {
			data["new_col"] = nil
		}
		return &canalJSONMessageWithTiDBExtension{
			JSONMessage: &JSONMessage{
				Schema:    "test",
				Table:     "table_5",
				PKNames:   []string{"id"},
				IsDDL:     false,
				EventType: "INSERT",
				SQLType: map[string]int32{
					"data":    12,
					"id":      4,
					"new_col": 4,
				},
				MySQLType: mysqlTypes,
				Data:      []map[string]any{data},
			},
			Extensions: &tidbExtension{CommitTs: commitTs},
		}
	}

	decodeRow := func(message *canalJSONMessageWithTiDBExtension) *commonEvent.DMLEvent {
		payload, err := json.Marshal(message)
		require.NoError(t, err)
		decoder.AddKeyValue(nil, payload)
		messageType, hasNext := decoder.HasNext()
		require.True(t, hasNext)
		require.Equal(t, common.MessageTypeRow, messageType)
		return decoder.NextDMLEvent()
	}

	columnNames := func(event *commonEvent.DMLEvent) []string {
		columns := event.TableInfo.GetColumns()
		result := make([]string, 0, len(columns))
		for _, column := range columns {
			result = append(result, column.Name.O)
		}
		return result
	}

	oldSchema := map[string]string{
		"data": "varchar(255)",
		"id":   "int",
	}
	newSchema := map[string]string{
		"data":    "varchar(255)",
		"id":      "int",
		"new_col": "int",
	}

	oldEvent := decodeRow(buildRowMessage(100, oldSchema))
	require.Equal(t, []string{"data", "id"}, columnNames(oldEvent))

	ddlMessage := &canalJSONMessageWithTiDBExtension{
		JSONMessage: &JSONMessage{
			Schema:    "test",
			Table:     "table_5",
			IsDDL:     true,
			EventType: "ALTER",
			Query:     "ALTER TABLE `test`.`table_5` ADD COLUMN `new_col` INT",
		},
		Extensions: &tidbExtension{CommitTs: 200},
	}
	payload, err := json.Marshal(ddlMessage)
	require.NoError(t, err)
	decoder.AddKeyValue(nil, payload)
	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeDDL, messageType)
	ddl := decoder.NextDDLEvent()
	require.Equal(t, oldEvent.GetTableID(), ddl.GetBlockedTables().TableIDs[0])

	newEvent := decodeRow(buildRowMessage(300, newSchema))
	require.Equal(t, []string{"data", "id", "new_col"}, columnNames(newEvent))

	lateOldEvent := decodeRow(buildRowMessage(100, oldSchema))
	require.Equal(t, []string{"data", "id"}, columnNames(lateOldEvent))
	require.Equal(t, oldEvent.GetTableID(), lateOldEvent.GetTableID())
	require.Equal(t, oldEvent.GetTableID(), newEvent.GetTableID())
}

func TestDecoderTableInfoCacheUsesDDLCommitTsBoundary(t *testing.T) {
	dec := &decoder{
		cache: common.NewTableInfoProvider(),
	}
	buildMessage := func(commitTs uint64, mysqlTypes map[string]string) *canalJSONMessageWithTiDBExtension {
		return &canalJSONMessageWithTiDBExtension{
			JSONMessage: &JSONMessage{
				Schema:    "test",
				Table:     "table_5",
				PKNames:   []string{"id"},
				MySQLType: mysqlTypes,
			},
			Extensions: &tidbExtension{CommitTs: commitTs},
		}
	}
	columnNames := func(tableInfo *commonType.TableInfo) []string {
		columns := tableInfo.GetColumns()
		result := make([]string, 0, len(columns))
		for _, column := range columns {
			result = append(result, column.Name.O)
		}
		return result
	}
	beforeDropSchema := map[string]string{
		"data":    "varchar(255)",
		"id":      "int",
		"new_col": "int",
	}
	afterDropSchema := map[string]string{
		"data": "varchar(255)",
		"id":   "int",
	}

	dec.cache.AddDDL("test", "table_5", 200)
	sameTsAsDDL := dec.queryTableInfo(buildMessage(200, beforeDropSchema), true)
	afterDDL := dec.queryTableInfo(buildMessage(300, afterDropSchema), true)
	lateSameTsAsDDL := dec.queryTableInfo(buildMessage(200, beforeDropSchema), true)

	require.Equal(t, []string{"data", "id", "new_col"}, columnNames(sameTsAsDDL))
	require.Equal(t, []string{"data", "id"}, columnNames(afterDDL))
	require.NotSame(t, sameTsAsDDL, afterDDL)
	require.Same(t, sameTsAsDDL, lateSameTsAsDDL)
}

func TestCreateTableDDL(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	ddlEvent := helper.DDL2Event(`create table test.t(a tinyint primary key, b int)`)

	codecConfig := common.NewConfig(config.ProtocolCanalJSON)
	ctx := context.Background()

	for _, enableTiDBExtension := range []bool{false, true} {
		codecConfig.EnableTiDBExtension = enableTiDBExtension
		encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
		require.NoError(t, err)

		message, err := encoder.EncodeDDLEvent(ddlEvent)
		require.NoError(t, err)

		decoder, err := NewDecoder(ctx, codecConfig, nil, nil)
		require.NoError(t, err)

		decoder.AddKeyValue(message.Key, message.Value)

		messageType, hasNext := decoder.HasNext()
		require.True(t, hasNext)
		require.Equal(t, common.MessageTypeDDL, messageType)

		obtained := decoder.NextDDLEvent()
		require.Equal(t, ddlEvent.Query, obtained.Query)
		require.Equal(t, ddlEvent.Type, obtained.Type)
		require.Equal(t, obtained.GetBlockedTables().InfluenceType, commonEvent.InfluenceTypeNormal)
		require.Equal(t, ddlEvent.SchemaName, obtained.SchemaName)
		require.Equal(t, ddlEvent.TableName, obtained.TableName)
		if enableTiDBExtension {
			require.Equal(t, ddlEvent.FinishedTs, obtained.FinishedTs)
		}
	}
}

// checkpointTs
func TestCheckpointTs(t *testing.T) {
	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON)
	encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)

	watermark := uint64(179394)
	message, err := encoder.EncodeCheckpointEvent(watermark)
	require.NoError(t, err)
	require.Nil(t, message)

	// with extension
	codecConfig.EnableTiDBExtension = true
	encoder, err = NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)
	message, err = encoder.EncodeCheckpointEvent(watermark)
	require.NoError(t, err)

	decoder, err := NewDecoder(ctx, codecConfig, nil, nil)
	require.NoError(t, err)

	decoder.AddKeyValue(message.Key, message.Value)

	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeResolved, messageType)

	obtained := decoder.NextResolvedEvent()
	require.Equal(t, watermark, obtained)
}

func TestRowKey(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	createTableDDL := `create table test.t(
		id int primary key auto_increment,
 		a tinyint, b tinyint unsigned,
 		c smallint, d smallint unsigned,
 		e mediumint, f mediumint unsigned,
 		g int, h int unsigned,
 		i bigint, j bigint unsigned)`

	job := helper.DDL2Job(createTableDDL)
	tableInfo := helper.GetTableInfo(job)

	sql := `insert into test.t values(
		1,
		-128, 0,
		-32768, 0,
		-8388608, 0,
		-2147483648, 0,
		-9223372036854775808, 0)`
	values := helper.DML2Event("test", "t", sql)
	row, ok := values.GetNextRow()
	require.True(t, ok)
	columnSelector := columnselector.NewDefaultColumnSelector()
	event := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       values.GetCommitTs(),
		Event:          row,
		ColumnSelector: columnSelector,
		Callback:       func() {},
	}

	ctx := context.Background()
	codecConfig := common.NewConfig(config.ProtocolCanalJSON)
	codecConfig.ContentCompatible = true
	codecConfig.OnlyOutputUpdatedColumns = true
	codecConfig.EnableTiDBExtension = true
	codecConfig.OutputRowKey = true
	encoder, err := NewJSONRowEventEncoder(codecConfig, nil)
	require.NoError(t, err)
	err = encoder.AppendRowChangedEvent(ctx, "", event)
	require.NoError(t, err)
	messages := encoder.Build()
	require.Len(t, messages, 1)
	message := messages[0]

	var data map[string]json.RawMessage
	err = json.Unmarshal(message.Value, &data)
	require.NoError(t, err)

	var tidb_ext struct {
		CommitTs int64  `json:"commitTs"`
		Rowkey   string `json:"rowkey"`
	}
	err = json.Unmarshal(data["_tidb"], &tidb_ext)
	require.NoError(t, err)

	require.NotEqual(t, tidb_ext.CommitTs, 0)
	expectedRowKey := tablecodec.EncodeRowKeyWithHandle(tableInfo.TableName.TableID, kv.IntHandle(1))
	expected := base64.StdEncoding.EncodeToString(expectedRowKey)
	require.Equal(t, expected, tidb_ext.Rowkey)
}

// TestTableInfoFromMessageLocatesRowByPrimaryKey checks the contract between the
// decoder and the MySQL sink: the sink builds the WHERE clause of an UPDATE from
// the table info handle key, so a composite primary key must resolve to all of
// its columns. Before the handle flags and column offsets were fixed, the
// alphabetically first column (s_data here, because the decoder sorts columns by
// name) was used instead, which made every UPDATE scan the whole table.
func TestTableInfoFromMessageLocatesRowByPrimaryKey(t *testing.T) {
	dec := &decoder{
		cache: common.NewTableInfoProvider(),
	}
	tableInfo := dec.queryTableInfo(&canalJSONMessageWithTiDBExtension{
		JSONMessage: &JSONMessage{
			Schema:  "test",
			Table:   "stock",
			PKNames: []string{"s_i_id", "s_w_id"},
			MySQLType: map[string]string{
				"s_data":     "varchar(50)",
				"s_i_id":     "int",
				"s_quantity": "int",
				"s_w_id":     "int",
			},
		},
		Extensions: &tidbExtension{CommitTs: 100},
	}, true)

	common.RequireRowLocatorByPrimaryKey(t, tableInfo, "s_i_id", "s_w_id")
}

func TestDDLInvalidatesCache(t *testing.T) {
	ctx := t.Context()
	cfg := common.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true
	encoder, err := NewJSONRowEventEncoder(cfg, nil)
	require.NoError(t, err)

	provider := common.NewTableInfoProvider()
	dec, err := NewDecoder(ctx, cfg, nil, nil)
	require.NoError(t, err)
	dec.ShareTableInfo(provider)

	t1 := commonType.WrapTableInfo("test", &model.TableInfo{ID: 1, Name: ast.NewCIStr("t1"), UpdateTS: 100})
	t2 := commonType.WrapTableInfo("other", &model.TableInfo{ID: 2, Name: ast.NewCIStr("t2"), UpdateTS: 100})
	provider.WriteTableInfo(t1, 0)
	provider.WriteTableInfo(t2, 0)

	msg, err := encoder.EncodeDDLEvent(&commonEvent.DDLEvent{
		FinishedTs: 120,
		Type:       byte(model.ActionExchangeTablePartition),
		SchemaName: "test",
		TableName:  "t1",
		Query:      "ALTER TABLE test.t1 EXCHANGE PARTITION p0 WITH TABLE test.t_normal",
	})
	require.NoError(t, err)
	dec.AddKeyValue(msg.Key, msg.Value)
	tp, hasNext := dec.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeDDL, tp)
	_ = dec.NextDDLEvent()

	_, before := provider.ReadAt("other", "t2", 120)
	require.Same(t, t2, before)
	_, afterT1 := provider.ReadAt("test", "t1", 121)
	require.Nil(t, afterT1)
	_, afterT2 := provider.ReadAt("other", "t2", 121)
	require.Nil(t, afterT2)
}

func TestTxnTableInfo(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true
	cfg.Terminator = "\n"

	insert := func(table, id, v string, ts int64) string {
		return `{"database":"test","table":"` + table + `","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","sqlType":{"id":4,"v":4},"mysqlType":{"id":"int","v":"int"},"data":[{"id":"` + id + `","v":"` + v + `"}],"_tidb":{"commitTs":` + strconv.FormatInt(ts, 10) + `}}`
	}
	keyOnly := `{"database":"test","table":"t1","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","sqlType":{"id":4},"mysqlType":{"id":"int"},"data":[{"id":"3"}],"_tidb":{"commitTs":103}}`

	dec := NewTxnDecoder(cfg)
	dec.AddKeyValue(nil, []byte(strings.Join([]string{
		insert("t1", "1", "10", 101),
		insert("t1", "2", "20", 102),
		keyOnly,
		insert("t2", "4", "40", 104),
	}, "\n")+"\n"))

	var events []*commonEvent.DMLEvent
	for {
		tp, hasNext := dec.HasNext()
		if !hasNext {
			break
		}
		require.Equal(t, common.MessageTypeRow, tp)
		dml := dec.NextDMLEvent()
		t.Cleanup(dml.PostFlush)
		events = append(events, dml)
	}
	require.Len(t, events, 4)

	// Same table and layout reuse the info, a changed column set or table rebuilds it.
	require.Same(t, events[0].TableInfo, events[1].TableInfo)
	require.NotSame(t, events[0].TableInfo, events[2].TableInfo)
	require.Len(t, events[2].TableInfo.GetColumns(), 1)
	require.NotSame(t, events[0].TableInfo, events[3].TableInfo)

	row, ok := events[1].GetNextRow()
	require.True(t, ok)
	require.Equal(t, int64(2), row.Row.GetInt64(0))
	require.Equal(t, int64(20), row.Row.GetInt64(1))
}

func TestColdDelete(t *testing.T) {
	ctx := t.Context()
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	_ = helper.DDL2Event("create table t1 (id int primary key, val varchar(32))")
	deleteEvent := helper.DML2Event("test", "t1", "insert into test.t1 values (1, 'old')")
	deleteEvent.CommitTs = 101
	deleteRow, ok := deleteEvent.GetNextRow()
	require.True(t, ok)
	deleteRow.PreRow, deleteRow.Row = deleteRow.Row, chunk.Row{}
	deleteRowEvent := &commonEvent.RowEvent{
		TableInfo:      deleteEvent.TableInfo,
		Event:          deleteRow,
		CommitTs:       deleteEvent.CommitTs,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}
	insertEvent := helper.DML2Event("test", "t1", "insert into test.t1 values (2, 'hello')")
	insertEvent.CommitTs = 102
	insertRow, ok := insertEvent.GetNextRow()
	require.True(t, ok)
	insertRowEvent := &commonEvent.RowEvent{
		TableInfo:      insertEvent.TableInfo,
		Event:          insertRow,
		CommitTs:       insertEvent.CommitTs,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	cfg := common.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true
	cfg.DeleteOnlyHandleKeyColumns = true

	encoder, err := NewJSONRowEventEncoder(cfg, nil)
	require.NoError(t, err)
	require.NoError(t, encoder.AppendRowChangedEvent(ctx, "", deleteRowEvent))
	deleteMsgs := encoder.Build()
	require.Len(t, deleteMsgs, 1)
	require.NoError(t, encoder.AppendRowChangedEvent(ctx, "", insertRowEvent))
	insertMsgs := encoder.Build()
	require.Len(t, insertMsgs, 1)

	provider := common.NewTableInfoProvider()
	decA, err := NewDecoder(ctx, cfg, nil, nil)
	require.NoError(t, err)
	decA.ShareTableInfo(provider)
	decB, err := NewDecoder(ctx, cfg, nil, nil)
	require.NoError(t, err)
	decB.ShareTableInfo(provider)

	decA.AddKeyValue(deleteMsgs[0].Key, deleteMsgs[0].Value)
	tp, hasNext := decA.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, tp)
	decodedDelete := decA.NextDMLEvent()
	t.Cleanup(decodedDelete.PostFlush)
	require.Len(t, decodedDelete.TableInfo.GetColumns(), 1)
	_, cachedAfterDelete := provider.ReadAt("test", "t1", 102)
	require.Nil(t, cachedAfterDelete)

	decB.AddKeyValue(insertMsgs[0].Key, insertMsgs[0].Value)
	tp, hasNext = decB.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, tp)
	decodedInsert := decB.NextDMLEvent()
	t.Cleanup(decodedInsert.PostFlush)
	require.Len(t, decodedInsert.TableInfo.GetColumns(), 2)
	row, ok := decodedInsert.GetNextRow()
	require.True(t, ok)
	require.Equal(t, int64(2), row.Row.GetInt64(0))
	require.Equal(t, "hello", string(row.Row.GetBytes(1)))

	_, cachedAfterInsert := provider.ReadAt("test", "t1", 103)
	require.Same(t, decodedInsert.TableInfo, cachedAfterInsert)
}

// TestCanalJSONSnapshotLayoutNotCached checks that a layout rebuilt from the
// snapshot is never written to the shared cache. buildData reports enum and set
// columns as varchar for the snapshot rows, so caching that layout would decode
// every later row of the table with the wrong column types.
func TestSnapshotLayoutNotCached(t *testing.T) {
	newMsg := func(mysqlType map[string]string) *canalJSONMessageWithTiDBExtension {
		return &canalJSONMessageWithTiDBExtension{
			JSONMessage: &JSONMessage{
				Schema:    "test",
				Table:     "t1",
				PKNames:   []string{"id"},
				MySQLType: mysqlType,
			},
			Extensions: &tidbExtension{CommitTs: 100},
		}
	}
	dec := &decoder{cache: common.NewTableInfoProvider()}
	shared := dec.queryTableInfo(newMsg(map[string]string{"id": "int", "val": "enum('a','b')"}), true)

	built := dec.queryTableInfo(newMsg(map[string]string{"id": "int", "val": "varchar(32)"}), false)
	require.NotSame(t, shared, built)
	require.Equal(t, mysql.TypeEnum, shared.GetColumns()[1].FieldType.GetType())
	require.Equal(t, mysql.TypeVarchar, built.GetColumns()[1].FieldType.GetType())
	_, cached := dec.cache.ReadAt("test", "t1", 101)
	require.Same(t, shared, cached)

	cachedInfo := dec.queryTableInfo(newMsg(map[string]string{"id": "int", "val": "varchar(32)"}), true)
	_, cached = dec.cache.ReadAt("test", "t1", 101)
	require.Same(t, cachedInfo, cached)
}

func TestSharedCacheValidatesLayoutAcrossPartitions(t *testing.T) {
	ctx := t.Context()
	cfg := common.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true
	provider := common.NewTableInfoProvider()

	decA, err := NewDecoder(ctx, cfg, nil, nil)
	require.NoError(t, err)
	decA.ShareTableInfo(provider)
	decB, err := NewDecoder(ctx, cfg, nil, nil)
	require.NoError(t, err)
	decB.ShareTableInfo(provider)

	decodeRow := func(dec common.EventDecoder, payload string) *commonEvent.DMLEvent {
		dec.AddKeyValue(nil, []byte(payload))
		tp, hasNext := dec.HasNext()
		require.True(t, hasNext)
		require.Equal(t, common.MessageTypeRow, tp)
		ev := dec.NextDMLEvent()
		t.Cleanup(ev.PostFlush)
		return ev
	}

	// Partition A caches 2-column (id int, a int) at version 0.
	ev100 := decodeRow(decA, `{"id":0,"database":"test","table":"t","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","mysqlType":{"id":"int","a":"int"},"data":[{"id":"1","a":"10"}],"old":null,"_tidb":{"commitTs":100}}`)
	require.Len(t, ev100.TableInfo.GetColumns(), 2)

	// Partition B decodes DML@210 after ADD COLUMN c + MODIFY COLUMN a VARCHAR(32)
	// before Partition A processes DDL@200; no ParseInt panic and all 3 columns survive.
	ev210 := decodeRow(decB, `{"id":0,"database":"test","table":"t","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","mysqlType":{"id":"int","a":"varchar(32)","c":"int"},"data":[{"id":"2","a":"abc","c":"42"}],"old":null,"_tidb":{"commitTs":210}}`)
	require.NotSame(t, ev100.TableInfo, ev210.TableInfo)
	require.Len(t, ev210.TableInfo.GetColumns(), 3)
	row210, ok := ev210.GetNextRow()
	require.True(t, ok)
	require.Equal(t, "abc", string(row210.Row.GetBytes(0)))
	require.Equal(t, int64(42), row210.Row.GetInt64(1))
	require.Equal(t, int64(2), row210.Row.GetInt64(2))

	// Subsequent DML@215 reuses the new layout cached at version 210.
	ev215 := decodeRow(decB, `{"id":0,"database":"test","table":"t","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","mysqlType":{"id":"int","a":"varchar(32)","c":"int"},"data":[{"id":"3","a":"xyz","c":"43"}],"old":null,"_tidb":{"commitTs":215}}`)
	require.Same(t, ev210.TableInfo, ev215.TableInfo)

	// Lagging DML@150 still reuses intact version 0.
	ev150 := decodeRow(decA, `{"id":0,"database":"test","table":"t","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","mysqlType":{"id":"int","a":"int"},"data":[{"id":"4","a":"20"}],"old":null,"_tidb":{"commitTs":150}}`)
	require.Same(t, ev100.TableInfo, ev150.TableInfo)

	// Poisoned empty DDL slot 300 filled first by leading DML@410 still allows lagging DML@350 rebuild.
	provider.AddDDL("test", "t", 300)
	ev410 := decodeRow(decB, `{"id":0,"database":"test","table":"t","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","mysqlType":{"id":"int","a":"varchar(32)","c":"int","d":"int"},"data":[{"id":"5","a":"k","c":"1","d":"9"}],"old":null,"_tidb":{"commitTs":410}}`)
	ev350 := decodeRow(decA, `{"id":0,"database":"test","table":"t","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","mysqlType":{"id":"int","a":"varchar(32)","c":"int"},"data":[{"id":"6","a":"m","c":"2"}],"old":null,"_tidb":{"commitTs":350}}`)
	require.NotSame(t, ev410.TableInfo, ev350.TableInfo)
	require.Len(t, ev350.TableInfo.GetColumns(), 3)

	// Primary-key-only change (identical mysqlType, different pkNames) triggers rebuild.
	evPK := decodeRow(decB, `{"id":0,"database":"test","table":"t","pkNames":["id","c"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","mysqlType":{"id":"int","a":"varchar(32)","c":"int","d":"int"},"data":[{"id":"7","a":"n","c":"3","d":"4"}],"old":null,"_tidb":{"commitTs":420}}`)
	require.NotSame(t, ev410.TableInfo, evPK.TableInfo)

	// Key-only DELETE reuses cached TableInfo on matching PK type and rebuilds on PK type mismatch.
	delReuse := decodeRow(decB, `{"id":0,"database":"test","table":"t","pkNames":["id","c"],"isDdl":false,"type":"DELETE","es":1,"ts":1,"sql":"","mysqlType":{"id":"int","c":"int"},"data":[{"id":"7","c":"3"}],"old":null,"_tidb":{"commitTs":421}}`)
	require.Same(t, evPK.TableInfo, delReuse.TableInfo)
	delMismatch := decodeRow(decB, `{"id":0,"database":"test","table":"t","pkNames":["id","c"],"isDdl":false,"type":"DELETE","es":1,"ts":1,"sql":"","mysqlType":{"id":"bigint","c":"int"},"data":[{"id":"7","c":"3"}],"old":null,"_tidb":{"commitTs":422}}`)
	require.NotSame(t, evPK.TableInfo, delMismatch.TableInfo)
	_, stillPK := provider.ReadAt("test", "t", 422)
	require.Same(t, evPK.TableInfo, stillPK)
}

func TestCanalJSONDecoderRowChunkCapacity(t *testing.T) {
	ctx := t.Context()
	cfg := common.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true
	dec, err := NewDecoder(ctx, cfg, nil, nil)
	require.NoError(t, err)

	decodeAndCheckCap := func(payload string, wantCap int) {
		dec.AddKeyValue(nil, []byte(payload))
		tp, hasNext := dec.HasNext()
		require.True(t, hasNext)
		require.Equal(t, common.MessageTypeRow, tp)
		dml := dec.NextDMLEvent()
		require.Equal(t, wantCap, dml.Rows.Capacity())
		dml.PostFlush()
	}

	decodeAndCheckCap(`{"id":0,"database":"test","table":"t","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","mysqlType":{"id":"int","v":"varchar(32)"},"data":[{"id":"1","v":"a"}],"old":null,"_tidb":{"commitTs":100}}`, 1)
	decodeAndCheckCap(`{"id":0,"database":"test","table":"t","pkNames":["id"],"isDdl":false,"type":"UPDATE","es":1,"ts":1,"sql":"","mysqlType":{"id":"int","v":"varchar(32)"},"data":[{"id":"1","v":"b"}],"old":[{"id":"1","v":"a"}],"_tidb":{"commitTs":101}}`, 2)
	decodeAndCheckCap(`{"id":0,"database":"test","table":"t","pkNames":["id"],"isDdl":false,"type":"DELETE","es":1,"ts":1,"sql":"","mysqlType":{"id":"int","v":"varchar(32)"},"data":[{"id":"1","v":"b"}],"old":null,"_tidb":{"commitTs":102}}`, 1)
}

func BenchmarkCanalJSONQueryTableInfo50Cols(b *testing.B) {
	mysqlTypes := make(map[string]string, 50)
	mysqlTypes["id"] = "int"
	for i := 1; i < 50; i++ {
		mysqlTypes["col_"+strconv.Itoa(i)] = "varchar(64)"
	}
	msg := &canalJSONMessageWithTiDBExtension{
		JSONMessage: &JSONMessage{
			Schema:    "test",
			Table:     "t50",
			PKNames:   []string{"id"},
			MySQLType: mysqlTypes,
		},
		Extensions: &tidbExtension{CommitTs: 100},
	}
	dec := &decoder{cache: common.NewTableInfoProvider()}
	dec.queryTableInfo(msg, true)

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		dec.queryTableInfo(msg, true)
	}
}

func benchmarkCanalJSONTableInfo() *commonType.TableInfo {
	intFT := types.NewFieldType(mysql.TypeLong)
	intFT.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	varFT := types.NewFieldType(mysql.TypeVarchar)
	return commonType.WrapTableInfo("test", &model.TableInfo{
		ID:         1,
		Name:       ast.NewCIStr("sbtest1"),
		PKIsHandle: true,
		UpdateTS:   100,
		Columns: []*model.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, FieldType: *intFT, State: model.StatePublic, Version: model.CurrLatestColumnInfoVersion},
			{ID: 2, Name: ast.NewCIStr("k"), Offset: 1, FieldType: *intFT, State: model.StatePublic, Version: model.CurrLatestColumnInfoVersion},
			{ID: 3, Name: ast.NewCIStr("c"), Offset: 2, FieldType: *varFT, State: model.StatePublic, Version: model.CurrLatestColumnInfoVersion},
			{ID: 4, Name: ast.NewCIStr("pad"), Offset: 3, FieldType: *varFT, State: model.StatePublic, Version: model.CurrLatestColumnInfoVersion},
		},
	})
}

func benchmarkCanalJSONRows(tb testing.TB, cfg *common.Config) []*common.Message {
	tb.Helper()
	enc, err := NewJSONRowEventEncoder(cfg, nil)
	require.NoError(tb, err)

	tInfo := benchmarkCanalJSONTableInfo()
	msgs := make([]*common.Message, 0, 16)
	for i := range 16 {
		chk := chunk.NewChunkWithCapacity(tInfo.GetFieldSlice(), 1)
		chk.AppendInt64(0, int64(i+1))
		chk.AppendInt64(1, int64(i*10))
		chk.AppendString(2, "68487932199-96439406143-93774651418-31628894025-83583369881")
		chk.AppendString(3, "29073486737-43615416984-26334895781-01146693622-56160255175")
		require.NoError(tb, enc.AppendRowChangedEvent(tb.Context(), "topic", &commonEvent.RowEvent{
			TableInfo:      tInfo,
			CommitTs:       uint64(1000 + i),
			Event:          commonEvent.RowChange{Row: chk.GetRow(0), RowType: commonType.RowTypeInsert},
			ColumnSelector: columnselector.NewDefaultColumnSelector(),
			Callback:       func() {},
		}))
		msgs = append(msgs, enc.Build()...)
	}
	require.Len(tb, msgs, 16)
	return msgs
}

func TestCanalTxnDecoderRetainsCacheAcrossBatches(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true
	cfg.Terminator = "\n"

	dec := NewTxnDecoder(cfg)
	// Seed full row schema on batch 1.
	dec.AddKeyValue(nil, []byte(`{"id":0,"database":"test","table":"t","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","mysqlType":{"id":"int","v":"varchar(32)"},"data":[{"id":"1","v":"a"}],"old":null,"_tidb":{"commitTs":100}}`+"\n"))
	tp, ok := dec.HasNext()
	require.True(t, ok)
	require.Equal(t, common.MessageTypeRow, tp)
	require.False(t, dec.fastReady)
	dec.NextDMLEvent().PostFlush()

	// Single-row batch 2 must reuse cached layout and hit fast path directly.
	dec.AddKeyValue(nil, []byte(`{"id":0,"database":"test","table":"t","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","mysqlType":{"id":"int","v":"varchar(32)"},"data":[{"id":"2","v":"b"}],"old":null,"_tidb":{"commitTs":101}}`+"\n"))
	tp, ok = dec.HasNext()
	require.True(t, ok)
	require.Equal(t, common.MessageTypeRow, tp)
	require.True(t, dec.fastReady)
	dml := dec.NextDMLEvent()
	require.Equal(t, int64(2), dml.Rows.GetRow(0).GetInt64(0))
	dml.PostFlush()

	// Handle-key-only DELETE on an uncached table must not poison d.layout.
	dec2 := NewTxnDecoder(cfg)
	dec2.AddKeyValue(nil, []byte(`{"id":0,"database":"test","table":"t_ohk","pkNames":["id"],"isDdl":false,"type":"DELETE","es":1,"ts":1,"sql":"","mysqlType":{"id":"int"},"data":[{"id":"1"}],"old":null,"_tidb":{"commitTs":100,"onlyHandleKey":true}}`+"\n"))
	_, ok = dec2.HasNext()
	require.True(t, ok)
	dec2.NextDMLEvent().PostFlush()
	require.Nil(t, dec2.layout)
}

func BenchmarkCanalJSONDecoderDML(b *testing.B) {
	cfg := common.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true
	msgs := benchmarkCanalJSONRows(b, cfg)

	dec, err := NewDecoder(b.Context(), cfg, nil, nil)
	require.NoError(b, err)
	for _, m := range msgs {
		dec.AddKeyValue(m.Key, m.Value)
		_, ok := dec.HasNext()
		require.True(b, ok)
		common.ReleaseDMLEventRows(dec.NextDMLEvent())
	}

	b.ReportAllocs()
	for b.Loop() {
		for _, m := range msgs {
			dec.AddKeyValue(m.Key, m.Value)
			_, ok := dec.HasNext()
			if !ok {
				b.Fatal("expected row")
			}
			common.ReleaseDMLEventRows(dec.NextDMLEvent())
		}
	}
}

func BenchmarkCanalJSONTxnDecoderDML(b *testing.B) {
	cfg := common.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true
	cfg.Terminator = "\n"
	msgs := benchmarkCanalJSONRows(b, cfg)

	var payload []byte
	for _, m := range msgs {
		payload = append(payload, m.Value...)
		payload = append(payload, '\n')
	}

	dec := NewTxnDecoder(cfg)
	dec.AddKeyValue(nil, payload)
	for {
		_, ok := dec.HasNext()
		if !ok {
			break
		}
		common.ReleaseDMLEventRows(dec.NextDMLEvent())
	}

	b.ReportAllocs()
	for b.Loop() {
		dec.AddKeyValue(nil, payload)
		for {
			_, ok := dec.HasNext()
			if !ok {
				break
			}
			common.ReleaseDMLEventRows(dec.NextDMLEvent())
		}
	}
}

func TestCanalJSONFastDecodeMatchesSlowPath(t *testing.T) {
	ctx := t.Context()
	_, insertEvent, updateEvent, deleteEvent := common.NewLargeEvent4Test(t)

	// Build a sparse partial-update event (unchanged columns omitted in PreRow except
	// explicit null & modified string/binary/json) to verify UPDATE pre-row inheritance.
	tInfo := updateEvent.TableInfo
	cols := tInfo.GetColumns()
	preChk := chunk.NewChunkWithCapacity(tInfo.GetFieldSlice(), 1)
	preRowSrc := updateEvent.Event.PreRow
	for idx, col := range cols {
		if preRowSrc.IsNull(idx) {
			preChk.AppendNull(idx)
			continue
		}
		switch col.Name.O {
		case "varcharT":
			preChk.AppendString(idx, "quote\"and\\slash\nline")
		case "binaryT":
			preChk.AppendBytes(idx, []byte("测试Binary_pre\x00\xff"))
		case "jsonT":
			bj := preRowSrc.GetJSON(idx)
			preChk.AppendJSON(idx, bj)
		case "t":
			// Make previously non-null column NULL in pre-row.
			preChk.AppendNull(idx)
		default:
			d := preRowSrc.GetDatum(idx, &col.FieldType)
			preChk.AppendDatum(idx, &d)
		}
	}
	mutatedUpdate := &commonEvent.RowEvent{
		TableInfo:      tInfo,
		CommitTs:       updateEvent.CommitTs + 10,
		Event:          commonEvent.RowChange{PreRow: preChk.GetRow(0), Row: updateEvent.Event.Row, RowType: commonType.RowTypeUpdate},
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}
	insertWarm := &commonEvent.RowEvent{
		TableInfo:      insertEvent.TableInfo,
		CommitTs:       insertEvent.CommitTs + 1,
		Event:          insertEvent.Event,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}
	deleteWarm := &commonEvent.RowEvent{
		TableInfo:      deleteEvent.TableInfo,
		CommitTs:       deleteEvent.CommitTs + 20,
		Event:          deleteEvent.Event,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	for _, enableExt := range []bool{true, false} {
		t.Run("ext_"+strconv.FormatBool(enableExt), func(t *testing.T) {
			cfg := common.NewConfig(config.ProtocolCanalJSON)
			cfg.EnableTiDBExtension = enableExt
			cfg.OnlyOutputUpdatedColumns = true

			enc, err := NewJSONRowEventEncoder(cfg, nil)
			require.NoError(t, err)

			decFastIface, err := NewDecoder(ctx, cfg, nil, nil)
			require.NoError(t, err)
			decFast := decFastIface.(*decoder)
			decSlowIface, err := NewDecoder(ctx, cfg, nil, nil)
			require.NoError(t, err)
			decSlow := decSlowIface.(*decoder)

			events := []*commonEvent.RowEvent{insertEvent, insertWarm, mutatedUpdate, deleteWarm}
			for i, ev := range events {
				require.NoError(t, enc.AppendRowChangedEvent(ctx, "", ev))
				msgs := enc.Build()
				require.Len(t, msgs, 1)

				decFast.AddKeyValue(msgs[0].Key, msgs[0].Value)
				tp, hasNext := decFast.HasNext()
				require.True(t, hasNext)
				require.Equal(t, common.MessageTypeRow, tp)
				fastDML := decFast.NextDMLEvent()

				var slowMsg canalJSONMessageInterface = &JSONMessage{}
				if enableExt {
					slowMsg = &canalJSONMessageWithTiDBExtension{
						JSONMessage: &JSONMessage{},
						Extensions:  &tidbExtension{},
					}
				}
				require.NoError(t, json.Unmarshal(msgs[0].Value, slowMsg))
				slowDML := decSlow.canalJSONMessage2DMLEvent(slowMsg, false)

				fastRow, ok := fastDML.GetNextRow()
				require.True(t, ok, "row %d", i)
				slowRow, ok := slowDML.GetNextRow()
				require.True(t, ok, "row %d", i)
				common.CompareRow(t, slowRow, slowDML.TableInfo, fastRow, fastDML.TableInfo)
				fastDML.PostFlush()
				slowDML.PostFlush()
			}
			// With TiDB extension enabled, row 0 seeds cache via slow path and rows 1..3 hit fast path.
			if enableExt {
				require.Equal(t, uint32(3), decFast.fast.epoch)
			}
		})
	}

	// Verify txnDecoder multi-row newline-delimited fast path + layout-change fallback.
	txnCfg := common.NewConfig(config.ProtocolCanalJSON)
	txnCfg.EnableTiDBExtension = true
	txnCfg.Terminator = "\n"
	txnDec := NewTxnDecoder(txnCfg)
	line1 := `{"database":"test","table":"t1","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","sqlType":{"id":4,"v":12},"mysqlType":{"id":"int","v":"varchar(32)"},"data":[{"id":"1","v":"a"}],"old":null,"_tidb":{"commitTs":100}}`
	line2 := `{"database":"test","table":"t1","pkNames":["id"],"isDdl":false,"type":"UPDATE","es":1,"ts":1,"sql":"","sqlType":{"id":4,"v":12},"mysqlType":{"id":"int","v":"varchar(32)"},"data":[{"id":"1","v":"b\"c"}],"old":[{"v":"a"}],"_tidb":{"commitTs":101}}`
	line3 := `{"database":"test","table":"t1","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","sqlType":{"id":4,"v":4},"mysqlType":{"id":"int","v":"int"},"data":[{"id":"2","v":"99"}],"old":null,"_tidb":{"commitTs":102}}`
	txnDec.AddKeyValue(nil, []byte(line1+"\n"+line2+"\n"+line3+"\n"))

	var txnEvents []*commonEvent.DMLEvent
	for {
		tp, hasNext := txnDec.HasNext()
		if !hasNext {
			break
		}
		require.Equal(t, common.MessageTypeRow, tp)
		dml := txnDec.NextDMLEvent()
		t.Cleanup(dml.PostFlush)
		txnEvents = append(txnEvents, dml)
	}
	require.Len(t, txnEvents, 3)
	require.Equal(t, uint32(2), txnDec.fast.epoch)
	updRow, ok := txnEvents[1].GetNextRow()
	require.True(t, ok)
	require.Equal(t, int64(1), updRow.PreRow.GetInt64(0))
	require.Equal(t, "a", string(updRow.PreRow.GetBytes(1)))
	require.Equal(t, int64(1), updRow.Row.GetInt64(0))
	require.Equal(t, `b"c`, string(updRow.Row.GetBytes(1)))
	require.NotSame(t, txnEvents[0].TableInfo, txnEvents[2].TableInfo)
	require.Equal(t, mysql.TypeLong, txnEvents[2].TableInfo.GetColumns()[1].GetType())
}

func TestCanalJSONTxnDecoderSetTableVersionIsolation(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true
	cfg.Terminator = "\n"

	dec := NewTxnDecoder(cfg)
	line1 := `{"database":"test","table":"t1","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","sqlType":{"id":4,"v":4},"mysqlType":{"id":"int","v":"int"},"data":[{"id":"1","v":"10"}],"old":null,"_tidb":{"commitTs":101}}` + "\n"
	line2 := `{"database":"test","table":"t1","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","sqlType":{"id":4,"v":4},"mysqlType":{"id":"int","v":"int"},"data":[{"id":"1","v":"20"}],"old":null,"_tidb":{"commitTs":201}}` + "\n"

	dec.SetTableVersion(100)
	dec.AddKeyValue(nil, []byte(line1))
	tp, hasNext := dec.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, tp)
	dml1 := dec.NextDMLEvent()
	t.Cleanup(func() { common.ReleaseDMLEventRows(dml1) })
	require.Equal(t, uint64(100), dml1.TableInfo.UpdateTS)

	dec.SetTableVersion(200)
	dec.AddKeyValue(nil, []byte(line2))
	tp, hasNext = dec.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, tp)
	dml2 := dec.NextDMLEvent()
	t.Cleanup(func() { common.ReleaseDMLEventRows(dml2) })
	require.Equal(t, uint64(200), dml2.TableInfo.UpdateTS)
	require.Equal(t, uint64(100), dml1.TableInfo.UpdateTS)
	require.NotSame(t, dml1.TableInfo, dml2.TableInfo)
}
