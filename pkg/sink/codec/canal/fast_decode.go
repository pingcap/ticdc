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

package canal

import (
	"math/bits"
	"slices"
	"unicode/utf8"

	"github.com/pingcap/log"
	commonType "github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/util"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	canal "github.com/pingcap/tiflow/proto/canal"
	"go.uber.org/zap"
)

const (
	topFieldDB uint16 = 1 << iota
	topFieldTable
	topFieldPKNames
	topFieldIsDDL
	topFieldType
	topFieldMySQLType
	topFieldData
	topFieldOld
	topFieldTiDB
)

type canalLayout struct {
	colMap     map[string]int
	mysqlTypes []string
	pkNames    []string
}

func buildCanalLayout(info *commonType.TableInfo, mysqlTypes map[string]string, pkNames []string) *canalLayout {
	columns := info.GetColumns()
	colMap := make(map[string]int, len(columns))
	colTypes := make([]string, len(columns))
	for idx, col := range columns {
		name := col.Name.O
		colMap[name] = idx
		colTypes[idx] = mysqlTypes[name]
	}
	return &canalLayout{
		colMap:     colMap,
		mysqlTypes: colTypes,
		pkNames:    slices.Clone(pkNames),
	}
}

func (l *canalLayout) matches(msg canalJSONMessageInterface) bool {
	if !samePKNames(l.pkNames, msg.getPKNames()) {
		return false
	}
	msgTypes := msg.getMySQLType()
	if msg.eventType() != canal.EventType_DELETE && len(msgTypes) != len(l.mysqlTypes) {
		return false
	}
	for col, typ := range msgTypes {
		idx, ok := l.colMap[col]
		if !ok || l.mysqlTypes[idx] != typ {
			return false
		}
	}
	return true
}

func samePKNames(lhs, rhs []string) bool {
	if len(lhs) != len(rhs) {
		return false
	}
	if slices.Equal(lhs, rhs) {
		return true
	}
	for _, name := range rhs {
		if !slices.Contains(lhs, name) {
			return false
		}
	}
	for _, name := range lhs {
		if !slices.Contains(rhs, name) {
			return false
		}
	}
	return true
}

type fastCanalCol struct {
	off    uint32
	length uint32
	isNull bool
}

type canalFastDecoder struct {
	jr common.FastJSONReader

	epoch     uint32
	dataCols  []fastCanalCol
	oldCols   []fastCanalCol
	dataStamp []uint32
	oldStamp  []uint32
	typeStamp []uint32

	arena      []byte
	keyScratch []byte
	valScratch []byte
	decodeBuf  []byte

	lastSchema string
	lastTable  string

	pendingTableInfo *commonType.TableInfo
	pendingCommitTs  uint64
	pendingEventType canal.EventType
	pendingEpoch     uint32
	pendingHasOld    bool
}

func (f *canalFastDecoder) trimScratch() {
	f.jr.Clear()
	f.pendingTableInfo = nil
	if cap(f.arena) > common.MaxFastDecodeScratchBytes {
		f.arena = nil
	} else {
		f.arena = f.arena[:0]
	}
	if cap(f.keyScratch) > common.MaxFastDecodeScratchBytes {
		f.keyScratch = nil
	}
	if cap(f.valScratch) > common.MaxFastDecodeScratchBytes {
		f.valScratch = nil
	}
	if cap(f.decodeBuf) > common.MaxFastDecodeScratchBytes {
		f.decodeBuf = nil
	}
}

func (f *canalFastDecoder) ensureCols(n int) uint32 {
	if cap(f.dataCols) < n {
		f.dataCols = make([]fastCanalCol, n)
		f.oldCols = make([]fastCanalCol, n)
		f.dataStamp = make([]uint32, n)
		f.oldStamp = make([]uint32, n)
		f.typeStamp = make([]uint32, n)
	}
	f.dataCols = f.dataCols[:n]
	f.oldCols = f.oldCols[:n]
	f.dataStamp = f.dataStamp[:n]
	f.oldStamp = f.oldStamp[:n]
	f.typeStamp = f.typeStamp[:n]

	f.epoch++
	if f.epoch == 0 {
		clear(f.dataStamp[:cap(f.dataStamp)])
		clear(f.oldStamp[:cap(f.oldStamp)])
		clear(f.typeStamp[:cap(f.typeStamp)])
		f.epoch = 1
	}
	return f.epoch
}

func (f *canalFastDecoder) parseMessage(
	raw []byte,
	enableTiDBExtension bool,
	lookup func(schema, table string, commitTs uint64) (*commonType.TableInfo, *canalLayout),
) (int, bool) {
	defer f.jr.Clear()
	f.pendingTableInfo = nil

	f.jr.Reset(raw)
	if !f.jr.ExpectKind('{') {
		return 0, false
	}

	dec := f.jr.Decoder()
	var (
		seenTop      uint16
		schema       string
		table        string
		commitTs     uint64
		eventType    canal.EventType
		isDDL        bool
		bailAfterTop bool
		pkNamesRaw   []byte
		mysqlTypeRaw []byte
		dataRaw      []byte
		oldRaw       []byte
	)

	for {
		kind := dec.PeekKind()
		if kind == '}' {
			if _, err := dec.ReadToken(); err != nil {
				return 0, false
			}
			break
		}
		if kind != '"' {
			return 0, false
		}
		field, ok := f.jr.ReadStringBytes(&f.keyScratch)
		if !ok {
			return 0, false
		}

		switch common.UnsafeBytesToString(field) {
		case "database":
			if seenTop&topFieldDB != 0 {
				return 0, false
			}
			seenTop |= topFieldDB
			s, ok := f.jr.ReadStringBytes(&f.valScratch)
			if !ok {
				return 0, false
			}
			schema = common.AssignCachedString(s, &f.lastSchema)
		case "table":
			if seenTop&topFieldTable != 0 {
				return 0, false
			}
			seenTop |= topFieldTable
			s, ok := f.jr.ReadStringBytes(&f.valScratch)
			if !ok {
				return 0, false
			}
			table = common.AssignCachedString(s, &f.lastTable)
		case "pkNames":
			if seenTop&topFieldPKNames != 0 {
				return 0, false
			}
			seenTop |= topFieldPKNames
			var ok bool
			pkNamesRaw, ok = f.jr.ReadRawSlice(raw)
			if !ok {
				return 0, false
			}
		case "isDdl":
			if seenTop&topFieldIsDDL != 0 {
				return 0, false
			}
			seenTop |= topFieldIsDDL
			v, ok := f.jr.ReadBool()
			if !ok {
				return 0, false
			}
			if v {
				isDDL = true
			}
		case "type":
			if seenTop&topFieldType != 0 {
				return 0, false
			}
			seenTop |= topFieldType
			tp, ok := f.jr.ReadStringBytes(&f.valScratch)
			if !ok {
				return 0, false
			}
			switch common.UnsafeBytesToString(tp) {
			case "INSERT":
				eventType = canal.EventType_INSERT
			case "UPDATE":
				eventType = canal.EventType_UPDATE
			case "DELETE":
				eventType = canal.EventType_DELETE
			default:
				bailAfterTop = true
			}
		case "mysqlType":
			if seenTop&topFieldMySQLType != 0 {
				return 0, false
			}
			seenTop |= topFieldMySQLType
			var ok bool
			mysqlTypeRaw, ok = f.jr.ReadRawSlice(raw)
			if !ok {
				return 0, false
			}
		case "data":
			if seenTop&topFieldData != 0 {
				return 0, false
			}
			seenTop |= topFieldData
			var ok bool
			dataRaw, ok = f.jr.ReadRawSlice(raw)
			if !ok {
				return 0, false
			}
		case "old":
			if seenTop&topFieldOld != 0 {
				return 0, false
			}
			seenTop |= topFieldOld
			var ok bool
			oldRaw, ok = f.jr.ReadRawSlice(raw)
			if !ok {
				return 0, false
			}
		case "_tidb":
			if seenTop&topFieldTiDB != 0 {
				return 0, false
			}
			seenTop |= topFieldTiDB
			if !enableTiDBExtension {
				if err := dec.SkipValue(); err != nil {
					return 0, false
				}
				break
			}
			if dec.PeekKind() == 'n' {
				if _, err := dec.ReadToken(); err != nil {
					return 0, false
				}
				bailAfterTop = true
				break
			}
			var extBail bool
			commitTs, extBail, ok = f.parseTiDBExtension()
			if !ok {
				return 0, false
			}
			if extBail {
				bailAfterTop = true
			}
		default:
			if err := dec.SkipValue(); err != nil {
				return 0, false
			}
		}
	}

	topConsumed := int(f.jr.InputOffset())
	if isDDL || bailAfterTop || eventType == 0 || len(dataRaw) == 0 || dataRaw[0] != '[' {
		return topConsumed, false
	}
	if enableTiDBExtension && seenTop&topFieldTiDB == 0 {
		return topConsumed, false
	}
	if eventType != canal.EventType_UPDATE && len(oldRaw) > 0 && oldRaw[0] != 'n' {
		return topConsumed, false
	}

	tableInfo, layout := lookup(schema, table, commitTs)
	if tableInfo == nil || layout == nil {
		return topConsumed, false
	}
	columns := tableInfo.GetColumns()
	if len(columns) == 0 || len(layout.mysqlTypes) != len(columns) {
		return topConsumed, false
	}

	epoch := f.ensureCols(len(columns))
	f.arena = f.arena[:0]

	if !f.matchesPKNames(pkNamesRaw, layout.pkNames) {
		return topConsumed, false
	}
	if !f.matchesMySQLTypes(mysqlTypeRaw, layout, eventType, epoch) {
		return topConsumed, false
	}
	if !f.parseRowArray(dataRaw, layout, f.dataCols, f.dataStamp, epoch) {
		return topConsumed, false
	}

	hasOld := false
	if eventType == canal.EventType_UPDATE && len(oldRaw) > 0 && oldRaw[0] != 'n' {
		if !f.parseRowArray(oldRaw, layout, f.oldCols, f.oldStamp, epoch) {
			return topConsumed, false
		}
		hasOld = true
	}

	f.pendingTableInfo = tableInfo
	f.pendingCommitTs = commitTs
	f.pendingEventType = eventType
	f.pendingEpoch = epoch
	f.pendingHasOld = hasOld
	return topConsumed, true
}

func (f *canalFastDecoder) parseTiDBExtension() (commitTs uint64, bail bool, ok bool) {
	if !f.jr.ExpectKind('{') {
		return 0, false, false
	}
	dec := f.jr.Decoder()
	var seen uint8
	for {
		kind := dec.PeekKind()
		if kind == '}' {
			_, err := dec.ReadToken()
			return commitTs, bail, err == nil
		}
		if kind != '"' {
			return 0, false, false
		}
		field, fOK := f.jr.ReadStringBytes(&f.keyScratch)
		if !fOK {
			return 0, false, false
		}
		switch common.UnsafeBytesToString(field) {
		case "commitTs":
			if seen&1 != 0 {
				return 0, false, false
			}
			seen |= 1
			v, vOK := f.jr.ReadUint64()
			if !vOK {
				return 0, false, false
			}
			commitTs = v
		case "watermarkTs":
			if seen&2 != 0 {
				return 0, false, false
			}
			seen |= 2
			v, vOK := f.jr.ReadUint64()
			if !vOK {
				return 0, false, false
			}
			if v != 0 {
				bail = true
			}
		case "onlyHandleKey":
			if seen&4 != 0 {
				return 0, false, false
			}
			seen |= 4
			v, vOK := f.jr.ReadBool()
			if !vOK {
				return 0, false, false
			}
			if v {
				bail = true
			}
		case "claimCheckLocation":
			if seen&8 != 0 {
				return 0, false, false
			}
			seen |= 8
			s, sOK := f.jr.ReadStringBytes(&f.valScratch)
			if !sOK {
				return 0, false, false
			}
			if len(s) != 0 {
				bail = true
			}
		default:
			if err := dec.SkipValue(); err != nil {
				return 0, false, false
			}
		}
	}
}

func (f *canalFastDecoder) matchesPKNames(pkRaw []byte, expected []string) bool {
	if len(pkRaw) == 0 || pkRaw[0] == 'n' {
		return len(expected) == 0
	}
	if len(expected) > 64 {
		return false
	}
	f.jr.Reset(pkRaw)
	if !f.jr.ExpectKind('[') {
		return false
	}
	dec := f.jr.Decoder()
	var (
		matchedMask uint64
		count       int
	)
	for {
		kind := dec.PeekKind()
		if kind == ']' {
			if _, err := dec.ReadToken(); err != nil {
				return false
			}
			return count == len(expected) && bits.OnesCount64(matchedMask) == len(expected)
		}
		if kind != '"' {
			return false
		}
		name, ok := f.jr.ReadStringBytes(&f.valScratch)
		if !ok {
			return false
		}
		nameStr := common.UnsafeBytesToString(name)
		var matchedIdx int
		if count < len(expected) && nameStr == expected[count] {
			matchedIdx = count
		} else {
			matchedIdx = slices.Index(expected, nameStr)
		}
		if matchedIdx < 0 {
			return false
		}
		matchedMask |= 1 << matchedIdx
		count++
	}
}

func (f *canalFastDecoder) matchesMySQLTypes(
	mysqlTypeRaw []byte,
	layout *canalLayout,
	eventType canal.EventType,
	epoch uint32,
) bool {
	if len(mysqlTypeRaw) == 0 || mysqlTypeRaw[0] == 'n' {
		return false
	}
	f.jr.Reset(mysqlTypeRaw)
	if !f.jr.ExpectKind('{') {
		return false
	}
	dec := f.jr.Decoder()
	count := 0
	for {
		kind := dec.PeekKind()
		if kind == '}' {
			if _, err := dec.ReadToken(); err != nil {
				return false
			}
			return eventType == canal.EventType_DELETE || count == len(layout.mysqlTypes)
		}
		if kind != '"' {
			return false
		}
		colName, ok := f.jr.ReadStringBytes(&f.keyScratch)
		if !ok {
			return false
		}
		idx, found := layout.colMap[common.UnsafeBytesToString(colName)]
		if !found || f.typeStamp[idx] == epoch {
			return false
		}
		valType, ok := f.jr.ReadStringBytes(&f.valScratch)
		if !ok || common.UnsafeBytesToString(valType) != layout.mysqlTypes[idx] {
			return false
		}
		f.typeStamp[idx] = epoch
		count++
	}
}

func (f *canalFastDecoder) parseRowArray(
	arrRaw []byte,
	layout *canalLayout,
	dstCols []fastCanalCol,
	dstStamp []uint32,
	epoch uint32,
) bool {
	f.jr.Reset(arrRaw)
	if !f.jr.ExpectKind('[') {
		return false
	}
	dec := f.jr.Decoder()
	if dec.PeekKind() != '{' {
		return false
	}
	if _, err := dec.ReadToken(); err != nil {
		return false
	}

	for {
		kind := dec.PeekKind()
		if kind == '}' {
			if _, err := dec.ReadToken(); err != nil {
				return false
			}
			break
		}
		if kind != '"' {
			return false
		}
		colName, ok := f.jr.ReadStringBytes(&f.keyScratch)
		if !ok {
			return false
		}
		idx, found := layout.colMap[common.UnsafeBytesToString(colName)]
		if !found || dstStamp[idx] == epoch {
			return false
		}

		rawVal, err := dec.ReadValue()
		if err != nil || len(rawVal) == 0 {
			return false
		}
		switch rawVal[0] {
		case 'n':
			dstCols[idx] = fastCanalCol{isNull: true}
		case '"':
			var off, length uint32
			var sOK bool
			f.arena, off, length, sOK = common.AppendUnquotedJSONString(f.arena, rawVal)
			if !sOK {
				return false
			}
			dstCols[idx] = fastCanalCol{off: off, length: length}
		default:
			return false
		}
		dstStamp[idx] = epoch
	}

	return f.jr.ExpectKind(']')
}

func (f *canalFastDecoder) buildDMLEvent() *commonEvent.DMLEvent {
	defer f.trimScratch()

	tableInfo := f.pendingTableInfo
	epoch := f.pendingEpoch
	rowCap := 1
	if f.pendingEventType == canal.EventType_UPDATE {
		rowCap = 2
	}
	chk, release := common.NewRowsChunk(tableInfo.GetFieldSlice(), rowCap)
	columns := tableInfo.GetColumns()

	appendCol := func(idx int, fc *fastCanalCol, col *timodel.ColumnInfo) {
		if fc.isNull {
			chk.AppendNull(idx)
			return
		}
		raw := f.arena[fc.off : fc.off+fc.length]
		if !f.appendCanalCol(chk, idx, col.FieldType, raw) {
			release()
			log.Panic("invalid canal-json column value",
				zap.String("column", col.Name.O),
				zap.String("rawValue", util.RedactValue(common.UnsafeBytesToString(raw))))
		}
	}

	var rowTypes []commonType.RowType
	switch f.pendingEventType {
	case canal.EventType_DELETE:
		for idx, col := range columns {
			if f.dataStamp[idx] != epoch {
				chk.AppendNull(idx)
				continue
			}
			appendCol(idx, &f.dataCols[idx], col)
		}
		rowTypes = common.RowTypesDelete[:1:1]
	case canal.EventType_INSERT:
		for idx, col := range columns {
			if f.dataStamp[idx] != epoch {
				chk.AppendNull(idx)
				continue
			}
			appendCol(idx, &f.dataCols[idx], col)
		}
		rowTypes = common.RowTypesInsert[:1:1]
	case canal.EventType_UPDATE:
		for idx, col := range columns {
			switch {
			case f.pendingHasOld && f.oldStamp[idx] == epoch:
				appendCol(idx, &f.oldCols[idx], col)
			case f.dataStamp[idx] == epoch:
				appendCol(idx, &f.dataCols[idx], col)
			default:
				chk.AppendNull(idx)
			}
		}
		for idx, col := range columns {
			if f.dataStamp[idx] != epoch {
				chk.AppendNull(idx)
				continue
			}
			appendCol(idx, &f.dataCols[idx], col)
		}
		rowTypes = common.RowTypesUpdate[:2:2]
	default:
		release()
		log.Panic("unknown event type for the DML event", zap.Any("eventType", f.pendingEventType))
	}

	dml := &commonEvent.DMLEvent{
		TableInfo:       tableInfo,
		PhysicalTableID: tableInfo.TableName.TableID,
		StartTs:         f.pendingCommitTs,
		CommitTs:        f.pendingCommitTs,
		Length:          1,
		Rows:            chk,
		RowTypes:        rowTypes,
	}
	dml.SetRowsReleaseFunc(release)
	return dml
}

func (f *canalFastDecoder) appendCanalCol(chk *chunk.Chunk, idx int, ft types.FieldType, raw []byte) bool {
	if mysql.HasBinaryFlag(ft.GetFlag()) {
		decoded, ok := f.appendISO88591(raw)
		if !ok {
			return false
		}
		chk.AppendBytes(idx, decoded)
		return true
	}

	switch ft.GetType() {
	case mysql.TypeVarString, mysql.TypeVarchar, mysql.TypeString,
		mysql.TypeBlob, mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob:
		chk.AppendBytes(idx, raw)
		return true
	default:
		return common.AppendFastScalar(chk, idx, ft, raw, ft.GetDecimal(), (ft.GetFlen()+7)>>3)
	}
}

func (f *canalFastDecoder) appendISO88591(raw []byte) ([]byte, bool) {
	firstNonASCII := -1
	for i, b := range raw {
		if b >= utf8.RuneSelf {
			firstNonASCII = i
			break
		}
	}
	if firstNonASCII < 0 {
		return raw, true
	}

	dst := append(f.decodeBuf[:0], raw[:firstNonASCII]...)
	for i := firstNonASCII; i < len(raw); {
		if raw[i] < utf8.RuneSelf {
			dst = append(dst, raw[i])
			i++
			continue
		}
		r, size := utf8.DecodeRune(raw[i:])
		if r == utf8.RuneError && size == 1 || r > 0xff {
			return nil, false
		}
		dst = append(dst, byte(r))
		i += size
	}
	if cap(dst) <= common.MaxFastDecodeScratchBytes {
		f.decodeBuf = dst[:0]
	}
	return dst, true
}
