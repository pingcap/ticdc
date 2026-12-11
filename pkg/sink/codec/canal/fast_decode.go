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
	"bytes"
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
	"golang.org/x/text/encoding/charmap"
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
	stamp  uint32
	isNull bool
}

type canalFastDecoder struct {
	jr common.FastJSONReader

	epoch    uint32
	dataCols []fastCanalCol
	oldCols  []fastCanalCol

	arena         []byte
	keyScratch    []byte
	valScratch    []byte
	schemaScratch []byte
	tableScratch  []byte
	decodeBuf     []byte

	lastLayout         *canalLayout
	lastPKBuf          []byte
	lastPKValid        bool
	lastMySQLTypeBuf   []byte
	lastMySQLTypeValid bool
	lastMySQLTypeFull  bool

	pendingTableInfo *commonType.TableInfo
	pendingCommitTs  uint64
	pendingEventType canal.EventType
	pendingEpoch     uint32
	pendingHasOld    bool
}

func (f *canalFastDecoder) trimScratch() {
	f.jr.Clear()
	f.pendingTableInfo = nil
	f.arena = common.ResetScratch(f.arena)
	f.keyScratch = common.ResetScratch(f.keyScratch)
	f.valScratch = common.ResetScratch(f.valScratch)
	f.schemaScratch = common.ResetScratch(f.schemaScratch)
	f.tableScratch = common.ResetScratch(f.tableScratch)
	f.decodeBuf = common.ResetScratch(f.decodeBuf)
}

func (f *canalFastDecoder) ensureCols(n int) uint32 {
	if cap(f.dataCols) < n {
		f.dataCols = make([]fastCanalCol, n)
		f.oldCols = make([]fastCanalCol, n)
	}
	f.dataCols = f.dataCols[:n]
	f.oldCols = f.oldCols[:n]

	f.epoch++
	if f.epoch == 0 {
		clear(f.dataCols[:cap(f.dataCols)])
		clear(f.oldCols[:cap(f.oldCols)])
		f.epoch = 1
	}
	return f.epoch
}

func (f *canalFastDecoder) parseMessage(
	raw []byte,
	enableTiDBExtension bool,
	lookup func(schema, table string, commitTs uint64) (*commonType.TableInfo, *canalLayout),
) (consumed int, ok bool) {
	defer func() {
		f.jr.Clear()
		if !ok {
			f.trimScratch()
		}
	}()
	f.pendingTableInfo = nil

	f.jr.Reset(raw)
	if !f.jr.ExpectKind('{') {
		return 0, false
	}

	dec := f.jr.Decoder()
	var (
		seen         uint16
		schemaBytes  []byte
		tableBytes   []byte
		commitTs     uint64
		eventType    canal.EventType
		isDDL        bool
		bailAfterTop bool
		pkNamesRaw   []byte
		mysqlTypeRaw []byte
		dataRaw      []byte
		oldRaw       []byte
	)
	mark := func(bit uint16) bool {
		if seen&bit != 0 {
			return false
		}
		seen |= bit
		return true
	}

	for {
		field, hasMore, fOK := f.jr.NextObjectKey(&f.keyScratch)
		if !fOK {
			return 0, false
		}
		if !hasMore {
			break
		}

		switch common.UnsafeBytesToString(field) {
		case "database":
			s, sOK := f.jr.ReadStringBytes(&f.schemaScratch)
			if !mark(1<<0) || !sOK {
				return 0, false
			}
			schemaBytes = s
		case "table":
			s, sOK := f.jr.ReadStringBytes(&f.tableScratch)
			if !mark(1<<1) || !sOK {
				return 0, false
			}
			tableBytes = s
		case "pkNames":
			var pkOK bool
			pkNamesRaw, pkOK = f.jr.ReadRawSlice(raw)
			if !mark(1<<2) || !pkOK {
				return 0, false
			}
		case "isDdl":
			v, vOK := f.jr.ReadBool()
			if !mark(1<<3) || !vOK {
				return 0, false
			}
			isDDL = v
		case "type":
			tp, ok := f.jr.ReadStringBytes(&f.valScratch)
			if !mark(1<<4) || !ok {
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
			var ok bool
			mysqlTypeRaw, ok = f.jr.ReadRawSlice(raw)
			if !mark(1<<5) || !ok {
				return 0, false
			}
		case "data":
			var ok bool
			dataRaw, ok = f.jr.ReadRawSlice(raw)
			if !mark(1<<6) || !ok {
				return 0, false
			}
		case "old":
			var ok bool
			oldRaw, ok = f.jr.ReadRawSlice(raw)
			if !mark(1<<7) || !ok {
				return 0, false
			}
		case "_tidb":
			if !mark(1 << 8) {
				return 0, false
			}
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

	topConsumed := int(dec.InputOffset())
	if isDDL || bailAfterTop || eventType == 0 || len(dataRaw) == 0 || dataRaw[0] != '[' {
		return topConsumed, false
	}
	if enableTiDBExtension && seen&(1<<8) == 0 {
		return topConsumed, false
	}
	if eventType != canal.EventType_UPDATE && len(oldRaw) > 0 && oldRaw[0] != 'n' {
		return topConsumed, false
	}

	tableInfo, layout := lookup(common.UnsafeBytesToString(schemaBytes), common.UnsafeBytesToString(tableBytes), commitTs)
	if tableInfo == nil || layout == nil {
		return topConsumed, false
	}
	columns := tableInfo.GetColumns()
	if len(columns) == 0 || len(layout.mysqlTypes) != len(columns) {
		return topConsumed, false
	}

	if f.lastLayout != layout {
		f.lastLayout = layout
		f.lastPKValid = false
		f.lastMySQLTypeValid = false
		f.lastMySQLTypeFull = false
	}

	epoch := f.ensureCols(len(columns))
	f.arena = f.arena[:0]

	if !f.lastPKValid || !bytes.Equal(pkNamesRaw, f.lastPKBuf) {
		if !f.matchesPKNames(pkNamesRaw, layout.pkNames) {
			return topConsumed, false
		}
		if len(pkNamesRaw) <= common.MaxFastDecodeScratchBytes {
			f.lastPKBuf = append(f.lastPKBuf[:0], pkNamesRaw...)
			f.lastPKValid = true
		} else {
			f.lastPKValid = false
		}
	}

	if !f.lastMySQLTypeValid || !bytes.Equal(mysqlTypeRaw, f.lastMySQLTypeBuf) || (!f.lastMySQLTypeFull && eventType != canal.EventType_DELETE) {
		matchedCount, typeOK := f.matchesMySQLTypes(mysqlTypeRaw, columns, layout, eventType)
		if !typeOK {
			return topConsumed, false
		}
		if len(mysqlTypeRaw) <= common.MaxFastDecodeScratchBytes {
			f.lastMySQLTypeBuf = append(f.lastMySQLTypeBuf[:0], mysqlTypeRaw...)
			f.lastMySQLTypeValid = true
			f.lastMySQLTypeFull = matchedCount == len(layout.mysqlTypes)
		} else {
			f.lastMySQLTypeValid = false
			f.lastMySQLTypeFull = false
		}
	}

	if !f.parseRowArray(dataRaw, columns, layout, f.dataCols, epoch) {
		return topConsumed, false
	}

	hasOld := false
	if eventType == canal.EventType_UPDATE && len(oldRaw) > 0 && oldRaw[0] != 'n' {
		if !f.parseRowArray(oldRaw, columns, layout, f.oldCols, epoch) {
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
	mark := func(bit uint8) bool {
		if seen&bit != 0 {
			return false
		}
		seen |= bit
		return true
	}
	for {
		field, hasMore, fOK := f.jr.NextObjectKey(&f.keyScratch)
		if !fOK {
			return 0, false, false
		}
		if !hasMore {
			return commitTs, bail, true
		}
		switch common.UnsafeBytesToString(field) {
		case "commitTs":
			v, vOK := f.jr.ReadUint64()
			if !mark(1<<0) || !vOK {
				return 0, false, false
			}
			commitTs = v
		case "watermarkTs":
			v, vOK := f.jr.ReadUint64()
			if !mark(1<<1) || !vOK {
				return 0, false, false
			}
			if v != 0 {
				bail = true
			}
		case "onlyHandleKey":
			v, vOK := f.jr.ReadBool()
			if !mark(1<<2) || !vOK {
				return 0, false, false
			}
			if v {
				bail = true
			}
		case "claimCheckLocation":
			s, sOK := f.jr.ReadStringBytes(&f.valScratch)
			if !mark(1<<3) || !sOK {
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
	columns []*timodel.ColumnInfo,
	layout *canalLayout,
	eventType canal.EventType,
) (int, bool) {
	if len(mysqlTypeRaw) == 0 || mysqlTypeRaw[0] == 'n' {
		return 0, false
	}
	f.jr.Reset(mysqlTypeRaw)
	if !f.jr.ExpectKind('{') {
		return 0, false
	}
	hintIdx := 0
	count := 0
	var (
		seenMask  uint64
		seenExtra map[int]struct{}
	)
	for {
		colName, hasMore, ok := f.jr.NextObjectKey(&f.keyScratch)
		if !ok {
			return 0, false
		}
		if !hasMore {
			return count, eventType == canal.EventType_DELETE || count == len(layout.mysqlTypes)
		}
		idx, found := common.LookupFastColIndex(colName, columns, layout.colMap, &hintIdx)
		if !found {
			return 0, false
		}
		if idx < 64 {
			bit := uint64(1) << idx
			if seenMask&bit != 0 {
				return 0, false
			}
			seenMask |= bit
		} else {
			if seenExtra == nil {
				seenExtra = make(map[int]struct{})
			}
			if _, dup := seenExtra[idx]; dup {
				return 0, false
			}
			seenExtra[idx] = struct{}{}
		}
		valType, ok := f.jr.ReadStringBytes(&f.valScratch)
		if !ok || common.UnsafeBytesToString(valType) != layout.mysqlTypes[idx] {
			return 0, false
		}
		count++
	}
}

func (f *canalFastDecoder) parseRowArray(
	arrRaw []byte,
	columns []*timodel.ColumnInfo,
	layout *canalLayout,
	dstCols []fastCanalCol,
	epoch uint32,
) bool {
	f.jr.Reset(arrRaw)
	if !f.jr.ExpectKind('[') || !f.jr.ExpectKind('{') {
		return false
	}
	dec := f.jr.Decoder()
	hintIdx := 0

	for {
		colName, hasMore, ok := f.jr.NextObjectKey(&f.keyScratch)
		if !ok {
			return false
		}
		if !hasMore {
			break
		}
		idx, found := common.LookupFastColIndex(colName, columns, layout.colMap, &hintIdx)
		if !found || dstCols[idx].stamp == epoch {
			return false
		}

		rawVal, err := dec.ReadValue()
		if err != nil || len(rawVal) == 0 {
			return false
		}
		switch rawVal[0] {
		case 'n':
			dstCols[idx] = fastCanalCol{stamp: epoch, isNull: true}
		case '"':
			var off, length uint32
			var sOK bool
			f.arena, off, length, sOK = common.AppendUnquotedJSONString(f.arena, rawVal)
			if !sOK {
				return false
			}
			dstCols[idx] = fastCanalCol{off: off, length: length, stamp: epoch}
		default:
			return false
		}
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
	fields := tableInfo.GetFieldSlice()
	chk := common.NewPooledRowsChunk(fields, rowCap)
	columns := tableInfo.GetColumns()

	appendCol := func(idx int, fc *fastCanalCol, col *timodel.ColumnInfo) {
		if fc.isNull {
			chk.AppendNull(idx)
			return
		}
		raw := f.arena[fc.off : fc.off+fc.length]
		if !f.appendCanalCol(chk, idx, &col.FieldType, raw) {
			common.ReleasePooledRowsChunk(chk, fields, rowCap)
			log.Panic("invalid canal-json column value",
				zap.String("column", col.Name.O),
				zap.String("rawValue", util.RedactValue(common.UnsafeBytesToString(raw))))
		}
	}

	var rowTypes []commonType.RowType
	switch f.pendingEventType {
	case canal.EventType_DELETE:
		rowTypes = common.RowTypesDelete[:1:1]
	case canal.EventType_INSERT:
		rowTypes = common.RowTypesInsert[:1:1]
	case canal.EventType_UPDATE:
		for idx, col := range columns {
			switch {
			case f.pendingHasOld && f.oldCols[idx].stamp == epoch:
				appendCol(idx, &f.oldCols[idx], col)
			case f.dataCols[idx].stamp == epoch:
				appendCol(idx, &f.dataCols[idx], col)
			default:
				chk.AppendNull(idx)
			}
		}
		rowTypes = common.RowTypesUpdate[:2:2]
	default:
		common.ReleasePooledRowsChunk(chk, fields, rowCap)
		log.Panic("unknown event type for the DML event", zap.Any("eventType", f.pendingEventType))
	}

	for idx, col := range columns {
		if f.dataCols[idx].stamp != epoch {
			chk.AppendNull(idx)
			continue
		}
		appendCol(idx, &f.dataCols[idx], col)
	}

	return &commonEvent.DMLEvent{
		TableInfo:       tableInfo,
		PhysicalTableID: tableInfo.TableName.TableID,
		StartTs:         f.pendingCommitTs,
		CommitTs:        f.pendingCommitTs,
		Length:          1,
		Rows:            chk,
		RowTypes:        rowTypes,
	}
}

func (f *canalFastDecoder) appendCanalCol(chk *chunk.Chunk, idx int, ft *types.FieldType, raw []byte) bool {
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
	for _, b := range raw {
		if b >= utf8.RuneSelf {
			dst := slices.Grow(f.decodeBuf[:0], len(raw))[:len(raw)]
			nDst, _, err := charmap.ISO8859_1.NewEncoder().Transform(dst, raw, true)
			if err != nil {
				return nil, false
			}
			f.decodeBuf = common.ResetScratch(dst[:nDst])
			return dst[:nDst], true
		}
	}
	return raw, true
}
