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

package open

import (
	"bytes"
	"encoding/base64"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"

	commonType "github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	tiTypes "github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

type fastValKind uint8

const (
	valNull fastValKind = iota
	valNumberRaw
	valStringRaw
	valStringArena
)

type fastCol struct {
	// off and length locate the unquoted value bytes inside input data or fastRowDecoder.arena.
	off    uint32
	length uint32
	// kind classifies the parsed JSON scalar token and backing slice.
	kind fastValKind
}

type rowGroupMask uint8

const (
	rowGroupUpd rowGroupMask = 1 << iota
	rowGroupPre
	rowGroupDel
)

const (
	keyFieldTs uint8 = 1 << iota
	keyFieldScm
	keyFieldTbl
	keyFieldRid
	keyFieldPtn
	keyFieldType
	keyFieldOhk
	keyFieldCcl
)

type fastRowDecoder struct {
	jr common.FastJSONReader

	// epoch increments per decoded row so per-column stamp arrays avoid full slice clears.
	epoch uint32
	// updCols holds parsed current/updated column descriptors for the active row.
	updCols []fastCol
	// preCols holds parsed previous column descriptors for UPDATE rows.
	preCols []fastCol
	// delCols holds parsed deleted column descriptors for DELETE rows.
	delCols []fastCol
	// updStamp records epoch when the corresponding updCols slot is populated.
	updStamp []uint32
	// preStamp records epoch when the corresponding preCols slot is populated.
	preStamp []uint32
	// delStamp records epoch when the corresponding delCols slot is populated.
	delStamp []uint32

	// arena stores decoded column bytes contiguously so fastCol remains pointer-free.
	arena []byte
	// keyScratch reuses unescaped key/field name buffers across rows.
	keyScratch []byte
	// decodeBuf is a reusable scratch buffer for base64 BLOB decoding and binary string unquoting.
	decodeBuf []byte

	// lastSchema caches the last schema name string to avoid repeated short-string copies across keys.
	lastSchema string
	// lastTable caches the last table name string to avoid repeated short-string copies across keys.
	lastTable string
}

func assignCachedString(raw []byte, cached *string) string {
	if cached != nil && len(raw) == len(*cached) && common.UnsafeBytesToString(raw) == *cached {
		return *cached
	}
	s := string(raw)
	if cached != nil {
		*cached = s
	}
	return s
}

func (f *fastRowDecoder) trimScratch() {
	f.jr.Clear()
	f.arena = common.ResetScratch(f.arena)
	f.keyScratch = common.ResetScratch(f.keyScratch)
	f.decodeBuf = common.ResetScratch(f.decodeBuf)
}

// decodeMessageKey decodes a JSON open-protocol key into dst without reflection,
// falling back to encoding/json on unexpected payloads.
func (f *fastRowDecoder) decodeMessageKey(data []byte, dst *messageKey, ptnBuf *int64) {
	if !f.tryDecodeMessageKey(data, dst, ptnBuf) {
		*dst = messageKey{}
		dst.Decode(data)
	}
}

func (f *fastRowDecoder) tryDecodeMessageKey(b []byte, dst *messageKey, ptnBuf *int64) bool {
	f.jr.Reset(b)
	defer f.jr.Clear()
	if !f.jr.ExpectKind('{') {
		return false
	}

	dec := f.jr.Decoder()
	var seen uint8
	for {
		kind := dec.PeekKind()
		if kind == '}' {
			if _, err := dec.ReadToken(); err != nil {
				return false
			}
			_, err := dec.ReadToken()
			return errors.Is(err, io.EOF)
		}
		if kind != '"' {
			return false
		}
		field, ok := f.jr.ReadStringBytes(&f.keyScratch)
		if !ok {
			return false
		}

		switch common.UnsafeBytesToString(field) {
		case "ts":
			if seen&keyFieldTs != 0 {
				return false
			}
			seen |= keyFieldTs
			v, ok := f.jr.ReadUint64()
			if !ok {
				return false
			}
			dst.Ts = v
		case "scm":
			if seen&keyFieldScm != 0 {
				return false
			}
			seen |= keyFieldScm
			s, ok := f.jr.ReadStringBytes(&f.keyScratch)
			if !ok {
				return false
			}
			dst.Schema = assignCachedString(s, &f.lastSchema)
		case "tbl":
			if seen&keyFieldTbl != 0 {
				return false
			}
			seen |= keyFieldTbl
			s, ok := f.jr.ReadStringBytes(&f.keyScratch)
			if !ok {
				return false
			}
			dst.Table = assignCachedString(s, &f.lastTable)
		case "rid":
			if seen&keyFieldRid != 0 {
				return false
			}
			seen |= keyFieldRid
			v, ok := f.jr.ReadInt64()
			if !ok {
				return false
			}
			dst.RowID = v
		case "ptn":
			if seen&keyFieldPtn != 0 {
				return false
			}
			seen |= keyFieldPtn
			if dec.PeekKind() == 'n' {
				if _, err := dec.ReadToken(); err != nil {
					return false
				}
				dst.Partition = nil
				break
			}
			v, ok := f.jr.ReadInt64()
			if !ok {
				return false
			}
			*ptnBuf = v
			dst.Partition = ptnBuf
		case "t":
			if seen&keyFieldType != 0 {
				return false
			}
			seen |= keyFieldType
			v, ok := f.jr.ReadInt64()
			if !ok {
				return false
			}
			dst.Type = common.MessageType(v)
		case "ohk":
			if seen&keyFieldOhk != 0 {
				return false
			}
			seen |= keyFieldOhk
			v, ok := f.jr.ReadBool()
			if !ok {
				return false
			}
			dst.OnlyHandleKey = v
		case "ccl":
			if seen&keyFieldCcl != 0 {
				return false
			}
			seen |= keyFieldCcl
			s, ok := f.jr.ReadStringBytes(&f.keyScratch)
			if !ok {
				return false
			}
			dst.ClaimCheckLocation = string(s)
		default:
			return false
		}
	}
}

type openColLayout struct {
	colType byte
	flag    uint64
}

type openLayout struct {
	colMap map[string]int
	cols   []openColLayout
}

func normalizeOpenFlag(flag uint64) uint64 {
	var normalized uint64
	isComposite := flag&multipleKeyFlag != 0
	if isPrimary(flag) || (isHandle(flag) && !isComposite) {
		normalized |= primaryKeyFlag | uniqueKeyFlag
	} else {
		if isNullable(flag) {
			normalized |= nullableFlag
		}
		if isUnique(flag) && !isComposite {
			normalized |= uniqueKeyFlag
		}
	}
	normalized |= flag & (unsignedFlag | binaryFlag | generatedColumnFlag)
	return normalized
}

func buildOpenLayout(info *commonType.TableInfo, rawColumns map[string]column) *openLayout {
	columns := info.GetColumns()
	colMap := make(map[string]int, len(columns))
	cols := make([]openColLayout, len(columns))
	for idx, col := range columns {
		name := col.Name.O
		colMap[name] = idx
		raw := rawColumns[name]
		cols[idx] = openColLayout{
			colType: raw.Type,
			flag:    normalizeOpenFlag(raw.Flag),
		}
	}
	return &openLayout{
		colMap: colMap,
		cols:   cols,
	}
}

func (l *openLayout) matchesCols(rawColumns map[string]column) bool {
	for name, col := range rawColumns {
		idx, ok := l.colMap[name]
		if !ok {
			return false
		}
		expected := l.cols[idx]
		if expected.colType != col.Type || expected.flag != normalizeOpenFlag(col.Flag) {
			return false
		}
	}
	return true
}

func (l *openLayout) matchesRow(value *messageRow) bool {
	if value.Update != nil {
		return len(value.Update) == len(l.cols) && l.matchesCols(value.Update) && l.matchesCols(value.PreColumns)
	}
	if value.Delete != nil {
		return l.matchesCols(value.Delete)
	}
	return false
}

func (f *fastRowDecoder) ensureCols(n int) uint32 {
	if cap(f.updCols) < n {
		f.updCols = make([]fastCol, n)
		f.preCols = make([]fastCol, n)
		f.delCols = make([]fastCol, n)
		f.updStamp = make([]uint32, n)
		f.preStamp = make([]uint32, n)
		f.delStamp = make([]uint32, n)
	}
	f.updCols = f.updCols[:n]
	f.preCols = f.preCols[:n]
	f.delCols = f.delCols[:n]
	f.updStamp = f.updStamp[:n]
	f.preStamp = f.preStamp[:n]
	f.delStamp = f.delStamp[:n]

	f.epoch++
	if f.epoch == 0 {
		clear(f.updStamp[:cap(f.updStamp)])
		clear(f.preStamp[:cap(f.preStamp)])
		clear(f.delStamp[:cap(f.delStamp)])
		f.epoch = 1
	}

	return f.epoch
}

func (f *fastRowDecoder) parseRowEnvelope(
	data []byte,
	columns []*timodel.ColumnInfo,
	layout *openLayout,
	epoch uint32,
) (has rowGroupMask, ok bool) {
	f.jr.Reset(data)
	if !f.jr.ExpectKind('{') {
		return 0, false
	}

	dec := f.jr.Decoder()
	var seen rowGroupMask
	for {
		kind := dec.PeekKind()
		if kind == '}' {
			if _, err := dec.ReadToken(); err != nil {
				return 0, false
			}
			_, err := dec.ReadToken()
			return has, errors.Is(err, io.EOF) && seen != 0
		}
		if kind != '"' {
			return 0, false
		}
		outerKey, ok := f.jr.ReadStringBytes(&f.keyScratch)
		if !ok {
			return 0, false
		}

		var (
			dstCols  []fastCol
			dstStamp []uint32
			bit      rowGroupMask
		)
		switch common.UnsafeBytesToString(outerKey) {
		case "u":
			dstCols, dstStamp, bit = f.updCols, f.updStamp, rowGroupUpd
		case "p":
			dstCols, dstStamp, bit = f.preCols, f.preStamp, rowGroupPre
		case "d":
			dstCols, dstStamp, bit = f.delCols, f.delStamp, rowGroupDel
		default:
			return 0, false
		}
		if seen&bit != 0 {
			return 0, false
		}
		seen |= bit

		if dec.PeekKind() == 'n' {
			if _, err := dec.ReadToken(); err != nil {
				return 0, false
			}
			continue
		}
		count, parsed := f.parseColMap(data, columns, layout, dstCols, dstStamp, epoch)
		if !parsed {
			return 0, false
		}
		if count > 0 {
			if bit == rowGroupUpd && count != len(columns) {
				return 0, false
			}
			has |= bit
		}
	}
}

func (f *fastRowDecoder) appendUpdatePreRow(
	chk *chunk.Chunk,
	columns []*timodel.ColumnInfo,
	layout *openLayout,
	data []byte,
	epoch uint32,
) bool {
	for idx, col := range columns {
		var fc *fastCol
		switch epoch {
		case f.preStamp[idx]:
			fc = &f.preCols[idx]
		case f.updStamp[idx]:
			fc = &f.updCols[idx]
		default:
			chk.AppendNull(idx)
			continue
		}
		if !f.appendFastCol(idx, fc, layout.cols[idx], &col.FieldType, data, chk) {
			return false
		}
	}
	return true
}

func (f *fastRowDecoder) decodeDMLEvent(
	key *messageKey,
	data []byte,
	tableInfo *commonType.TableInfo,
	layout *openLayout,
) (*commonEvent.DMLEvent, bool) {
	columns := tableInfo.GetColumns()
	if layout == nil || len(layout.cols) != len(columns) {
		return nil, false
	}
	epoch := f.ensureCols(len(columns))
	f.arena = f.arena[:0]
	defer f.trimScratch()

	has, parsed := f.parseRowEnvelope(data, columns, layout, epoch)
	if !parsed || has&(rowGroupDel|rowGroupUpd) == 0 {
		return nil, false
	}

	rowCap := 1
	if has&(rowGroupDel|rowGroupUpd|rowGroupPre) == (rowGroupUpd | rowGroupPre) {
		rowCap = 2
	}
	fields := tableInfo.GetFieldSlice()
	chk := common.NewPooledRowsChunk(fields, rowCap)
	appendRow := func(cols []fastCol, stamp []uint32) bool {
		for idx, col := range columns {
			if stamp[idx] != epoch {
				chk.AppendNull(idx)
				continue
			}
			if !f.appendFastCol(idx, &cols[idx], layout.cols[idx], &col.FieldType, data, chk) {
				return false
			}
		}
		return true
	}

	var rowTypes []commonType.RowType
	switch {
	case has&rowGroupDel != 0:
		if !appendRow(f.delCols, f.delStamp) {
			common.ReleasePooledRowsChunk(chk, fields, rowCap)
			return nil, false
		}
		rowTypes = common.RowTypesDelete[:1:1]
	case has&rowGroupPre != 0:
		// Append old row first (inheriting unchanged columns from updCols), then new row.
		if !f.appendUpdatePreRow(chk, columns, layout, data, epoch) || !appendRow(f.updCols, f.updStamp) {
			common.ReleasePooledRowsChunk(chk, fields, rowCap)
			return nil, false
		}
		rowTypes = common.RowTypesUpdate[:2:2]
	default:
		if !appendRow(f.updCols, f.updStamp) {
			common.ReleasePooledRowsChunk(chk, fields, rowCap)
			return nil, false
		}
		rowTypes = common.RowTypesInsert[:1:1]
	}

	return &commonEvent.DMLEvent{
		TableInfo:       tableInfo,
		PhysicalTableID: tableInfo.TableName.TableID,
		StartTs:         key.Ts,
		CommitTs:        key.Ts,
		Length:          1,
		Rows:            chk,
		RowTypes:        rowTypes,
	}, true
}

func (f *fastRowDecoder) parseColMap(
	data []byte,
	columns []*timodel.ColumnInfo,
	layout *openLayout,
	dstCols []fastCol,
	dstStamp []uint32,
	epoch uint32,
) (int, bool) {
	if !f.jr.ExpectKind('{') {
		return 0, false
	}
	dec := f.jr.Decoder()
	hintIdx := 0
	count := 0
	for {
		kind := dec.PeekKind()
		if kind == '}' {
			if _, err := dec.ReadToken(); err != nil {
				return 0, false
			}
			return count, true
		}
		if kind != '"' {
			return 0, false
		}
		colName, ok := f.jr.ReadStringBytes(&f.keyScratch)
		if !ok {
			return 0, false
		}

		idx := -1
		if hintIdx < len(columns) && common.UnsafeBytesToString(colName) == columns[hintIdx].Name.O {
			idx = hintIdx
			hintIdx++
		}
		if idx < 0 {
			var found bool
			idx, found = layout.colMap[common.UnsafeBytesToString(colName)]
			if !found {
				return 0, false
			}
			hintIdx = idx + 1
		}

		var fc fastCol
		colType, colFlag, parsed := f.parseColObject(data, &fc)
		if !parsed {
			return 0, false
		}
		expected := layout.cols[idx]
		if colType != expected.colType || normalizeOpenFlag(colFlag) != expected.flag || dstStamp[idx] == epoch {
			return 0, false
		}
		dstCols[idx] = fc
		dstStamp[idx] = epoch
		count++
	}
}

func (f *fastRowDecoder) parseColObject(data []byte, fc *fastCol) (colType byte, colFlag uint64, ok bool) {
	if !f.jr.ExpectKind('{') {
		return 0, 0, false
	}
	dec := f.jr.Decoder()
	var seenFields uint8
	for {
		kind := dec.PeekKind()
		if kind == '}' {
			_, err := dec.ReadToken()
			return colType, colFlag, err == nil
		}
		if kind != '"' {
			return 0, 0, false
		}
		field, fOK := f.jr.ReadStringBytes(&f.keyScratch)
		if !fOK || len(field) != 1 {
			return 0, 0, false
		}

		switch field[0] {
		case 't':
			if seenFields&1 != 0 {
				return 0, 0, false
			}
			seenFields |= 1
			v, vOK := f.jr.ReadUint64()
			if !vOK || v > 0xff {
				return 0, 0, false
			}
			colType = byte(v)
		case 'f':
			if seenFields&2 != 0 {
				return 0, 0, false
			}
			seenFields |= 2
			v, vOK := f.jr.ReadUint64()
			if !vOK {
				return 0, 0, false
			}
			colFlag = v
		case 'h':
			if seenFields&4 != 0 {
				return 0, 0, false
			}
			seenFields |= 4
			raw, err := dec.ReadValue()
			if err != nil || len(raw) == 0 || (raw[0] != 'n' && raw[0] != 't' && raw[0] != 'f') {
				return 0, 0, false
			}
		case 'v':
			if seenFields&8 != 0 {
				return 0, 0, false
			}
			seenFields |= 8
			raw, err := dec.ReadValue()
			if err != nil || len(raw) == 0 {
				return 0, 0, false
			}
			switch raw[0] {
			case 'n':
				fc.kind = valNull
			case '"':
				if len(raw) < 2 {
					return 0, 0, false
				}
				if bytes.IndexByte(raw, '\\') < 0 {
					end := int(dec.InputOffset())
					start := end - len(raw)
					if start < 0 || end > len(data) {
						return 0, 0, false
					}
					fc.off = uint32(start + 1)
					fc.length = uint32(len(raw) - 2)
					fc.kind = valStringRaw
					break
				}
				var sOK bool
				f.arena, fc.off, fc.length, sOK = common.AppendUnquotedJSONString(f.arena, raw)
				if !sOK {
					return 0, 0, false
				}
				fc.kind = valStringArena
			case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
				end := int(dec.InputOffset())
				start := end - len(raw)
				if start < 0 || end > len(data) {
					return 0, 0, false
				}
				fc.off = uint32(start)
				fc.length = uint32(len(raw))
				fc.kind = valNumberRaw
			default:
				return 0, 0, false
			}
		default:
			return 0, 0, false
		}
	}
}

func unquoteBinaryToBuf(dst, raw []byte) ([]byte, bool) {
	dst = dst[:0]
	s := common.UnsafeBytesToString(raw)
	for len(s) > 0 {
		if i := strings.IndexAny(s, "\\\"\n"); i < 0 {
			dst = append(dst, s...)
			return dst, true
		} else if i > 0 {
			if s[i] != '\\' {
				return nil, false
			}
			dst = append(dst, s[:i]...)
			s = s[i:]
		} else if s[0] != '\\' {
			return nil, false
		}
		c, multibyte, tail, err := strconv.UnquoteChar(s, '"')
		if err != nil {
			return nil, false
		}
		if multibyte {
			dst = utf8.AppendRune(dst, c)
		} else {
			dst = append(dst, byte(c))
		}
		s = tail
	}
	return dst, true
}

func (f *fastRowDecoder) appendFastCol(
	idx int,
	fc *fastCol,
	expected openColLayout,
	ft *types.FieldType,
	data []byte,
	chk *chunk.Chunk,
) bool {
	if fc.kind == valNull {
		chk.AppendNull(idx)
		return true
	}
	if expected.colType != ft.GetType() {
		return false
	}

	var raw []byte
	switch fc.kind {
	case valStringRaw, valNumberRaw:
		raw = data[fc.off : fc.off+fc.length]
	case valStringArena:
		raw = f.arena[fc.off : fc.off+fc.length]
	}

	switch expected.colType {
	case mysql.TypeString, mysql.TypeVarString, mysql.TypeVarchar:
		if fc.kind < valStringRaw {
			return false
		}
		if !isBinary(expected.flag) || bytes.IndexByte(raw, '\\') < 0 {
			chk.AppendBytes(idx, raw)
			return true
		}
		decoded, ok := unquoteBinaryToBuf(f.decodeBuf, raw)
		if !ok {
			return false
		}
		f.decodeBuf = common.ResetScratch(decoded)
		chk.AppendBytes(idx, decoded)
		return true

	case mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob, mysql.TypeBlob:
		if fc.kind < valStringRaw {
			return false
		}
		decoded, err := base64.StdEncoding.AppendDecode(f.decodeBuf[:0], raw)
		if err != nil {
			return false
		}
		f.decodeBuf = common.ResetScratch(decoded)
		chk.AppendBytes(idx, decoded)
		return true

	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeLong, mysql.TypeLonglong, mysql.TypeInt24:
		if fc.kind != valNumberRaw || isUnsigned(expected.flag) != mysql.HasUnsignedFlag(ft.GetFlag()) {
			return false
		}
	case mysql.TypeFloat, mysql.TypeDouble, mysql.TypeYear, mysql.TypeBit, mysql.TypeEnum, mysql.TypeSet:
		if fc.kind != valNumberRaw {
			return false
		}
	case mysql.TypeDate, mysql.TypeDatetime, mysql.TypeTimestamp, mysql.TypeDuration,
		mysql.TypeJSON, mysql.TypeNewDecimal, mysql.TypeTiDBVectorFloat32:
		if fc.kind < valStringRaw {
			return false
		}
	default:
		return false
	}
	return common.AppendFastScalar(chk, idx, ft, raw, tiTypes.MaxFsp, -1)
}
