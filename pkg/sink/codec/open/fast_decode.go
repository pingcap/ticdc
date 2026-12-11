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
	// stamp marks the row epoch when this slot was populated, avoiding slice clears.
	stamp uint32
	// kind classifies the parsed JSON scalar token and backing slice.
	kind fastValKind
}

type rowGroupMask uint8

const (
	rowGroupUpd rowGroupMask = 1 << iota
	rowGroupPre
	rowGroupDel
)

type fastRowDecoder struct {
	jr common.FastJSONReader

	// epoch increments per decoded row so per-column stamps avoid full slice clears.
	epoch uint32
	// updCols holds parsed current/updated column descriptors for the active row.
	updCols []fastCol
	// preCols holds parsed previous column descriptors for UPDATE rows.
	preCols []fastCol
	// delCols holds parsed deleted column descriptors for DELETE rows.
	delCols []fastCol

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
	if string(raw) != *cached {
		*cached = string(raw)
	}
	return *cached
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
	mark := func(bit uint8) bool {
		if seen&bit != 0 {
			return false
		}
		seen |= bit
		return true
	}
	for {
		field, hasMore, ok := f.jr.NextObjectKey(&f.keyScratch)
		if !ok {
			return false
		}
		if !hasMore {
			_, err := dec.ReadToken()
			return errors.Is(err, io.EOF)
		}

		switch common.UnsafeBytesToString(field) {
		case "ts":
			v, ok := f.jr.ReadUint64()
			if !mark(1<<0) || !ok {
				return false
			}
			dst.Ts = v
		case "scm":
			s, ok := f.jr.ReadStringBytes(&f.keyScratch)
			if !mark(1<<1) || !ok {
				return false
			}
			dst.Schema = assignCachedString(s, &f.lastSchema)
		case "tbl":
			s, ok := f.jr.ReadStringBytes(&f.keyScratch)
			if !mark(1<<2) || !ok {
				return false
			}
			dst.Table = assignCachedString(s, &f.lastTable)
		case "rid":
			v, ok := f.jr.ReadInt64()
			if !mark(1<<3) || !ok {
				return false
			}
			dst.RowID = v
		case "ptn":
			if !mark(1 << 4) {
				return false
			}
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
			v, ok := f.jr.ReadInt64()
			if !mark(1<<5) || !ok {
				return false
			}
			dst.Type = common.MessageType(v)
		case "ohk":
			v, ok := f.jr.ReadBool()
			if !mark(1<<6) || !ok {
				return false
			}
			dst.OnlyHandleKey = v
		case "ccl":
			s, ok := f.jr.ReadStringBytes(&f.keyScratch)
			if !mark(1<<7) || !ok {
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
	}
	f.updCols = f.updCols[:n]
	f.preCols = f.preCols[:n]
	f.delCols = f.delCols[:n]

	f.epoch++
	if f.epoch == 0 {
		clear(f.updCols[:cap(f.updCols)])
		clear(f.preCols[:cap(f.preCols)])
		clear(f.delCols[:cap(f.delCols)])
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
		outerKey, hasMore, ok := f.jr.NextObjectKey(&f.keyScratch)
		if !ok {
			return 0, false
		}
		if !hasMore {
			_, err := dec.ReadToken()
			return has, errors.Is(err, io.EOF) && seen != 0
		}

		var (
			dstCols []fastCol
			bit     rowGroupMask
		)
		switch common.UnsafeBytesToString(outerKey) {
		case "u":
			dstCols, bit = f.updCols, rowGroupUpd
		case "p":
			dstCols, bit = f.preCols, rowGroupPre
		case "d":
			dstCols, bit = f.delCols, rowGroupDel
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
		count, parsed := f.parseColMap(data, columns, layout, dstCols, epoch)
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
	appendRow := func(primary, fallback []fastCol) bool {
		for idx, col := range columns {
			var fc *fastCol
			switch epoch {
			case primary[idx].stamp:
				fc = &primary[idx]
			default:
				if fallback == nil || fallback[idx].stamp != epoch {
					chk.AppendNull(idx)
					continue
				}
				fc = &fallback[idx]
			}
			if !f.appendFastCol(idx, fc, layout.cols[idx], &col.FieldType, data, chk) {
				return false
			}
		}
		return true
	}

	var rowTypes []commonType.RowType
	var ok bool
	switch {
	case has&rowGroupDel != 0:
		ok = appendRow(f.delCols, nil)
		rowTypes = common.RowTypesDelete[:1:1]
	case has&rowGroupPre != 0:
		// Append old row first (inheriting unchanged columns from updCols), then new row.
		ok = appendRow(f.preCols, f.updCols) && appendRow(f.updCols, nil)
		rowTypes = common.RowTypesUpdate[:2:2]
	default:
		ok = appendRow(f.updCols, nil)
		rowTypes = common.RowTypesInsert[:1:1]
	}
	if !ok {
		common.ReleasePooledRowsChunk(chk, fields, rowCap)
		return nil, false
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
	epoch uint32,
) (int, bool) {
	if !f.jr.ExpectKind('{') {
		return 0, false
	}
	hintIdx := 0
	count := 0
	for {
		colName, hasMore, ok := f.jr.NextObjectKey(&f.keyScratch)
		if !ok {
			return 0, false
		}
		if !hasMore {
			return count, true
		}

		idx, found := common.LookupFastColIndex(colName, columns, layout.colMap, &hintIdx)
		if !found {
			return 0, false
		}

		var fc fastCol
		colType, colFlag, parsed := f.parseColObject(data, &fc)
		if !parsed {
			return 0, false
		}
		expected := layout.cols[idx]
		if colType != expected.colType || normalizeOpenFlag(colFlag) != expected.flag || dstCols[idx].stamp == epoch {
			return 0, false
		}
		fc.stamp = epoch
		dstCols[idx] = fc
		count++
	}
}

func (f *fastRowDecoder) parseColObject(data []byte, fc *fastCol) (colType byte, colFlag uint64, ok bool) {
	if !f.jr.ExpectKind('{') {
		return 0, 0, false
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
			return 0, 0, false
		}
		if !hasMore {
			return colType, colFlag, true
		}
		if len(field) != 1 {
			return 0, 0, false
		}

		switch field[0] {
		case 't':
			v, vOK := f.jr.ReadUint64()
			if !mark(1<<0) || !vOK || v > 0xff {
				return 0, 0, false
			}
			colType = byte(v)
		case 'f':
			v, vOK := f.jr.ReadUint64()
			if !mark(1<<1) || !vOK {
				return 0, 0, false
			}
			colFlag = v
		case 'h':
			raw, err := dec.ReadValue()
			if !mark(1<<2) || err != nil || len(raw) == 0 || (raw[0] != 'n' && raw[0] != 't' && raw[0] != 'f') {
				return 0, 0, false
			}
		case 'v':
			if !mark(1 << 3) {
				return 0, 0, false
			}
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
