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
	json "encoding/json/v2"
	"strconv"
	"unsafe"

	commonType "github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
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
	valNumber
	valString
)

type fastCol struct {
	// raw holds unquoted content bytes for valString (without quotes) or number token bytes.
	raw []byte
	// rawToken holds the original JSON string token including surrounding quotes for unmarshal fallback.
	rawToken []byte
	// flag carries encoded TiCDC column flags (unsigned, binary, etc.).
	flag uint64
	// colType stores the MySQL field type code from the payload.
	colType byte
	// kind classifies the parsed JSON scalar token.
	kind fastValKind
	// hasEscape reports whether the string token contains backslash escape sequences.
	hasEscape bool
}

type rowGroupMask uint8

const (
	rowGroupUpd rowGroupMask = 1 << iota
	rowGroupPre
	rowGroupDel
)

const maxFastDecodeScratchBytes = 64 << 10

var (
	rowTypesInsert = [1]commonType.RowType{commonType.RowTypeInsert}
	rowTypesDelete = [1]commonType.RowType{commonType.RowTypeDelete}
	rowTypesUpdate = [2]commonType.RowType{commonType.RowTypeUpdate, commonType.RowTypeUpdate}
)

type fastRowDecoder struct {
	// epoch increments per decoded row so per-column stamp arrays avoid full slice clears.
	epoch uint32
	// updCols holds parsed current/updated column tokens for the active row.
	updCols []fastCol
	// preCols holds parsed previous column tokens for UPDATE rows.
	preCols []fastCol
	// delCols holds parsed deleted column tokens for DELETE rows.
	delCols []fastCol
	// updStamp records epoch when the corresponding updCols slot is populated.
	updStamp []uint32
	// preStamp records epoch when the corresponding preCols slot is populated.
	preStamp []uint32
	// delStamp records epoch when the corresponding delCols slot is populated.
	delStamp []uint32

	// lastSchema caches the last schema name string to avoid repeated short-string copies across keys.
	lastSchema string
	// lastTable caches the last table name string to avoid repeated short-string copies across keys.
	lastTable string
	// decodeBuf is a reusable scratch buffer for base64 BLOB decoding.
	decodeBuf []byte
}

func unsafeBytesToString(b []byte) string {
	return unsafe.String(unsafe.SliceData(b), len(b))
}

func skipWS(b []byte, i int) int {
	for i < len(b) {
		switch b[i] {
		case ' ', '\t', '\r', '\n':
			i++
		default:
			return i
		}
	}
	return i
}

// parseJSONString returns content bytes (without quotes), raw token bytes (with quotes),
// whether any backslash escape exists, next offset after closing quote, and ok.
func parseJSONString(b []byte, i int) (content, token []byte, hasEscape bool, next int, ok bool) {
	if i >= len(b) || b[i] != '"' {
		return nil, nil, false, 0, false
	}
	start := i
	i++
	for i < len(b) {
		c := b[i]
		if c == '"' {
			return b[start+1 : i], b[start : i+1], hasEscape, i + 1, true
		}
		if c == '\\' {
			hasEscape = true
			i += 2
			continue
		}
		if c < 0x20 {
			return nil, nil, false, 0, false
		}
		i++
	}
	return nil, nil, false, 0, false
}

func parseJSONNumber(b []byte, i int) (num []byte, next int, ok bool) {
	start := i
	if i < len(b) && b[i] == '-' {
		i++
	}
	if i >= len(b) {
		return nil, 0, false
	}
	switch {
	case b[i] == '0':
		i++
		if i < len(b) && b[i] >= '0' && b[i] <= '9' {
			return nil, 0, false
		}
	case b[i] >= '1' && b[i] <= '9':
		i++
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	default:
		return nil, 0, false
	}
	if i < len(b) && b[i] == '.' {
		i++
		if i >= len(b) || b[i] < '0' || b[i] > '9' {
			return nil, 0, false
		}
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	if i < len(b) && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < len(b) && (b[i] == '+' || b[i] == '-') {
			i++
		}
		if i >= len(b) || b[i] < '0' || b[i] > '9' {
			return nil, 0, false
		}
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	return b[start:i], i, true
}

func parseUint64Bytes(b []byte) (uint64, bool) {
	v, err := strconv.ParseUint(unsafeBytesToString(b), 10, 64)
	return v, err == nil
}

func parseInt64Bytes(b []byte) (int64, bool) {
	v, err := strconv.ParseInt(unsafeBytesToString(b), 10, 64)
	return v, err == nil
}

func consumeJSONBool(b []byte, i int) (val bool, next int, ok bool) {
	switch {
	case bytes.HasPrefix(b[i:], []byte("true")):
		return true, i + 4, true
	case bytes.HasPrefix(b[i:], []byte("false")):
		return false, i + 5, true
	default:
		return false, 0, false
	}
}

func consumeJSONNull(b []byte, i int) (int, bool) {
	if bytes.HasPrefix(b[i:], []byte("null")) {
		return i + 4, true
	}
	return 0, false
}

func parseKeyInt(b []byte, i int) (int64, int, bool) {
	num, next, ok := parseJSONNumber(b, i)
	if !ok {
		return 0, 0, false
	}
	v, iOK := parseInt64Bytes(num)
	return v, next, iOK
}

func parseKeyString(b []byte, i int) ([]byte, int, bool) {
	s, _, esc, next, ok := parseJSONString(b, i)
	if !ok || esc {
		return nil, 0, false
	}
	return s, next, true
}

func assignCachedString(raw []byte, cached *string) string {
	if string(raw) == *cached {
		return *cached
	}
	s := string(raw)
	*cached = s
	return s
}

// decodeMessageKey decodes a JSON open-protocol key into dst without reflection
// for the standard unescaped key shape emitted by Open Protocol encoders, falling
// back to encoding/json on escaped strings or unexpected payloads.
func decodeMessageKey(data []byte, dst *messageKey, ptnBuf *int64, lastSchema, lastTable *string) {
	if !tryDecodeMessageKey(data, dst, ptnBuf, lastSchema, lastTable) {
		*dst = messageKey{}
		dst.Decode(data)
	}
}

func tryDecodeMessageKey(b []byte, dst *messageKey, ptnBuf *int64, lastSchema, lastTable *string) bool {
	i := skipWS(b, 0)
	if i >= len(b) || b[i] != '{' {
		return false
	}
	i = skipWS(b, i+1)
	if i < len(b) && b[i] == '}' {
		i = skipWS(b, i+1)
		return i == len(b)
	}

	for {
		field, fNext, ok := parseKeyString(b, i)
		if !ok {
			return false
		}
		i = skipWS(b, fNext)
		if i >= len(b) || b[i] != ':' {
			return false
		}
		i = skipWS(b, i+1)

		switch string(field) {
		case "ts":
			num, nNext, nOK := parseJSONNumber(b, i)
			if !nOK {
				return false
			}
			v, uOK := parseUint64Bytes(num)
			if !uOK {
				return false
			}
			dst.Ts = v
			i = nNext
		case "scm":
			s, sNext, sOK := parseKeyString(b, i)
			if !sOK {
				return false
			}
			dst.Schema = assignCachedString(s, lastSchema)
			i = sNext
		case "tbl":
			s, sNext, sOK := parseKeyString(b, i)
			if !sOK {
				return false
			}
			dst.Table = assignCachedString(s, lastTable)
			i = sNext
		case "rid":
			num, nNext, nOK := parseJSONNumber(b, i)
			if !nOK {
				return false
			}
			v, iOK := parseInt64Bytes(num)
			if !iOK {
				return false
			}
			dst.RowID = v
			i = nNext
		case "ptn":
			if nextNull, nullOK := consumeJSONNull(b, i); nullOK {
				dst.Partition = nil
				i = nextNull
				break
			}
			num, nNext, nOK := parseJSONNumber(b, i)
			if !nOK {
				return false
			}
			v, iOK := parseInt64Bytes(num)
			if !iOK {
				return false
			}
			*ptnBuf = v
			dst.Partition = ptnBuf
			i = nNext
		case "t":
			v, nNext, iOK := parseKeyInt(b, i)
			if !iOK {
				return false
			}
			dst.Type = common.MessageType(v)
			i = nNext
		case "ohk":
			v, bNext, bOK := consumeJSONBool(b, i)
			if !bOK {
				return false
			}
			dst.OnlyHandleKey = v
			i = bNext
		case "ccl":
			s, sNext, sOK := parseKeyString(b, i)
			if !sOK {
				return false
			}
			dst.ClaimCheckLocation = string(s)
			i = sNext
		default:
			return false
		}

		i = skipWS(b, i)
		if i >= len(b) {
			return false
		}
		if b[i] == ',' {
			i = skipWS(b, i+1)
			continue
		}
		if b[i] == '}' {
			i = skipWS(b, i+1)
			return i == len(b)
		}
		return false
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
) (seen, has rowGroupMask, ok bool) {
	i := skipWS(data, 0)
	if i >= len(data) || data[i] != '{' {
		return 0, 0, false
	}
	i = skipWS(data, i+1)
	if i < len(data) && data[i] == '}' {
		return 0, 0, false
	}

	for {
		outerKey, _, esc, next, kOK := parseJSONString(data, i)
		if !kOK || esc {
			return seen, 0, false
		}
		i = skipWS(data, next)
		if i >= len(data) || data[i] != ':' {
			return seen, 0, false
		}
		i = skipWS(data, i+1)

		var (
			dstCols  []fastCol
			dstStamp []uint32
			bit      rowGroupMask
		)
		switch string(outerKey) {
		case "u":
			dstCols, dstStamp, bit = f.updCols, f.updStamp, rowGroupUpd
		case "p":
			dstCols, dstStamp, bit = f.preCols, f.preStamp, rowGroupPre
		case "d":
			dstCols, dstStamp, bit = f.delCols, f.delStamp, rowGroupDel
		default:
			return seen, 0, false
		}
		if seen&bit != 0 {
			return seen, 0, false
		}
		seen |= bit

		nextNull, nullOK := consumeJSONNull(data, i)
		if nullOK {
			i = nextNull
		}
		if !nullOK {
			var count int
			var parsed bool
			i, count, parsed = parseColMap(data, i, columns, layout, dstCols, dstStamp, epoch)
			if !parsed {
				return seen, 0, false
			}
			if count > 0 {
				if bit == rowGroupUpd && count != len(columns) {
					return seen, 0, false
				}
				has |= bit
			}
		}

		i = skipWS(data, i)
		if i >= len(data) {
			return seen, 0, false
		}
		if data[i] == ',' {
			i = skipWS(data, i+1)
			continue
		}
		if data[i] == '}' {
			i = skipWS(data, i+1)
			return seen, has, i == len(data)
		}
		return seen, 0, false
	}
}

func (f *fastRowDecoder) appendUpdatePreRow(chk *chunk.Chunk, columns []*timodel.ColumnInfo, epoch uint32) bool {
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
		if !f.appendFastCol(idx, fc, col.FieldType, chk) {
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

	seen, has, parsed := f.parseRowEnvelope(data, columns, layout, epoch)
	defer func() {
		if seen&rowGroupUpd != 0 {
			clear(f.updCols)
		}
		if seen&rowGroupPre != 0 {
			clear(f.preCols)
		}
		if seen&rowGroupDel != 0 {
			clear(f.delCols)
		}
	}()
	if !parsed || has&(rowGroupDel|rowGroupUpd) == 0 {
		return nil, false
	}

	rowCap := 1
	if has&(rowGroupDel|rowGroupUpd|rowGroupPre) == (rowGroupUpd | rowGroupPre) {
		rowCap = 2
	}
	chk, release := common.NewRowsChunk(tableInfo.GetFieldSlice(), rowCap)
	appendRow := func(cols []fastCol, stamp []uint32) bool {
		for idx, col := range columns {
			if stamp[idx] != epoch {
				chk.AppendNull(idx)
				continue
			}
			if !f.appendFastCol(idx, &cols[idx], col.FieldType, chk) {
				return false
			}
		}
		return true
	}

	var rowTypes []commonType.RowType
	switch {
	case has&rowGroupDel != 0:
		if !appendRow(f.delCols, f.delStamp) {
			release()
			return nil, false
		}
		rowTypes = rowTypesDelete[:1:1]
	case has&rowGroupPre != 0:
		// Append old row first (inheriting unchanged columns from updCols), then new row.
		if !f.appendUpdatePreRow(chk, columns, epoch) || !appendRow(f.updCols, f.updStamp) {
			release()
			return nil, false
		}
		rowTypes = rowTypesUpdate[:2:2]
	default:
		if !appendRow(f.updCols, f.updStamp) {
			release()
			return nil, false
		}
		rowTypes = rowTypesInsert[:1:1]
	}

	dml := &commonEvent.DMLEvent{
		TableInfo:       tableInfo,
		PhysicalTableID: tableInfo.TableName.TableID,
		StartTs:         key.Ts,
		CommitTs:        key.Ts,
		Length:          1,
		Rows:            chk,
		RowTypes:        rowTypes,
	}
	dml.SetRowsReleaseFunc(release)
	return dml, true
}

func parseColMap(
	b []byte,
	i int,
	columns []*timodel.ColumnInfo,
	layout *openLayout,
	dstCols []fastCol,
	dstStamp []uint32,
	epoch uint32,
) (int, int, bool) {
	if i >= len(b) || b[i] != '{' {
		return 0, 0, false
	}
	i = skipWS(b, i+1)
	if i < len(b) && b[i] == '}' {
		return i + 1, 0, true
	}

	hintIdx := 0
	count := 0
	for {
		colName, _, esc, next, ok := parseJSONString(b, i)
		if !ok || esc {
			return 0, 0, false
		}
		idx := -1
		if hintIdx < len(columns) && string(colName) == columns[hintIdx].Name.O {
			idx = hintIdx
			hintIdx++
		}
		if idx < 0 {
			var found bool
			idx, found = layout.colMap[string(colName)]
			if !found {
				return 0, 0, false
			}
			hintIdx = idx + 1
		}
		i = skipWS(b, next)
		if i >= len(b) || b[i] != ':' {
			return 0, 0, false
		}
		i = skipWS(b, i+1)

		var fc fastCol
		i, ok = parseColObject(b, i, &fc)
		if !ok {
			return 0, 0, false
		}
		expected := layout.cols[idx]
		if fc.colType != expected.colType || normalizeOpenFlag(fc.flag) != expected.flag || dstStamp[idx] == epoch {
			return 0, 0, false
		}
		dstCols[idx] = fc
		dstStamp[idx] = epoch
		count++

		i = skipWS(b, i)
		if i >= len(b) {
			return 0, 0, false
		}
		if b[i] == ',' {
			i = skipWS(b, i+1)
			continue
		}
		if b[i] == '}' {
			return i + 1, count, true
		}
		return 0, 0, false
	}
}

func parseColObject(b []byte, i int, fc *fastCol) (int, bool) {
	if i >= len(b) || b[i] != '{' {
		return 0, false
	}
	i = skipWS(b, i+1)
	if i < len(b) && b[i] == '}' {
		return i + 1, true
	}

	for {
		var fieldByte byte
		fastField := i+3 < len(b) && b[i] == '"' && b[i+2] == '"' && b[i+3] == ':'
		if fastField {
			fieldByte = b[i+1]
			i = skipWS(b, i+4)
		}
		if !fastField {
			field, _, esc, next, ok := parseJSONString(b, i)
			if !ok || esc || len(field) != 1 {
				return 0, false
			}
			i = skipWS(b, next)
			if i >= len(b) || b[i] != ':' {
				return 0, false
			}
			fieldByte = field[0]
			i = skipWS(b, i+1)
		}

		switch fieldByte {
		case 't':
			num, nNext, nOK := parseJSONNumber(b, i)
			if !nOK {
				return 0, false
			}
			v, uOK := parseUint64Bytes(num)
			if !uOK || v > 0xff {
				return 0, false
			}
			fc.colType = byte(v)
			i = nNext
		case 'f':
			num, nNext, nOK := parseJSONNumber(b, i)
			if !nOK {
				return 0, false
			}
			v, uOK := parseUint64Bytes(num)
			if !uOK {
				return 0, false
			}
			fc.flag = v
			i = nNext
		case 'h':
			if nextNull, nullOK := consumeJSONNull(b, i); nullOK {
				i = nextNull
				break
			}
			_, bNext, bOK := consumeJSONBool(b, i)
			if !bOK {
				return 0, false
			}
			i = bNext
		case 'v':
			if nextNull, nullOK := consumeJSONNull(b, i); nullOK {
				fc.kind = valNull
				i = nextNull
				break
			}
			if i < len(b) && b[i] == '"' {
				content, rawTok, sEsc, sNext, sOK := parseJSONString(b, i)
				if !sOK {
					return 0, false
				}
				fc.kind = valString
				fc.hasEscape = sEsc
				fc.raw = content
				fc.rawToken = rawTok
				i = sNext
				break
			}
			num, nNext, nOK := parseJSONNumber(b, i)
			if !nOK {
				return 0, false
			}
			fc.kind = valNumber
			fc.raw = num
			i = nNext
		default:
			return 0, false
		}

		i = skipWS(b, i)
		if i >= len(b) {
			return 0, false
		}
		if b[i] == ',' {
			i = skipWS(b, i+1)
			continue
		}
		if b[i] == '}' {
			return i + 1, true
		}
		return 0, false
	}
}

func (f *fastRowDecoder) appendFastCol(idx int, fc *fastCol, ft types.FieldType, chk *chunk.Chunk) bool {
	if fc.kind == valNull {
		chk.AppendNull(idx)
		return true
	}
	if fc.colType != ft.GetType() {
		return false
	}

	switch fc.colType {
	case mysql.TypeString, mysql.TypeVarString, mysql.TypeVarchar:
		if fc.kind != valString {
			return false
		}
		if !fc.hasEscape && !isBinary(fc.flag) {
			chk.AppendBytes(idx, fc.raw)
			return true
		}
		if !fc.hasEscape {
			unquoted, err := strconv.Unquote(unsafeBytesToString(fc.rawToken))
			if err != nil {
				return false
			}
			chk.AppendString(idx, unquoted)
			return true
		}
		var s string
		if err := json.Unmarshal(fc.rawToken, &s); err != nil {
			return false
		}
		if isBinary(fc.flag) {
			unquoted, err := strconv.Unquote(`"` + s + `"`)
			if err != nil {
				return false
			}
			chk.AppendString(idx, unquoted)
			return true
		}
		chk.AppendString(idx, s)
		return true

	case mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob, mysql.TypeBlob:
		if fc.kind != valString || fc.hasEscape {
			return false
		}
		decoded, err := base64.StdEncoding.AppendDecode(f.decodeBuf[:0], fc.raw)
		if err != nil {
			return false
		}
		if cap(decoded) <= maxFastDecodeScratchBytes {
			f.decodeBuf = decoded[:0]
		}
		chk.AppendBytes(idx, decoded)
		return true

	case mysql.TypeFloat, mysql.TypeDouble:
		if fc.kind != valNumber {
			return false
		}
		v, err := strconv.ParseFloat(unsafeBytesToString(fc.raw), 64)
		if err != nil {
			return false
		}
		if fc.colType == mysql.TypeFloat {
			chk.AppendFloat32(idx, float32(v))
			return true
		}
		chk.AppendFloat64(idx, v)
		return true

	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeLong, mysql.TypeLonglong, mysql.TypeInt24:
		if fc.kind != valNumber {
			return false
		}
		if isUnsigned(fc.flag) != mysql.HasUnsignedFlag(ft.GetFlag()) {
			return false
		}
		if isUnsigned(fc.flag) {
			v, ok := parseUint64Bytes(fc.raw)
			if !ok {
				return false
			}
			chk.AppendUint64(idx, v)
			return true
		}
		v, ok := parseInt64Bytes(fc.raw)
		if !ok {
			return false
		}
		chk.AppendInt64(idx, v)
		return true

	case mysql.TypeYear:
		if fc.kind != valNumber {
			return false
		}
		v, ok := parseInt64Bytes(fc.raw)
		if !ok {
			return false
		}
		chk.AppendInt64(idx, v)
		return true

	case mysql.TypeDate, mysql.TypeDatetime, mysql.TypeTimestamp:
		if fc.kind != valString || fc.hasEscape {
			return false
		}
		t, err := tiTypes.ParseTime(tiTypes.DefaultStmtNoWarningContext, unsafeBytesToString(fc.raw), ft.GetType(), tiTypes.MaxFsp)
		if err != nil {
			return false
		}
		chk.AppendTime(idx, t)
		return true

	case mysql.TypeDuration:
		if fc.kind != valString || fc.hasEscape {
			return false
		}
		d, _, err := tiTypes.ParseDuration(tiTypes.DefaultStmtNoWarningContext, unsafeBytesToString(fc.raw), tiTypes.MaxFsp)
		if err != nil {
			return false
		}
		chk.AppendDuration(idx, d)
		return true

	case mysql.TypeBit:
		if fc.kind != valNumber {
			return false
		}
		v, ok := parseUint64Bytes(fc.raw)
		if !ok {
			return false
		}
		chk.AppendBytes(idx, tiTypes.NewBinaryLiteralFromUint(v, -1))
		return true

	case mysql.TypeEnum, mysql.TypeSet:
		if fc.kind != valNumber {
			return false
		}
		v, ok := parseUint64Bytes(fc.raw)
		if !ok {
			return false
		}
		if fc.colType == mysql.TypeEnum {
			chk.AppendEnum(idx, tiTypes.Enum{Value: v})
			return true
		}
		chk.AppendSet(idx, tiTypes.Set{Value: v})
		return true

	case mysql.TypeJSON:
		if fc.kind != valString {
			return false
		}
		if !fc.hasEscape {
			bj, err := tiTypes.ParseBinaryJSONFromString(unsafeBytesToString(fc.raw))
			if err != nil {
				return false
			}
			chk.AppendJSON(idx, bj)
			return true
		}
		var s string
		if err := json.Unmarshal(fc.rawToken, &s); err != nil {
			return false
		}
		bj, err := tiTypes.ParseBinaryJSONFromString(s)
		if err != nil {
			return false
		}
		chk.AppendJSON(idx, bj)
		return true

	case mysql.TypeNewDecimal:
		if fc.kind != valString || fc.hasEscape {
			return false
		}
		var dec tiTypes.MyDecimal
		if err := dec.FromString(fc.raw); err != nil {
			return false
		}
		chk.AppendMyDecimal(idx, &dec)
		return true

	case mysql.TypeTiDBVectorFloat32:
		if fc.kind != valString || fc.hasEscape {
			return false
		}
		vec, err := tiTypes.ParseVectorFloat32(unsafeBytesToString(fc.raw))
		if err != nil {
			return false
		}
		chk.AppendVectorFloat32(idx, vec)
		return true

	default:
		return false
	}
}
