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

package common

import (
	"bytes"
	"encoding/json/jsontext"
	"strconv"

	commonType "github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	tiTypes "github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

// MaxFastDecodeScratchBytes caps reusable scratch buffers retained across rows.
const MaxFastDecodeScratchBytes = 64 << 10

var (
	// RowTypesInsert is a cached RowTypes slice for single-row INSERT events.
	RowTypesInsert = [1]commonType.RowType{commonType.RowTypeInsert}
	// RowTypesDelete is a cached RowTypes slice for single-row DELETE events.
	RowTypesDelete = [1]commonType.RowType{commonType.RowTypeDelete}
	// RowTypesUpdate is a cached RowTypes slice for paired pre/post UPDATE rows.
	RowTypesUpdate = [2]commonType.RowType{commonType.RowTypeUpdate, commonType.RowTypeUpdate}
)

var allowDuplicateNamesOpts = []jsontext.Options{jsontext.AllowDuplicateNames(true)}

// AssignCachedString reuses *cached when it matches raw so repeated table/schema names
// across rows avoid per-row string allocations.
func AssignCachedString(raw []byte, cached *string) string {
	if cached != nil && len(raw) == len(*cached) && UnsafeBytesToString(raw) == *cached {
		return *cached
	}
	s := string(raw)
	if cached != nil {
		*cached = s
	}
	return s
}

// FastJSONReader wraps a reusable jsontext.Decoder for zero-reflection streaming JSON parsing.
type FastJSONReader struct {
	buf bytes.Buffer
	dec *jsontext.Decoder
}

// Reset rebinds the reader to data while reusing the underlying jsontext.Decoder buffers.
func (r *FastJSONReader) Reset(data []byte) {
	r.buf = *bytes.NewBuffer(data)
	if r.dec == nil {
		r.dec = jsontext.NewDecoder(&r.buf, allowDuplicateNamesOpts...)
		return
	}
	r.dec.Reset(&r.buf, allowDuplicateNamesOpts...)
}

// Clear detaches any caller payload slice pinned by the underlying buffer and decoder.
func (r *FastJSONReader) Clear() {
	r.buf = bytes.Buffer{}
	if r.dec != nil {
		r.dec.Reset(&r.buf, allowDuplicateNamesOpts...)
	}
}

// Decoder returns the underlying streaming jsontext.Decoder.
func (r *FastJSONReader) Decoder() *jsontext.Decoder {
	return r.dec
}

// InputOffset returns the byte offset immediately after the last consumed token or value.
func (r *FastJSONReader) InputOffset() int64 {
	return r.dec.InputOffset()
}

// ExpectKind reads the next token and reports whether it matches want.
func (r *FastJSONReader) ExpectKind(want jsontext.Kind) bool {
	tok, err := r.dec.ReadToken()
	return err == nil && tok.Kind() == want
}

// ReadStringBytes reads the next JSON string value as raw unescaped bytes,
// reusing scratch when backslash escapes require decoding.
func (r *FastJSONReader) ReadStringBytes(scratch *[]byte) ([]byte, bool) {
	raw, err := r.dec.ReadValue()
	if err != nil || len(raw) < 2 || raw[0] != '"' {
		return nil, false
	}
	if bytes.IndexByte(raw, '\\') < 0 {
		return raw[1 : len(raw)-1], true
	}
	var dst []byte
	if scratch != nil {
		dst = (*scratch)[:0]
	}
	unquoted, uErr := jsontext.AppendUnquote(dst, raw)
	if uErr != nil {
		return nil, false
	}
	if scratch != nil {
		if cap(unquoted) <= MaxFastDecodeScratchBytes {
			*scratch = unquoted[:0]
		} else {
			*scratch = nil
		}
	}
	return unquoted, true
}

// AppendUnquotedJSONString appends the unescaped bytes of raw (a valid JSON string token
// including surrounding quotes) to arena.
func AppendUnquotedJSONString(arena, raw []byte) ([]byte, uint32, uint32, bool) {
	if len(raw) < 2 || raw[0] != '"' {
		return arena, 0, 0, false
	}
	off := uint32(len(arena))
	if bytes.IndexByte(raw, '\\') < 0 {
		content := raw[1 : len(raw)-1]
		arena = append(arena, content...)
		return arena, off, uint32(len(content)), true
	}
	var uErr error
	arena, uErr = jsontext.AppendUnquote(arena, raw)
	if uErr != nil {
		return arena[:off], 0, 0, false
	}
	return arena, off, uint32(len(arena)) - off, true
}

// AppendStringValue reads the next JSON string value and appends its unescaped bytes to arena.
func (r *FastJSONReader) AppendStringValue(arena []byte) ([]byte, uint32, uint32, bool) {
	raw, err := r.dec.ReadValue()
	if err != nil {
		return arena, 0, 0, false
	}
	return AppendUnquotedJSONString(arena, raw)
}

// ReadUint64 reads a JSON number token as an unsigned 64-bit integer.
func (r *FastJSONReader) ReadUint64() (uint64, bool) {
	raw, err := r.dec.ReadValue()
	if err != nil || len(raw) == 0 || raw[0] < '0' || raw[0] > '9' {
		return 0, false
	}
	v, err := strconv.ParseUint(UnsafeBytesToString(raw), 10, 64)
	return v, err == nil
}

// ReadInt64 reads a JSON number token as a signed 64-bit integer.
func (r *FastJSONReader) ReadInt64() (int64, bool) {
	raw, err := r.dec.ReadValue()
	if err != nil || len(raw) == 0 || (raw[0] != '-' && (raw[0] < '0' || raw[0] > '9')) {
		return 0, false
	}
	v, err := strconv.ParseInt(UnsafeBytesToString(raw), 10, 64)
	return v, err == nil
}

// ReadBool reads a JSON boolean literal token.
func (r *FastJSONReader) ReadBool() (bool, bool) {
	tok, err := r.dec.ReadToken()
	if err != nil {
		return false, false
	}
	kind := tok.Kind()
	if kind != 't' && kind != 'f' {
		return false, false
	}
	return tok.Bool(), true
}

// ReadRawSlice consumes the next JSON value and returns its exact subslice within full.
func (r *FastJSONReader) ReadRawSlice(full []byte) ([]byte, bool) {
	val, err := r.dec.ReadValue()
	if err != nil {
		return nil, false
	}
	end := int(r.dec.InputOffset())
	start := end - len(val)
	if start < 0 || end > len(full) {
		return nil, false
	}
	return full[start:end], true
}

// ReadFirstRawValue resets the reader to data, parses one complete top-level JSON value,
// and returns its exact subslice of data along with the consumed byte count.
func (r *FastJSONReader) ReadFirstRawValue(data []byte) ([]byte, int, error) {
	r.Reset(data)
	val, err := r.dec.ReadValue()
	if err != nil {
		return nil, 0, err
	}
	end := int(r.dec.InputOffset())
	start := end - len(val)
	return data[start:end], end, nil
}

// AppendFastScalar parses raw ASCII scalar bytes according to ft and appends the typed datum to chk.
func AppendFastScalar(chk *chunk.Chunk, idx int, ft types.FieldType, raw []byte, fsp, bitByteSize int) bool {
	switch ft.GetType() {
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
		if mysql.HasUnsignedFlag(ft.GetFlag()) {
			v, err := strconv.ParseUint(UnsafeBytesToString(raw), 10, 64)
			if err != nil {
				return false
			}
			chk.AppendUint64(idx, v)
			return true
		}
		v, err := strconv.ParseInt(UnsafeBytesToString(raw), 10, 64)
		if err != nil {
			return false
		}
		chk.AppendInt64(idx, v)
		return true

	case mysql.TypeYear:
		v, err := strconv.ParseInt(UnsafeBytesToString(raw), 10, 64)
		if err != nil {
			return false
		}
		chk.AppendInt64(idx, v)
		return true

	case mysql.TypeFloat:
		v, err := strconv.ParseFloat(UnsafeBytesToString(raw), 32)
		if err != nil {
			return false
		}
		chk.AppendFloat32(idx, float32(v))
		return true

	case mysql.TypeDouble:
		v, err := strconv.ParseFloat(UnsafeBytesToString(raw), 64)
		if err != nil {
			return false
		}
		chk.AppendFloat64(idx, v)
		return true

	case mysql.TypeNewDecimal:
		var dec tiTypes.MyDecimal
		if err := dec.FromString(raw); err != nil {
			return false
		}
		chk.AppendMyDecimal(idx, &dec)
		return true

	case mysql.TypeDate, mysql.TypeDatetime, mysql.TypeTimestamp:
		t, err := tiTypes.ParseTime(tiTypes.DefaultStmtNoWarningContext, UnsafeBytesToString(raw), ft.GetType(), fsp)
		if err != nil {
			return false
		}
		chk.AppendTime(idx, t)
		return true

	case mysql.TypeDuration:
		d, _, err := tiTypes.ParseDuration(tiTypes.DefaultStmtNoWarningContext, UnsafeBytesToString(raw), fsp)
		if err != nil {
			return false
		}
		chk.AppendDuration(idx, d)
		return true

	case mysql.TypeBit:
		v, err := strconv.ParseUint(UnsafeBytesToString(raw), 10, 64)
		if err != nil {
			return false
		}
		chk.AppendBytes(idx, tiTypes.NewBinaryLiteralFromUint(v, bitByteSize))
		return true

	case mysql.TypeEnum:
		v, err := strconv.ParseUint(UnsafeBytesToString(raw), 10, 64)
		if err != nil {
			return false
		}
		chk.AppendEnum(idx, tiTypes.Enum{Value: v})
		return true

	case mysql.TypeSet:
		v, err := strconv.ParseUint(UnsafeBytesToString(raw), 10, 64)
		if err != nil {
			return false
		}
		chk.AppendSet(idx, tiTypes.Set{Value: v})
		return true

	case mysql.TypeJSON:
		bj, err := tiTypes.ParseBinaryJSONFromString(UnsafeBytesToString(raw))
		if err != nil {
			return false
		}
		chk.AppendJSON(idx, bj)
		return true

	case mysql.TypeTiDBVectorFloat32:
		vec, err := tiTypes.ParseVectorFloat32(UnsafeBytesToString(raw))
		if err != nil {
			return false
		}
		chk.AppendVectorFloat32(idx, vec)
		return true

	default:
		return false
	}
}
