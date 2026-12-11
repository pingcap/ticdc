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
	"bytes"
	"encoding/json"

	"github.com/pingcap/log"
	commonType "github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/util"
	"go.uber.org/zap"
)

// TxnDecoder decodes batched Canal-JSON transaction payloads sharing table schemas.
type TxnDecoder struct {
	data []byte

	config       *common.Config
	msg          canalJSONMessageInterface
	tableInfo    *commonType.TableInfo
	tableVersion uint64
	layout       *canalLayout
	fast         canalFastDecoder
	fastReady    bool
	cache        *common.TableInfoProvider
}

// NewTxnDecoder return a new CanalJSONTxnEventDecoder.
func NewTxnDecoder(
	codecConfig *common.Config,
) *TxnDecoder {
	return &TxnDecoder{
		config: codecConfig,
		cache:  common.NewTableInfoProvider(),
	}
}

// SetTableVersion binds subsequent decoded TableInfo instances to version and
// invalidates cached layout metadata when version changes.
func (d *TxnDecoder) SetTableVersion(version uint64) {
	if d.tableVersion == version {
		return
	}
	d.tableVersion = version
	d.tableInfo = nil
	d.layout = nil
}

// AddKeyValue set the key value to the decoder
func (d *TxnDecoder) AddKeyValue(_, value []byte) {
	value, err := common.Decompress(d.config.LargeMessageHandle.LargeMessageHandleCompression, value)
	if err != nil {
		log.Panic("decompress data failed",
			zap.String("compression", d.config.LargeMessageHandle.LargeMessageHandleCompression),
			zap.Any("value", util.RedactAny(value)),
			zap.Error(err))
	}
	d.data = value
	d.fastReady = false
	d.msg = nil
}

// HasNext return true if there is any event can be returned.
func (d *TxnDecoder) HasNext() (common.MessageType, bool) {
	d.fastReady = false
	d.msg = nil
	if d.data == nil {
		return common.MessageTypeUnknown, false
	}
	var encodedData []byte

	idx := bytes.IndexAny(d.data, d.config.Terminator)
	if idx >= 0 {
		encodedData = d.data[:idx]
		d.data = d.data[idx+len(d.config.Terminator):]
	} else {
		encodedData = d.data
		d.data = nil
	}

	if len(encodedData) == 0 {
		return common.MessageTypeUnknown, false
	}

	if d.tableInfo != nil && d.layout != nil {
		consumed, ok := d.fast.parseMessage(encodedData, d.config.EnableTiDBExtension, func(schema, table string, _ uint64) (*commonType.TableInfo, *canalLayout) {
			if d.tableInfo.GetSchemaName() == schema && d.tableInfo.GetTableName() == table {
				return d.tableInfo, d.layout
			}
			return nil, nil
		})
		if ok && len(bytes.TrimLeft(encodedData[consumed:], " \t\r\n")) == 0 {
			d.fastReady = true
			return common.MessageTypeRow, true
		}
		d.fast.trimScratch()
	}

	var msg canalJSONMessageInterface = &JSONMessage{}
	if d.config.EnableTiDBExtension {
		msg = &canalJSONMessageWithTiDBExtension{
			JSONMessage: &JSONMessage{},
			Extensions:  &tidbExtension{},
		}
	}
	if err := json.Unmarshal(encodedData, msg); err != nil {
		log.Panic("canal-json decoder unmarshal data failed",
			zap.Error(err), zap.ByteString("data", encodedData))
		return common.MessageTypeUnknown, false
	}
	d.msg = msg
	return d.msg.messageType(), true
}

func (d *TxnDecoder) NextDMLEvent() *commonEvent.DMLEvent {
	if d.fastReady {
		d.fastReady = false
		return d.fast.buildDMLEvent()
	}
	if d.msg == nil || d.msg.messageType() != common.MessageTypeRow {
		messageType := common.MessageTypeUnknown
		if d.msg != nil {
			messageType = d.msg.messageType()
		}
		log.Panic("message type is not row changed",
			zap.Any("messageType", messageType), zap.Any("msg", d.msg))
	}
	msg := d.msg
	d.msg = nil
	return d.canalJSONMessage2RowChange(msg)
}

func (d *TxnDecoder) canalJSONMessage2RowChange(msg canalJSONMessageInterface) *commonEvent.DMLEvent {
	tableInfo := d.tableInfo
	if tableInfo == nil || d.layout == nil ||
		tableInfo.GetSchemaName() != *msg.getSchema() ||
		tableInfo.GetTableName() != *msg.getTable() ||
		!d.layout.matches(msg) {
		tableInfo = newTableInfo(d.cache, msg)
		if d.tableVersion != 0 {
			tableInfo.UpdateTS = d.tableVersion
		}
		if isCacheableCanalTableInfo(msg) {
			d.tableInfo = tableInfo
			d.layout = buildCanalLayout(tableInfo, msg.getMySQLType(), msg.getPKNames())
		}
	}
	return buildCanalDMLEvent(tableInfo, msg)
}

// NextResolvedEvent implements the Decoder interface
func (d *TxnDecoder) NextResolvedEvent() uint64 {
	return 0
}

// NextDDLEvent implements the Decoder interface
func (d *TxnDecoder) NextDDLEvent() *commonEvent.DDLEvent {
	return nil
}
