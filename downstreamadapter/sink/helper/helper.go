// Copyright 2022 PingCAP, Inc.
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

package helper

import (
	"net/url"
	"strings"

	"github.com/pingcap/ticdc/downstreamadapter/sink/statistics"
	commonType "github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/util"
)

// TrackDMLMessage records a DML batch when the message is successfully delivered.
func TrackDMLMessage(message *common.Message, stats *statistics.Statistics) {
	rows, writeBytes := message.GetRowsCount(), int64(message.Length())
	callback := message.Callback
	message.Callback = func() {
		stats.RecordDMLBatch(rows, writeBytes)
		if callback != nil {
			callback()
		}
	}
}

// DDLDispatchRule is the dispatch rule for DDL event.
type DDLDispatchRule int

const (
	// PartitionZero means the DDL event will be dispatched to partition 0.
	// NOTICE: Only for canal and canal-json protocol.
	PartitionZero DDLDispatchRule = iota
	// PartitionAll means the DDL event will be broadcast to all the partitions.
	PartitionAll
)

func GetDDLDispatchRule(protocol config.Protocol, configured *string) DDLDispatchRule {
	if configured != nil {
		switch *configured {
		case config.DDLDispatchRulePartitionZero:
			return PartitionZero
		case config.DDLDispatchRulePartitionAll:
			return PartitionAll
		}
	}

	switch protocol {
	case config.ProtocolCanal, config.ProtocolCanalJSON:
		return PartitionZero
	default:
	}
	return PartitionAll
}

// GetEncoderConfig returns the encoder config and validates the config.
func GetEncoderConfig(
	changefeedID commonType.ChangeFeedID,
	sinkURI *url.URL,
	protocol config.Protocol,
	sinkConfig *config.SinkConfig,
	maxMessageBytes int,
	maxBatchedBytes int,
) (*common.Config, error) {
	encoderConfig := common.NewConfig(protocol)
	if err := encoderConfig.Apply(sinkURI, sinkConfig); err != nil {
		return nil, errors.WrapError(errors.ErrSinkInvalidConfig, err)
	}
	encoderConfig = encoderConfig.
		WithMaxMessageBytes(maxMessageBytes).
		WithMaxBatchedBytes(maxBatchedBytes).
		WithChangefeedID(changefeedID)

	tz, err := util.GetTimezone(config.GetGlobalServerConfig().TZ)
	if err != nil {
		return nil, errors.WrapError(errors.ErrSinkInvalidConfig, err)
	}
	encoderConfig.TimeZone = tz

	if err = encoderConfig.Validate(); err != nil {
		return nil, errors.WrapError(errors.ErrSinkInvalidConfig, err)
	}

	return encoderConfig, nil
}

// GetTopic returns the topic name from the sink URI.
func GetTopic(sinkURI *url.URL) (string, error) {
	topic := strings.TrimFunc(sinkURI.Path, func(r rune) bool {
		return r == '/'
	})
	if topic == "" {
		return "", errors.ErrKafkaInvalidConfig.GenWithStack("no topic is specified in sink-uri")
	}
	return topic, nil
}

// GetProtocol returns the protocol from the sink URI.
func GetProtocol(protocolStr string) (config.Protocol, error) {
	protocol, err := config.ParseSinkProtocolFromString(protocolStr)
	if err != nil {
		return protocol, errors.WrapError(errors.ErrKafkaInvalidConfig, err)
	}

	return protocol, nil
}

// GetFileExtension returns the extension for specific protocol
func GetFileExtension(protocol config.Protocol) string {
	switch protocol {
	case config.ProtocolAvro, config.ProtocolDebeziumAvro, config.ProtocolCanalJSON, config.ProtocolMaxwell,
		config.ProtocolOpen, config.ProtocolSimple:
		return ".json"
	case config.ProtocolCraft:
		return ".craft"
	case config.ProtocolCanal:
		return ".canal"
	case config.ProtocolCsv:
		return ".csv"
	default:
		return ".unknown"
	}
}
