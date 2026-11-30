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

package common

import (
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
)

// DMLMessage carries one decoded DML event for the decoders that still hand
// messages to their callers. It is removed together with the old consumers.
type DMLMessage struct {
	event *commonEvent.DMLEvent
}

// NewDMLMessage wraps a decoded DML event. A nil event stays nil so callers can
// keep the decoders' "nothing decoded" result.
func NewDMLMessage(event *commonEvent.DMLEvent) *DMLMessage {
	if event == nil {
		return nil
	}
	return &DMLMessage{event: event}
}

// ToDMLEvent returns the wrapped DML event.
func (m *DMLMessage) ToDMLEvent() *commonEvent.DMLEvent {
	return m.event
}
