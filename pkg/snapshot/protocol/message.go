// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package protocol

import "encoding/json"

// Message carries control/status only. Payloads may contain configuration secrets;
// String deliberately never includes them, including in generic messaging logs.
type Message struct {
	RequestID string
	Response  bool
	Payload   []byte
}

func (m *Message) Marshal() ([]byte, error) { b, e := json.Marshal(m); return b, Wrap(e) }
func (m *Message) Unmarshal(b []byte) error { return Wrap(json.Unmarshal(b, m)) }
func (m *Message) String() string           { return "snapshot control message" }
