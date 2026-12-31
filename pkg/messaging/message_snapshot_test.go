// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package messaging

import (
	"fmt"
	"testing"

	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/stretchr/testify/require"
)

func TestSnapshotControlMessageRoundTripAndSafeDisplay(t *testing.T) {
	original := &protocol.Message{RequestID: "request", Payload: []byte("test-only-credential")}
	msg := NewSingleTargetMessage("node", "snapshot", original)
	require.Equal(t, TypeSnapshot, msg.Type)
	encoded, err := original.Marshal()
	require.NoError(t, err)
	decoded, err := decodeIOType(msg.Type, encoded)
	require.NoError(t, err)
	require.Equal(t, original, decoded)
	require.Contains(t, fmt.Sprint(msg), "snapshot control message")
	require.NotContains(t, fmt.Sprint(msg), fmt.Sprintf("%d", original.Payload))
	require.NotContains(t, fmt.Sprint(msg), "test-only-credential")
}
