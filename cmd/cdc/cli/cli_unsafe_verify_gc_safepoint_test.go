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
// See the License for the specific language governing permissions and
// limitations under the License.

package cli

import (
	"bytes"
	"context"
	"testing"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	pdgc "github.com/tikv/pd/client/clients/gc"
)

type verifyGCSafepointTestPDClient struct {
	pdgc.LegacyClientV2
	keyspaceID          uint32
	txnSafePoint        uint64
	gcSafePoint         uint64
	legacySafePoint     uint64
	loadedKeyspace      string
	requestedKeyspaceID uint32
	legacyKeyspaceID    uint32
	gcStateRequested    bool
	closed              bool
}

func (c *verifyGCSafepointTestPDClient) LoadKeyspace(_ context.Context, keyspace string) (*keyspacepb.KeyspaceMeta, error) {
	c.loadedKeyspace = keyspace
	return &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: c.keyspaceID}}, nil
}

func (c *verifyGCSafepointTestPDClient) GetGCStatesClient(keyspaceID uint32) pdgc.GCStatesClient {
	c.gcStateRequested = true
	c.requestedKeyspaceID = keyspaceID
	return &verifyGCSafepointTestGCStatesClient{
		gcState: pdgc.NewGCStateWithoutGCBarriers(
			keyspaceID,
			c.txnSafePoint,
			c.gcSafePoint,
		),
	}
}

func (c *verifyGCSafepointTestPDClient) GetMinServiceSafePointV2(_ context.Context, keyspaceID uint32) (uint64, error) {
	c.legacyKeyspaceID = keyspaceID
	return c.legacySafePoint, nil
}

func (c *verifyGCSafepointTestPDClient) Close() {
	c.closed = true
}

type verifyGCSafepointTestGCStatesClient struct {
	pdgc.GCStatesClient
	gcState pdgc.GCState
}

func (c *verifyGCSafepointTestGCStatesClient) GetGCState(context.Context, ...pdgc.GCStatesAPIOption) (pdgc.GCState, error) {
	return c.gcState, nil
}

func TestVerifyGCSafepointRun(t *testing.T) {
	const keyspace = "essential-v1"
	for _, tc := range []struct {
		name          string
		legacy        bool
		txnTS, wantTS uint64
		readErr       error
		wantErr       string
	}{
		{name: "native transaction safepoint", txnTS: 123, wantTS: 123},
		{name: "legacy minimum service safepoint", legacy: true, txnTS: 123, wantTS: 456},
		{
			name: "snapshot error", txnTS: 123, wantTS: 123,
			readErr: errors.WrapError(errors.ErrMetaListDatabases, context.Canceled), wantErr: "meta store list databases",
		},
		{name: "zero safepoint", wantErr: "safepoint is zero"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &verifyGCSafepointTestPDClient{
				keyspaceID: 42, txnSafePoint: tc.txnTS, gcSafePoint: 100, legacySafePoint: 456,
			}
			o := &verifyGCSafepointOptions{
				keyspace: keyspace, legacySafepoint: tc.legacy, pdClient: client,
				listDatabases: func(_ context.Context, ks string, ts uint64) (int, error) {
					require.NotZero(t, tc.wantTS, "must not read a snapshot at zero")
					require.Equal(t, keyspace, ks)
					require.Equal(t, tc.wantTS, ts)
					return 3, tc.readErr
				},
			}
			cmd := &cobra.Command{}
			cmd.SetContext(t.Context())
			var output bytes.Buffer
			cmd.SetOut(&output)

			err := o.run(cmd)
			require.True(t, client.closed)
			require.Equal(t, keyspace, client.loadedKeyspace)
			if tc.legacy {
				require.Equal(t, client.keyspaceID, client.legacyKeyspaceID)
				require.False(t, client.gcStateRequested)
			} else {
				require.Equal(t, client.keyspaceID, client.requestedKeyspaceID)
				require.Zero(t, client.legacyKeyspaceID)
			}
			if tc.wantTS != 0 {
				require.Contains(t, output.String(), "WARNING: this verification holds no service safepoint")
				require.Contains(t, output.String(), "before the read completes")
			}
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Contains(t, output.String(), "databases: 3")
		})
	}
}

func TestVerifyGCSafepointFlags(t *testing.T) {
	o := &verifyGCSafepointOptions{}
	cmd := &cobra.Command{}
	o.addFlags(cmd)

	require.NoError(t, cmd.ParseFlags([]string{"--legacy-safepoint"}))
	require.True(t, o.legacySafepoint)
}
