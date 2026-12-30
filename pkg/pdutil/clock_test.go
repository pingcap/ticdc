// Copyright 2021 PingCAP, Inc.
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

package pdutil

import (
	"context"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	pd "github.com/tikv/pd/client"
)

// MockPDClient mocks pd.Client to facilitate unit testing.
type MockPDClient struct {
	pd.Client
	getTS func(context.Context) (int64, int64, error)
}

// GetTS implements pd.Client.GetTS.
func (m *MockPDClient) GetTS(ctx context.Context) (int64, int64, error) {
	if m.getTS != nil {
		return m.getTS(ctx)
	}
	return oracle.GetPhysical(time.Now()), 0, nil
}

func TestTimeFromPD(t *testing.T) {
	t.Parallel()
	mockPDClient := &MockPDClient{}
	clock, err := NewClock(context.Background(), mockPDClient)
	require.NoError(t, err)

	go clock.Run(context.Background())
	defer clock.Close()
	time.Sleep(1 * time.Second)

	t1 := clock.CurrentTime()

	time.Sleep(400 * time.Millisecond)
	// assume that the gc safe point updated one hour ago
	t2 := clock.CurrentTime()
	// should return new time
	require.NotEqual(t, t1, t2)
}

func TestEventTimeAndProcessingTime(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mockPDClient := &MockPDClient{}
	clock, err := NewClock(ctx, mockPDClient)
	require.NoError(t, err)

	// Disable update in test by setting a very long update interval.
	clock.updateInterval = time.Hour
	go clock.Run(ctx)
	defer clock.Close()

	sleep := time.Second
	time.Sleep(sleep)
	t1 := clock.CurrentTime()
	now := time.Now()
	require.Nil(t, err)
	require.Less(t, now.Sub(t1), sleep/2)
}

func TestCurrentTS(t *testing.T) {
	t.Parallel()
	mockPDClient := &MockPDClient{}
	clock, err := NewClock(context.Background(), mockPDClient)
	require.NoError(t, err)

	go clock.Run(context.Background())
	defer clock.Close()
	time.Sleep(1 * time.Second)

	// Get the first timestamp
	ts1 := clock.CurrentTS()
	physical1 := oracle.ExtractPhysical(ts1)
	logical1 := oracle.ExtractLogical(ts1)

	// Wait for 100ms
	time.Sleep(100 * time.Millisecond)

	// Get the second timestamp
	ts2 := clock.CurrentTS()
	physical2 := oracle.ExtractPhysical(ts2)
	logical2 := oracle.ExtractLogical(ts2)

	// Verify:
	// 1. Logical timestamp should remain unchanged
	require.Equal(t, logical1, logical2)

	// 2. The second physical timestamp should be approximately 100ms later than the first
	// Allow 10ms error range
	diff := physical2 - physical1
	require.InDelta(t, 100, diff, 10)
}

func TestNewClockRetryAndClose(t *testing.T) {
	t.Parallel()

	calls := 0
	pdClient := &MockPDClient{
		getTS: func(context.Context) (int64, int64, error) {
			calls++
			if calls <= 2 {
				return 0, 0, errors.New("requested pd is not leader of cluster")
			}
			return oracle.GetPhysical(time.Now()), 0, nil
		},
	}

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	c, err := NewClock(canceledCtx, pdClient)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, c)
	require.Zero(t, calls)

	c, err = NewClock(t.Context(), pdClient)
	require.NoError(t, err)
	require.Equal(t, 3, calls)

	require.NotPanics(t, func() {
		c.Close()
		c.Close()
	})
	c.Run(t.Context())
	require.Nil(t, c.cancel)
	require.NotPanics(t, c.Close)

	running, err := NewClock(t.Context(), &MockPDClient{})
	require.NoError(t, err)
	running.Run(t.Context())
	running.Run(t.Context())
	require.NotPanics(t, func() {
		running.Close()
		running.Close()
	})
	select {
	case <-running.stopCh:
	default:
		t.Fatal("expected stopCh to be closed after Close")
	}
}
