// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/node"
	"github.com/stretchr/testify/require"
)

func TestPlacementWaitsAndPrefersOriginalAddress(t *testing.T) {
	self := &node.Info{ID: "new", AdvertiseAddr: "new:8300"}
	old := &node.Info{ID: "old", AdvertiseAddr: "old:8300"}
	now := time.Unix(100, 0)
	var p Placement
	n, bind := p.Select(now, "", self, nil)
	require.Same(t, self, n)
	require.True(t, bind)
	n, bind = p.Select(now, old.AdvertiseAddr, self, map[node.ID]*node.Info{old.ID: old})
	require.Same(t, old, n)
	require.False(t, bind)
	n, _ = p.Select(now, old.AdvertiseAddr, self, nil)
	require.Nil(t, n)
	n, _ = p.Select(now.Add(59*time.Second), old.AdvertiseAddr, self, nil)
	require.Nil(t, n)
	restarted := &node.Info{ID: "restarted", AdvertiseAddr: old.AdvertiseAddr}
	n, bind = p.Select(now.Add(59*time.Second), old.AdvertiseAddr, self, map[node.ID]*node.Info{restarted.ID: restarted})
	require.Same(t, restarted, n)
	require.False(t, bind)
	// Recovery resets the absence timer rather than carrying over an old outage.
	n, _ = p.Select(now.Add(60*time.Second), old.AdvertiseAddr, self, nil)
	require.Nil(t, n)
	n, _ = p.Select(now.Add(119*time.Second), old.AdvertiseAddr, self, nil)
	require.Nil(t, n)
	n, bind = p.Select(now.Add(120*time.Second), old.AdvertiseAddr, self, nil)
	require.Same(t, self, n)
	require.True(t, bind)
}
