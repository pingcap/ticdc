// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"time"

	"github.com/pingcap/ticdc/pkg/node"
)

const executorUnavailableTimeout = 60 * time.Second

// Placement uses stable advertised addresses so a restarted process can adopt
// its own local files even though its capture ID changed. It belongs to one
// maintainer attempt; a fresh maintainer waits a full grace period again.
type Placement struct{ unavailableSince time.Time }

func (p *Placement) Select(now time.Time, bound string, self *node.Info, alive map[node.ID]*node.Info) (*node.Info, bool) {
	if bound == "" {
		p.unavailableSince = time.Time{}
		return self, true
	}
	for _, n := range alive {
		if n.AdvertiseAddr == bound {
			p.unavailableSince = time.Time{}
			return n, false
		}
	}
	if p.unavailableSince.IsZero() {
		p.unavailableSince = now
	}
	if now.Sub(p.unavailableSince) < executorUnavailableTimeout {
		return nil, false
	}
	return self, true
}
