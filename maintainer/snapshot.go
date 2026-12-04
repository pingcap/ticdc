// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package maintainer

import (
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/snapshot"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
)

func (m *Maintainer) snapshotBeforeBootstrap() bool {
	if m.info.Config.Snapshot == nil || m.snapshotDone {
		return true
	}
	if m.snapshotRunning {
		return false
	}
	service, ok := appcontext.TryGetService[*snapshot.Service](snapshot.ServiceName)
	if !ok {
		m.handleError(protocol.Invalid("snapshot service unavailable"))
		return false
	}
	m.snapshotRunning = true
	go func() {
		err := service.Bootstrap(m.ctx, m.info.ToChangefeedConfig(), m.controller.keyspaceMeta.ID)
		select {
		case <-m.ctx.Done():
		case m.eventCh.In() <- &Event{changefeedID: m.changefeedID, eventType: EventSnapshotDone, snapshotError: err}:
		}
	}()
	return false
}
