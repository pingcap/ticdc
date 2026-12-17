// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package bootstrap

import (
	"context"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
)

// Repository persists into the existing changefeed runtime status and fences
// every mutation by its ownership epoch. It preserves concurrent status fields.
type Repository interface {
	LoadSnapshot(context.Context, common.ChangeFeedID, uint64) (*protocol.State, error)
	SaveSnapshot(context.Context, common.ChangeFeedID, uint64, *protocol.State) error
}
type Capture interface {
	AbortSnapshot(common.ChangeFeedID)
	ApplySnapshot(context.Context, common.ChangeFeedID, uint64, protocol.Spec, protocol.ObjectRef, protocol.Export) (uint64, error)
	DrainSnapshot(context.Context, common.ChangeFeedID, uint64) error
}
type Schema struct {
	TableID int64  `json:"physical_table_id"`
	Data    []byte `json:"table_info"`
}

// InitialDDL is rebuilt at the frozen timestamp, outside the CSE wire format.
type InitialDDL struct {
	Event       *commonEvent.DDLEvent
	PhysicalIDs []int64
}

type SchemaBundle struct {
	InitialDDL []InitialDDL `json:"-"`
	SnapshotTS uint64       `json:"snapshot_ts"`
	Tables     []Schema     `json:"tables"`
	// SQL is absent for the existing Kafka/storage bundle format.
	SQL *SQLSchema `json:"sql,omitempty"`
}

type DatabaseSchema struct {
	Name  string `json:"name"`
	Data  []byte `json:"database_info"`
	Query string `json:"query"`
}

type TableSchema struct {
	Schema  string `json:"schema"`
	Name    string `json:"name"`
	TableID int64  `json:"logical_table_id"`
	Data    []byte `json:"table_info"`
	Query   string `json:"query"`
}

// SQLSchema retains full logical metadata separately from physical decode spans.
type SQLSchema struct {
	Databases []DatabaseSchema `json:"databases"`
	Tables    []TableSchema    `json:"tables"`
}
