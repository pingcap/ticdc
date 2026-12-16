// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"bytes"
	"context"
	"encoding/json"
	"net/url"
	"sort"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/snapshot/bootstrap"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/tablecodec"
)

// FreezeSchema reads metadata at the backup timestamp directly. It never
// registers tables or versions in the incremental SchemaStore.
func FreezeSchema(
	ctx context.Context,
	storage kv.Storage,
	ts uint64,
	cfg *config.ChangefeedConfig,
) (bootstrap.SchemaBundle, []protocol.Span, error) {
	bundle := bootstrap.SchemaBundle{SnapshotTS: ts}
	uri, err := url.Parse(cfg.SinkURI)
	if err != nil {
		return bundle, nil, protocol.Invalid("invalid snapshot sink URI")
	}
	if config.IsMySQLCompatibleScheme(uri.Scheme) {
		bundle.SQL = &bootstrap.SQLSchema{}
	}
	f, err := filter.NewFilter(cfg.Filter, "", cfg.CaseSensitive, cfg.ForceReplicate)
	if err != nil {
		return bundle, nil, err
	}
	if err := ctx.Err(); err != nil {
		return bundle, nil, protocol.Wrap(err)
	}
	reader := meta.NewReader(storage.GetSnapshot(kv.NewVersion(ts)))
	dbs, err := reader.ListDatabases()
	if err != nil {
		return bundle, nil, protocol.Wrap(err)
	}
	var spans []protocol.Span
	for _, db := range dbs {
		if err := ctx.Err(); err != nil {
			return bundle, nil, protocol.Wrap(err)
		}
		if filter.IsSysSchema(db.Name.O) || f.ShouldIgnoreSchema(db.Name.O) {
			continue
		}
		databaseAdded := false
		err = reader.IterTables(db.ID, func(t *model.TableInfo) error {
			if err := ctx.Err(); err != nil {
				return protocol.Wrap(err)
			}
			if t.Sequence != nil || t.IsView() || f.ShouldIgnoreTable(db.Name.O, t.Name.O) {
				return nil
			}
			table := common.WrapTableInfo(db.Name.O, t)
			if !table.IsEligible(cfg.ForceReplicate) {
				return nil
			}
			if bundle.SQL != nil {
				if !table.HasPKOrNotNullUK {
					return protocol.Invalid("snapshot SQL requires a primary key or non-null unique key")
				}
				logical, err := freezeSQLTable(db, t)
				if err != nil {
					return err
				}
				bundle.SQL.Tables = append(bundle.SQL.Tables, logical)
				if !databaseAdded {
					query, err := renderDDL(db, nil)
					if err != nil {
						return err
					}
					data, err := json.Marshal(db)
					if err != nil {
						return protocol.Wrap(err)
					}
					bundle.SQL.Databases = append(bundle.SQL.Databases, bootstrap.DatabaseSchema{Name: db.Name.O, Data: data, Query: query})
					databaseAdded = true
				}
			}
			data, err := table.Marshal()
			if err != nil {
				return protocol.Wrap(err)
			}
			ids := []int64{t.ID}
			if p := t.GetPartitionInfo(); p != nil {
				ids = nil
				for _, d := range p.Definitions {
					ids = append(ids, d.ID)
				}
			}
			for _, id := range ids {
				start := tablecodec.GenTableRecordPrefix(id)
				end := bytes.Clone(start)
				end[len(end)-1]++
				bundle.Tables = append(bundle.Tables, bootstrap.Schema{TableID: id, Data: data})
				spans = append(spans, protocol.Span{TableID: id, Start: start, End: end})
			}
			return nil
		})
		if err != nil {
			return bundle, nil, protocol.Wrap(err)
		}
	}
	if bundle.SQL != nil {
		sort.Slice(bundle.SQL.Databases, func(i, j int) bool { return bundle.SQL.Databases[i].Name < bundle.SQL.Databases[j].Name })
		sort.Slice(bundle.SQL.Tables, func(i, j int) bool { return bundle.SQL.Tables[i].TableID < bundle.SQL.Tables[j].TableID })
	}
	sort.Slice(bundle.Tables, func(i, j int) bool { return bundle.Tables[i].TableID < bundle.Tables[j].TableID })
	sort.Slice(spans, func(i, j int) bool { return spans[i].TableID < spans[j].TableID })
	return bundle, spans, nil
}
