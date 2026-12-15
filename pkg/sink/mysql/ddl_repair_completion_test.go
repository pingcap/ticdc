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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mysql

import (
	"fmt"
	"testing"

	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/stretchr/testify/require"
)

func TestRepairDDLPostconditions(t *testing.T) {
	for _, tc := range []struct {
		name, alter, create string
		complete            bool
	}{
		{"replace same index", "drop index idx, add index idx(v)", "v int, key idx(v)", true},
		{"wrong replacement", "drop index idx, add index idx(v)", "v int, id int, key idx(id)", false},
		{"missing second clause", "drop index idx, add index idx_v(v)", "v int", false},
		{"wrong uniqueness", "drop index idx, add unique index idx_v(v)", "v int, key idx_v(v)", false},
		{"unique synonyms", "drop index idx, add unique key idx_v(v)", "v int, unique index idx_v(v)", true},
		{"prefix matches", "drop index idx, add index idx_v(v(8))", "v varchar(20), key idx_v(v(8))", true},
		{"prefix differs", "drop index idx, add index idx_v(v(8))", "v varchar(20), key idx_v(v(9))", false},
		{"expression matches", "drop index idx, add index idx_v((v+1))", "v int, key idx_v((v+1))", true},
		{"expression differs", "drop index idx, add index idx_v((v+1))", "v int, key idx_v((v+2))", false},
		{"visibility differs", "drop index idx, add index idx_v(v)", "v int, key idx_v(v) invisible", false},
		{"primary acquired", "drop index idx, add primary key(v)", "v int not null, primary key(v)", true},
		{"primary layout hint", "drop index idx, add primary key(v) nonclustered", "v int not null, primary key(v)", true},
		{"primary still present", "drop primary key, add index idx_v(v)", "v int not null, primary key(v), key idx_v(v)", false},
		{"foreign applied", "drop foreign key fk_old, add constraint fk_v foreign key(v) references p(id)", "v int, constraint fk_v foreign key(v) references test.p(id)", true},
		{"foreign wrong target", "drop foreign key fk_old, add constraint fk_v foreign key(v) references p(id)", "v int, constraint fk_v foreign key(v) references q(id)", false},
		{"foreign wrong action", "drop foreign key fk_old, add constraint fk_v foreign key(v) references p(id) on delete cascade", "v int, constraint fk_v foreign key(v) references p(id)", false},
		{"foreign default action", "drop foreign key fk_old, add constraint fk_v foreign key(v) references p(id)", "v int, constraint fk_v foreign key(v) references p(id) on delete restrict on update no action", true},
		{"loss added column", "drop index uk, add column b int", "v int, b int(11) default null", true},
		{"quoted integer", "drop index uk, add column b int not null default 7", "v int, b int(11) not null default '7'", true},
		{"wrong integer", "drop index uk, add column b int default 7", "v int, b int default '8'", false},
		{"string digits", "add column b varchar(10) default '07'", "v int, b varchar(10) default '7'", false},
		{"after", "add column b int after v", "v int,b int,x int", true},
		{"wrong after", "add column b int after v", "v int,x int,b int", false},
		{"first", "add column b int first", "b int,v int", true},
		{"wrong first", "add column b int first", "v int,b int", false},
		{"inline primary", "add column b int primary key", "v int,b int not null,primary key(b)", true},
		{"inline unique", "add column b int unique", "v int,b int,unique key b(b)", true},
		{"wrong inline unique", "add column b int unique", "v int,b int,unique key b(b,v)", false},
		{"loss column missing", "drop index uk, add column b int", "v int", false},
		{"loss column wrong type", "drop index uk, add column b int", "v int, b bigint", false},
		{"loss column wrong default", "drop index uk, add column b int", "v int, b int default 9", false},
		{"column drop applied", "drop column b, add index idx_v(v)", "v int, key idx_v(v)", true},
		{"column drop unapplied", "drop column b, add index idx_v(v)", "v int, b int, key idx_v(v)", false},
		{"loss modified column", "drop index idx, modify column v bigint", "v bigint", true},
		{"loss renamed column", "drop index idx, change column v w int", "w int", true},
		{"loss rename unapplied", "drop index idx, change column v w int", "v int, w int", false},
		{"unverified clause", "drop index idx, auto_increment=200", "v int", false},
		{"anonymous name unproven", "drop index idx, add index (v)", "v int, key v(v)", false},
		{"only scheduling clauses", "algorithm=default, lock=default", "v int", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			complete, err := repairDDLComplete("alter table a "+tc.alter, "create table a ("+tc.create+")", "test")
			require.NoError(t, err)
			require.Equal(t, tc.complete, complete)
		})
	}
}

func TestRepairDDLCompleteRealSchema(t *testing.T) {
	for _, query := range []string{
		"alter table a drop index uk, add index idx_v(v)",
		"alter table a drop index uk, add column b int",
		"alter table a drop index uk, add column b int not null default 7 after id",
		"alter table a drop index uk, add column b int first",
		"alter table a drop index uk, add column b decimal",
		"alter table a drop index uk, add primary key(id) nonclustered",
		"alter table a drop index uk, add constraint fk_v foreign key(v) references p(id)",
	} {
		t.Run(query, func(t *testing.T) {
			h := commonEvent.NewEventTestHelper(t)
			defer h.Close()
			h.Tk().MustExec("use test")
			h.Tk().MustExec("create table p (id int primary key)")
			h.Tk().MustExec("create table a (id int not null, v int, unique key uk(id))")
			before := fmt.Sprint(h.Tk().MustQuery("show create table a").Rows()[0][1])
			complete, err := repairDDLComplete(query, before, "test")
			require.NoError(t, err)
			require.False(t, complete)
			h.Tk().MustExec(query)
			after := fmt.Sprint(h.Tk().MustQuery("show create table a").Rows()[0][1])
			complete, err = repairDDLComplete(query, after, "test")
			require.NoError(t, err)
			require.True(t, complete, after)
		})
	}
}

func TestRepairColumnDefaults(t *testing.T) {
	for _, tc := range []struct {
		queryType, actualType string
		complete              bool
	}{
		{"decimal", "decimal(10,0)", true},
		{"decimal(12)", "decimal(12,0)", true},
		{"numeric", "decimal(10,0)", true},
		{"decimal unsigned", "decimal(10,0) unsigned", true},
		{"decimal zerofill", "decimal(10,0) unsigned zerofill", true},
		{"decimal zerofill", "decimal(10,0) unsigned", false},
		{"int zerofill", "int(10) unsigned zerofill", true},
		{"decimal", "decimal(11,0)", false},
		{"decimal(12)", "decimal(12,2)", false},
		{"decimal unsigned", "decimal(10,0)", false},
		{"char", "char(1)", true},
		{"binary", "binary(1)", true},
		{"bit", "bit(1)", true},
		{"datetime", "datetime(0)", true},
		{"timestamp", "timestamp(0)", true},
		{"time", "time(0)", true},
		{"datetime", "datetime(3)", false},
		{"char", "char(2)", false},
		{"bit", "bit(2)", false},
		{"year", "year(4)", true},
		{"year", "int", false},
		{"float(10,2)", "float(10,3)", false},
	} {
		t.Run(tc.queryType+"/"+tc.actualType, func(t *testing.T) {
			complete, err := repairDDLComplete("alter table a drop index uk, add column b "+tc.queryType,
				"create table a (b "+tc.actualType+")", "test")
			require.NoError(t, err)
			require.Equal(t, tc.complete, complete)
		})
	}
}
