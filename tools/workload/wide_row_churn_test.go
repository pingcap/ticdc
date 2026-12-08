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

package main

import (
	"context"
	"database/sql/driver"
	"flag"
	"math/rand/v2"
	"os"
	"regexp"
	"strconv"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestPrepareStartRowFlags(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    []string
		start   uint64
		wantErr bool
	}{
		{name: "default"},
		{name: "resume", args: []string{"-prepare-start-row", "3"}, start: 3},
		{name: "already complete", args: []string{"-prepare-start-row", "10"}, start: 10},
		{name: "past end", args: []string{"-prepare-start-row", "11"}, wantErr: true},
		{name: "write action", args: []string{"-action", "write", "-prepare-start-row", "3"}, wantErr: true},
		{name: "other workload", args: []string{"-workload-type", "sysbench", "-prepare-start-row", "3"}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			previousFlags, previousArgs := flag.CommandLine, os.Args
			t.Cleanup(func() { flag.CommandLine, os.Args = previousFlags, previousArgs })
			flag.CommandLine = flag.NewFlagSet("workload", flag.ContinueOnError)
			os.Args = append([]string{"workload", "-workload-type", "wide_row_churn", "-total-row-count", "10"}, tc.args...)
			config := NewWorkloadConfig()
			err := config.ParseFlags()
			if tc.wantErr {
				require.ErrorContains(t, err, "prepare-start-row")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.start, config.PrepareStartRow)
		})
	}
}

func TestWriteInsertBatchSizeFlags(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    []string
		batch   int
		wantErr bool
	}{
		{name: "default", batch: 1},
		{name: "batch", args: []string{"-write-insert-batch-size", "16"}, batch: 16},
		{name: "parameter limit", args: []string{"-write-insert-batch-size", strconv.Itoa(churnMaxInsertBatch)}, batch: churnMaxInsertBatch},
		{name: "zero", args: []string{"-write-insert-batch-size", "0"}, wantErr: true},
		{name: "negative", args: []string{"-write-insert-batch-size", "-1"}, wantErr: true},
		{name: "too large", args: []string{"-write-insert-batch-size", strconv.Itoa(churnMaxInsertBatch + 1)}, wantErr: true},
		{name: "prepare", args: []string{"-action", "prepare", "-write-insert-batch-size", "16"}, wantErr: true},
		{name: "other workload", args: []string{"-workload-type", "sysbench", "-write-insert-batch-size", "16"}, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			previousFlags, previousArgs := flag.CommandLine, os.Args
			t.Cleanup(func() { flag.CommandLine, os.Args = previousFlags, previousArgs })
			flag.CommandLine = flag.NewFlagSet("workload", flag.ContinueOnError)
			os.Args = append([]string{"workload", "-workload-type", "wide_row_churn", "-action", "write"}, tc.args...)
			config := NewWorkloadConfig()
			err := config.ParseFlags()
			if tc.wantErr {
				require.ErrorContains(t, err, "write-insert-batch-size")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.batch, config.WriteInsertBatchSize)
		})
	}
}

func TestWriteInsertBatchPreservesRowMix(t *testing.T) {
	for _, batch := range []int{1, 8, 16, 128, churnMaxInsertBatch} {
		t.Run(strconv.Itoa(batch), func(t *testing.T) {
			var statements [4]int
			for draw := range 260 + 45*batch {
				statements[churnWriteOperation(draw, batch)]++
			}
			var deleteBatchRows int
			for draw := range 128 {
				deleteBatchRows += churnDeleteBatch(draw)
			}
			// Integrate over the delete-batch distribution, including the rare 100-row batch.
			inserts := statements[churnInsert] * batch * 128
			deletes := statements[churnDelete] * deleteBatchRows
			require.Positive(t, inserts)
			require.Equal(t, inserts*19, deletes*20, "20k inserts should still yield 19k deletes")
			for _, update := range []churnOperation{churnUpdateEventOnly, churnUpdateHiddenAndEvents} {
				require.Equal(t, inserts, statements[update]*128*20, "each update type should remain 1/20 of inserted rows")
			}
		})
	}
}

func TestWriteInsertKeyModeFlags(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    []string
		mode    string
		wantErr string
	}{
		{name: "default", mode: churnInsertKeysRandom},
		{name: "random", args: []string{"-write-insert-key-mode", "random"}, mode: churnInsertKeysRandom},
		{name: "adjacent", args: []string{"-write-insert-key-mode", "adjacent", "-write-insert-batch-size", "16"}, mode: churnInsertKeysAdjacent},
		{name: "invalid mode", args: []string{"-write-insert-key-mode", "invalid"}, wantErr: "write-insert-key-mode"},
		{name: "prepare", args: []string{"-action", "prepare", "-write-insert-key-mode", "adjacent"}, wantErr: "write-insert-key-mode"},
		{name: "other workload", args: []string{"-workload-type", "sysbench", "-write-insert-key-mode", "adjacent"}, wantErr: "write-insert-key-mode"},
		{name: "zero workers", args: []string{"-thread", "0", "-write-insert-key-mode", "adjacent"}, wantErr: "thread"},
		{name: "range too small", args: []string{"-thread", strconv.FormatUint(churnKeyspace, 10), "-write-insert-batch-size", "2", "-write-insert-key-mode", "adjacent"}, wantErr: "key range"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			previousFlags, previousArgs := flag.CommandLine, os.Args
			t.Cleanup(func() { flag.CommandLine, os.Args = previousFlags, previousArgs })
			flag.CommandLine = flag.NewFlagSet("workload", flag.ContinueOnError)
			os.Args = append([]string{"workload", "-workload-type", "wide_row_churn", "-action", "write"}, tc.args...)
			config := NewWorkloadConfig()
			err := config.ParseFlags()
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.mode, config.WriteInsertKeyMode)
		})
	}
}

func TestFillChurnInsertIDs(t *testing.T) {
	for _, mode := range []string{churnInsertKeysRandom, churnInsertKeysAdjacent} {
		for _, tc := range []struct {
			name       string
			start, end uint64
			batch      int
		}{
			{name: "first worker", end: 1024, batch: 16},
			{name: "middle worker", start: 1024, end: 2048, batch: 16},
			{name: "exact fit", start: 127, end: 143, batch: 16},
			{name: "last worker", start: churnKeyspace - 1024, end: churnKeyspace, batch: 16},
			{name: "last slot", start: churnKeyspace - 1, end: churnKeyspace, batch: 1},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(1, 2))
				ids := make([]int64, tc.batch)
				starts := make(map[int64]bool)
				for range 32 {
					fillChurnInsertIDs(rng, ids, tc.start, tc.end, mode)
					starts[ids[0]] = true
					for i, id := range ids {
						require.GreaterOrEqual(t, id, int64(0))
						require.Equal(t, int64(1), id&1, "writes must avoid even prepare keys")
						require.GreaterOrEqual(t, uint64(id)>>1, tc.start)
						require.Less(t, uint64(id)>>1, tc.end, "keys must not cross the worker boundary")
						if mode == churnInsertKeysAdjacent && i > 0 {
							require.Equal(t, int64(2), id-ids[i-1], "one batch must use neighboring odd keys")
						}
					}
				}
				if tc.end-tc.start > uint64(tc.batch) {
					require.Greater(t, len(starts), 1, "successive batches must choose new random positions")
				}
			})
		}
	}
}

// Decode the permuted primary key so expectations assert logical row ordinals.
type prepareRowOrdinal uint64

func (ordinal prepareRowOrdinal) Match(value driver.Value) bool {
	id, ok := value.(int64)
	if !ok || id < 0 || id&1 != 0 {
		return false
	}
	// Multiplicative inverse of 0x9e3779b97f4a7c15 modulo 2^62.
	const inverse = uint64(0x31de83e19937733d)
	return ((uint64(id)>>1)*inverse)%churnKeyspace == uint64(ordinal)
}

func TestPrepareChurnRowsStartOffset(t *testing.T) {
	for _, tc := range []struct {
		name   string
		start  uint64
		end    uint64
		thread int
	}{
		{name: "default partial batch", end: 7, thread: 1},
		{name: "unaligned partial batch", start: 3, end: 10, thread: 1},
		{name: "unaligned complete batches", start: 3, end: 11, thread: 1},
		{name: "less than one batch", start: 8, end: 10, thread: 8},
		{name: "already complete", start: 10, end: 10, thread: 8},
		{name: "keyspace end", start: churnKeyspace - 3, end: churnKeyspace, thread: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			config := NewWorkloadConfig()
			config.PrepareStartRow, config.TotalRowCount = tc.start, tc.end
			config.BatchSize, config.Thread = 4, tc.thread
			prepared := make(map[int]bool)
			var inserted uint64
			for start := tc.start; start < tc.end; start += 4 {
				end := min(start+4, tc.end)
				size := int(end - start)
				query := regexp.QuoteMeta(churnInsertSQL(size, true))
				if !prepared[size] {
					mock.ExpectPrepare(query).WillBeClosed()
					prepared[size] = true
				}
				args := make([]driver.Value, 0, size*churnInsertArgs)
				for i := start; i < end; i++ {
					args = append(args, prepareRowOrdinal(i))
					for range churnInsertArgs - 1 {
						args = append(args, sqlmock.AnyArg())
					}
				}
				// The first batch already exists; subsequent batches insert new rows.
				affected := end - start
				if start == tc.start {
					affected = 0
				}
				inserted += affected
				mock.ExpectExec(query).WithArgs(args...).WillReturnResult(sqlmock.NewResult(0, int64(affected)))
			}
			metrics := &churnMetrics{}
			payloads := []churnPayload{{aux: []byte("aux"), events: []byte("events"), hidden: []byte("hidden"), userID: []byte("user")}}
			require.NoError(t, prepareChurnRows(context.Background(), db, config, payloads, metrics))
			require.Equal(t, tc.end-tc.start, metrics.prepared.Load(), "all requested ordinals must be processed")
			require.Equal(t, inserted, metrics.inserted.Load(), "duplicates must not count as new writes")
			require.NoError(t, mock.ExpectationsWereMet(), strconv.FormatUint(tc.start, 10))
		})
	}
}
