// Copyright 2025 PingCAP, Inc.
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
	"flag"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/errors"
)

var errInvalidPrepareStartRow = errors.Normalize("prepare-start-row (%d) requires wide_row_churn prepare and must not exceed total-row-count (%d)")

var errInvalidWriteInsertBatchSize = errors.Normalize("write-insert-batch-size (%d) requires wide_row_churn write and must be between 1 and %d")

var errInvalidWriteInsertKeyMode = errors.Normalize("write-insert-key-mode (%s) requires wide_row_churn write and must be random or adjacent")

var errWriteInsertRangeTooSmall = errors.Normalize("write-insert-batch-size (%d) exceeds the smallest key range with %d workers")

// WorkloadConfig saves all the configurations for the workload.
type WorkloadConfig struct {
	// Database related
	DBHost     string
	DBPort     int
	DBUser     string
	DBPassword string
	DBName     string
	DBPrefix   string
	DBNum      int

	// Workload related
	WorkloadType    string
	TableCount      int
	TableStartIndex int
	Thread          int
	BatchSize       int
	// BatchInTxn wraps each batch in one explicit transaction (BEGIN/COMMIT).
	BatchInTxn          bool
	TotalRowCount       uint64
	PercentageForUpdate float64
	PercentageForDelete float64

	// Action control
	Action          string
	SkipCreateTable bool
	OnlyDDL         bool
	OnlyDML         bool

	// DDL related
	DDLConfigPath string
	DDLWorker     int
	DDLTimeout    time.Duration

	// Special workload config
	RowSize       int
	LargeRowSize  int
	LargeRowRatio float64
	// Only for bankupdate workload
	UpdateLargeColumnSize int
	// For sysbench workload
	RangeNum int
	// For the wide_row_churn workload
	PreSplitRegions      int
	PrepareStartRow      uint64
	WriteInsertBatchSize int
	WriteInsertKeyMode   string

	// Partition related
	Partitioned bool

	// Log related
	LogFile  string
	LogLevel string
}

// NewWorkloadConfig creates a new config with default values.
func NewWorkloadConfig() *WorkloadConfig {
	return &WorkloadConfig{
		// Default database config
		DBHost:     "127.0.0.1",
		DBPort:     4000,
		DBUser:     "root",
		DBPassword: "",
		DBName:     "test",
		DBPrefix:   "",
		DBNum:      1,

		// Default workload config
		WorkloadType:        "sysbench",
		TableCount:          1,
		TableStartIndex:     0,
		Thread:              16,
		BatchSize:           10,
		BatchInTxn:          false,
		TotalRowCount:       1000000000,
		PercentageForUpdate: 0,
		PercentageForDelete: 0,

		// Action control
		Action:          "prepare",
		SkipCreateTable: false,
		OnlyDDL:         false,
		OnlyDML:         false,

		// Default ddl config
		DDLConfigPath: "",
		DDLWorker:     1,
		DDLTimeout:    2 * time.Minute,

		// For large row workload
		RowSize:       10240,
		LargeRowSize:  1024 * 1024,
		LargeRowRatio: 0.0,

		// For bankupdate workload
		UpdateLargeColumnSize: 1024,

		// For sysbench workload
		RangeNum: 5,
		// For wide_row_churn workload
		WriteInsertBatchSize: 1,
		WriteInsertKeyMode:   churnInsertKeysRandom,

		// Partition related
		Partitioned: true,

		// Log related
		LogFile:  "workload.log",
		LogLevel: "info",
	}
}

// ParseFlags parses command line flags and updates config.
func (c *WorkloadConfig) ParseFlags() error {
	flag.StringVar(&c.DBPrefix, "db-prefix", c.DBPrefix, "the prefix of the database name")
	flag.IntVar(&c.DBNum, "db-num", c.DBNum, "the number of databases")
	flag.IntVar(&c.TableCount, "table-count", c.TableCount, "table count of the workload")
	flag.IntVar(&c.TableStartIndex, "table-start-index", c.TableStartIndex, "table start index, sbtest<index>")
	flag.IntVar(&c.Thread, "thread", c.Thread, "total thread of the workload")
	flag.IntVar(&c.BatchSize, "batch-size", c.BatchSize, "batch size of each insert/update/delete")
	flag.BoolVar(&c.BatchInTxn, "batch-in-txn", c.BatchInTxn, "wrap each batch in one explicit transaction")
	flag.Uint64Var(&c.TotalRowCount, "total-row-count", c.TotalRowCount, "the total row count of the workload, default is 1 billion")
	flag.Float64Var(&c.PercentageForUpdate, "percentage-for-update", c.PercentageForUpdate, "percentage for update: [0, 1.0]")
	flag.Float64Var(&c.PercentageForDelete, "percentage-for-delete", c.PercentageForDelete, "percentage for delete: [0, 1.0]")
	flag.BoolVar(&c.SkipCreateTable, "skip-create-table", c.SkipCreateTable, "do not create tables")
	flag.StringVar(&c.Action, "action", c.Action, "action of the workload: [prepare, insert, update, delete, write, ddl, cleanup]")
	flag.StringVar(&c.WorkloadType, "workload-type", c.WorkloadType, "workload type: [bank, sysbench, large_row, shop_item, uuu, bank2, bank3, bank_update, crawler, dc, wide_table_with_json, wide_row_churn]")
	flag.StringVar(&c.DBHost, "database-host", c.DBHost, "database host")
	flag.StringVar(&c.DBUser, "database-user", c.DBUser, "database user")
	flag.StringVar(&c.DBPassword, "database-password", c.DBPassword, "database password")
	flag.StringVar(&c.DBName, "database-db-name", c.DBName, "database db name")
	flag.IntVar(&c.DBPort, "database-port", c.DBPort, "database port")
	flag.BoolVar(&c.OnlyDDL, "only-ddl", c.OnlyDDL, "run only ddl workload (skip dml workers)")
	flag.BoolVar(&c.OnlyDML, "only-dml", c.OnlyDML, "run only dml workload (skip ddl workers)")
	flag.StringVar(&c.DDLConfigPath, "ddl-config", c.DDLConfigPath, "ddl config file path, must be .toml")
	flag.IntVar(&c.DDLWorker, "ddl-worker", c.DDLWorker, "ddl worker concurrency")
	flag.DurationVar(&c.DDLTimeout, "ddl-timeout", c.DDLTimeout, "timeout for each ddl statement")
	flag.StringVar(&c.LogFile, "log-file", c.LogFile, "log file path")
	flag.StringVar(&c.LogLevel, "log-level", c.LogLevel, "log file path")
	// For large row workload
	flag.IntVar(&c.RowSize, "row-size", c.RowSize, "the size of each row")
	flag.IntVar(&c.LargeRowSize, "large-row-size", c.LargeRowSize, "the size of the large row")
	flag.Float64Var(&c.LargeRowRatio, "large-ratio", c.LargeRowRatio, "large row ratio in the each transaction")
	flag.IntVar(&c.UpdateLargeColumnSize, "update-large-column-size", c.UpdateLargeColumnSize, "the size of the large column to update")
	// For sysbench workload
	flag.IntVar(&c.RangeNum, "range-num", c.RangeNum, "the number of ranges for sysbench workload")
	// For the wide_row_churn workload
	flag.IntVar(&c.PreSplitRegions, "pre-split-regions", 0, "pre-split node_2425 record and index Regions during prepare")
	flag.Uint64Var(&c.PrepareStartRow, "prepare-start-row", c.PrepareStartRow, "first logical row ordinal for wide_row_churn prepare; total-row-count remains the exclusive end")
	flag.IntVar(&c.WriteInsertBatchSize, "write-insert-batch-size", c.WriteInsertBatchSize, "rows per autocommit INSERT in wide_row_churn write; preserves the DML row mix")
	flag.StringVar(&c.WriteInsertKeyMode, "write-insert-key-mode", c.WriteInsertKeyMode, "wide_row_churn write INSERT keys: random or adjacent within each randomly placed batch")
	// Partition related
	flag.BoolVar(&c.Partitioned, "partitioned", c.Partitioned, "whether to create tables as partitioned tables when the workload supports it")
	flag.BoolVar(&c.Partitioned, "bank3-partitioned", c.Partitioned, "deprecated: use -partitioned")

	flag.Parse()

	// Validate command line arguments
	if flags := flag.Args(); len(flags) > 0 {
		return fmt.Errorf("unparsed flags: %v", flags)
	}

	// Validate percentage constraints
	if c.PercentageForUpdate+c.PercentageForDelete > 1.0 {
		return fmt.Errorf("PercentageForUpdate (%.2f) + PercentageForDelete (%.2f) must be <= 1.0",
			c.PercentageForUpdate, c.PercentageForDelete)
	}

	if c.OnlyDDL && c.OnlyDML {
		return fmt.Errorf("only-ddl and only-dml cannot both be true")
	}
	if c.OnlyDML && c.Action == "ddl" {
		return fmt.Errorf("only-dml cannot be used with -action=ddl")
	}

	// Convenience mode:
	// - only-ddl: force action=ddl.
	if c.OnlyDDL {
		c.Action = "ddl"
	}

	if c.PrepareStartRow != 0 && (c.WorkloadType != wideRowChurn || c.Action != "prepare" || c.PrepareStartRow > c.TotalRowCount) {
		return errInvalidPrepareStartRow.FastGenByArgs(c.PrepareStartRow, c.TotalRowCount)
	}
	if c.WriteInsertBatchSize != 1 && (c.WorkloadType != wideRowChurn || c.Action != "write") {
		return errInvalidWriteInsertBatchSize.FastGenByArgs(c.WriteInsertBatchSize, churnMaxInsertBatch)
	}
	if c.WriteInsertKeyMode != churnInsertKeysRandom && (c.WorkloadType != wideRowChurn || c.Action != "write") {
		return errInvalidWriteInsertKeyMode.FastGenByArgs(c.WriteInsertKeyMode)
	}

	if c.WorkloadType == wideRowChurn {
		rowSize := churnDefaultRowSize
		flag.Visit(func(f *flag.Flag) {
			if f.Name == "row-size" {
				rowSize = c.RowSize
			}
		})
		c.RowSize = rowSize
		return c.validateWideRowChurn()
	}

	dDLConfigPath := strings.TrimSpace(c.DDLConfigPath)
	dDLEnabled := !c.OnlyDML && (c.Action == "ddl" || dDLConfigPath != "")
	if dDLEnabled {
		if dDLConfigPath == "" {
			return fmt.Errorf("ddl requires -ddl-config")
		}
		if c.DDLWorker <= 0 {
			return fmt.Errorf("ddl-worker must be > 0")
		}
		if c.DDLTimeout <= 0 {
			return fmt.Errorf("ddl-timeout must be > 0")
		}
	}

	return nil
}

// NewDBManager creates a new database manager.
func NewDBManager(config *WorkloadConfig) (*DBManager, error) {
	manager := &DBManager{
		Config:    config,
		StmtCache: sync.Map{},
	}

	if err := manager.SetupConnections(); err != nil {
		return nil, err
	}

	return manager, nil
}
