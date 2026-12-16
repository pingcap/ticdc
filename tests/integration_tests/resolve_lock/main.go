// Copyright 2020 PingCAP, Inc.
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
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/coreos/go-semver/semver"
	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/version"
	"github.com/pingcap/ticdc/tests/integration_tests/util"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/store/driver"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util/engine"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	pd "github.com/tikv/pd/client"
	pdopt "github.com/tikv/pd/client/opt"
	"golang.org/x/sync/errgroup"
)

func main() {
	cfg := util.NewConfig()
	err := cfg.Parse(os.Args[1:])
	switch errors.Cause(err) {
	case nil:
	case flag.ErrHelp:
		os.Exit(0)
	default:
		log.S().Errorf("parse cmd flags err %s\n", err)
		os.Exit(2)
	}

	sourceDB, err := util.CreateDB(cfg.SourceDBCfg[0])
	if err != nil {
		log.S().Fatal(err)
	}
	defer func() {
		if err := util.CloseDB(sourceDB); err != nil {
			log.S().Errorf("Failed to close source database: %s\n", err)
		}
	}()
	if err := prepare(sourceDB); err != nil {
		log.S().Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := addLock(ctx, cfg); err != nil {
		log.S().Fatal(err)
	}
	if err := splitLockedTable(sourceDB); err != nil {
		log.S().Fatal(err)
	}
	time.Sleep(12 * time.Second)
	if err := finishMark(sourceDB); err != nil {
		log.S().Fatal(err)
	}
}

func prepare(sourceDB *sql.DB) error {
	sqls := []string{
		"use test;",
		"create table t1 (a int primary key);",
		"split table t1 between (0) and (10000) regions 10;",
		"create table t_shared (a int primary key);",
	}
	for _, sql := range sqls {
		_, err := sourceDB.Exec(sql)
		if err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

func splitLockedTable(sourceDB *sql.DB) error {
	_, err := sourceDB.Exec("split table test.t1 between (0) and (20000) regions 20;")
	return errors.Trace(err)
}

func finishMark(sourceDB *sql.DB) error {
	sqls := []string{
		"use test;",
		"insert into t_shared values (20000);",
		"create table finish_mark (a int primary key);",
		"insert into finish_mark value (1);",
		"create table t2 (a int primary key);",
	}
	for _, sql := range sqls {
		_, err := sourceDB.Exec(sql)
		if err != nil {
			return errors.Trace(err)
		}
	}
	return nil
}

func addLock(ctx context.Context, cfg *util.Config) error {
	http.DefaultClient.Timeout = 10 * time.Second

	tableID, err := getTableID(cfg.SourceDBCfg[0].Host, "test", "t1")
	if err != nil {
		return errors.Trace(err)
	}

	pdcli, err := pd.NewClientWithContext(
		ctx, "cdc-test-resolve-lock", strings.Split(cfg.PDAddr, ","), pd.SecurityOption{})
	if err != nil {
		return errors.Trace(err)
	}
	defer pdcli.Close()

	driver := driver.TiKVDriver{}
	store, err := driver.Open(fmt.Sprintf("tikv://%s?disableGC=true", cfg.PDAddr))
	if err != nil {
		return errors.Trace(err)
	}

	locker := Locker{
		tableID:   tableID,
		tableSize: 10000,
		lockTTL:   10 * time.Second,
		pdcli:     pdcli,
		kv:        store.(tikv.Storage),
	}
	err = locker.generateLocks(ctx)
	if err != nil {
		return errors.Trace(err)
	}
	log.Info("generateLocks done")

	// The same suite also runs against Next Gen and older Classic releases.
	if os.Getenv("NEXT_GEN") == "1" {
		return nil
	}
	stores, err := pdcli.GetAllStores(ctx, pdopt.WithExcludeTombstone())
	if err != nil {
		return errors.Trace(err)
	}
	for _, s := range stores {
		if engine.IsTiFlash(s) {
			continue
		}
		v, err := semver.NewVersion(version.SanitizeVersion(s.Version))
		if err != nil {
			return errors.Trace(err)
		}
		if v.Major < 9 {
			log.S().Infof("Skipping shared locks on TiKV %s", s.Version)
			return nil
		}
	}
	locker.tableID, err = getTableID(cfg.SourceDBCfg[0].Host, "test", "t_shared")
	if err != nil {
		return errors.Trace(err)
	}
	return locker.generateSharedLocks(ctx)
}

// The first 1024 holders end partway through row 12. Checkpoint repair must
// scan past the live readers to reach the short-lived Put on row 10000.
func (c *Locker) generateSharedLocks(ctx context.Context) error {
	prefix := tablecodec.GenTableRecordPrefix(c.tableID)
	first := tablecodec.EncodeRecordKey(prefix, kv.IntHandle(0))
	marker := tablecodec.EncodeRecordKey(prefix, kv.IntHandle(20000))

	group, groupCtx := errgroup.WithContext(ctx)
	for rowID := range 16 {
		key := tablecodec.EncodeRecordKey(prefix, kv.IntHandle(rowID))
		group.Go(func() error {
			for range 80 {
				physical, logical, err := c.pdcli.GetTS(groupCtx)
				if err != nil {
					return errors.Trace(err)
				}
				ts := oracle.ComposeTS(physical, logical)
				req := tikvrpc.NewRequest(tikvrpc.CmdPessimisticLock, &kvrpcpb.PessimisticLockRequest{
					Mutations:    []*kvrpcpb.Mutation{{Op: kvrpcpb.Op_SharedPessimisticLock, Key: key}},
					PrimaryLock:  key,
					StartVersion: ts,
					ForUpdateTs:  ts,
					LockTtl:      uint64((5 * time.Minute).Milliseconds()),
					IsFirstLock:  true,
				})
				bo := tikv.NewBackoffer(groupCtx, 20000)
				for {
					loc, err := c.kv.GetRegionCache().LocateKey(bo, key)
					if err != nil {
						return errors.Trace(err)
					}
					if !loc.Contains(first) || !loc.Contains(marker) {
						return errors.New("t_shared readers, Put and marker must be in one region")
					}
					resp, err := c.kv.SendReq(bo, req, loc.Region, 20*time.Second)
					if err != nil {
						return errors.Trace(err)
					}
					if resp == nil || resp.Resp == nil {
						return errors.New("shared lock response body missing")
					}
					lock := resp.Resp.(*kvrpcpb.PessimisticLockResponse)
					if lock.RegionError != nil {
						if err := bo.Backoff(tikv.BoRegionMiss(), errors.New(lock.RegionError.String())); err != nil {
							return errors.Trace(err)
						}
						continue
					}
					if len(lock.Errors) > 0 {
						return errors.Errorf("shared lock on row %d failed: %v", rowID, lock.Errors)
					}
					break
				}
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return c.lockKeys(ctx, []int64{10000})
}

// getTableID of the table with specified table name.
func getTableID(dbAddr, dbName, table string) (int64, error) {
	dbStatusAddr := net.JoinHostPort(dbAddr, "10080")
	url := fmt.Sprintf("http://%s/schema/%s/%s", dbStatusAddr, dbName, table)

	resp, err := http.Get(url) // #nosec G107
	if err != nil {
		return 0, errors.Trace(err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, errors.Trace(err)
	}

	if resp.StatusCode != 200 {
		return 0, errors.Errorf("HTTP request to TiDB status reporter returns %v. Body: %v", resp.StatusCode, string(body))
	}

	var data model.TableInfo
	err = json.Unmarshal(body, &data)
	if err != nil {
		return 0, errors.Trace(err)
	}
	return data.ID, nil
}

// Locker leaves locks on a table.
type Locker struct {
	tableID   int64
	tableSize int64
	lockTTL   time.Duration

	pdcli pd.Client
	kv    tikv.Storage
}

// generateLocks sends Prewrite requests to TiKV to generate locks, without committing and rolling back.
func (c *Locker) generateLocks(ctx context.Context) error {
	log.Info("genLock started")

	const maxTxnSize = 1000

	// How many keys should be in the next transaction.
	nextTxnSize := rand.Intn(maxTxnSize) + 1 // 0 is not allowed.

	var batch []int64

	for rowID := int64(0); rowID < c.tableSize; rowID++ {
		batch = append(batch, rowID)
		if len(batch) >= nextTxnSize {
			if err := c.lockKeys(ctx, batch); err != nil {
				return errors.Annotate(err, "lock keys failed")
			}
			batch = batch[:0]
			nextTxnSize = rand.Intn(maxTxnSize) + 1
		}
	}
	if len(batch) > 0 {
		if err := c.lockKeys(ctx, batch); err != nil {
			return errors.Annotate(err, "lock keys failed")
		}
	}
	log.Info("genLock done")
	return nil
}

func (c *Locker) lockKeys(ctx context.Context, rowIDs []int64) error {
	keys := make([][]byte, 0, len(rowIDs))

	keyPrefix := tablecodec.GenTableRecordPrefix(c.tableID)
	for _, rowID := range rowIDs {
		key := tablecodec.EncodeRecordKey(keyPrefix, kv.IntHandle(rowID))
		keys = append(keys, key)
	}

	primary := keys[0]

	for len(keys) > 0 {
		lockedKeys, err := c.lockBatch(ctx, keys, primary)
		if err != nil {
			return errors.Trace(err)
		}
		keys = keys[lockedKeys:]
	}
	return nil
}

func (c *Locker) lockBatch(ctx context.Context, keys [][]byte, primary []byte) (int, error) {
	const maxBatchSize = 16 * 1024

	// TiKV client doesn't expose Prewrite interface directly. We need to manually locate the region and send the
	// Prewrite requests.

	bo := tikv.NewBackoffer(ctx, 20000)
	for {
		loc, err := c.kv.GetRegionCache().LocateKey(bo, keys[0])
		if err != nil {
			return 0, errors.Trace(err)
		}

		// Get a timestamp to use as the startTs
		physical, logical, err := c.pdcli.GetTS(ctx)
		if err != nil {
			return 0, errors.Trace(err)
		}
		startTs := oracle.ComposeTS(physical, logical)

		// Pick a batch of keys and make up the mutations
		var mutations []*kvrpcpb.Mutation
		batchSize := 0

		for _, key := range keys {
			if len(loc.EndKey) > 0 && bytes.Compare(key, loc.EndKey) >= 0 {
				break
			}
			if bytes.Compare(key, loc.StartKey) < 0 {
				break
			}

			value := randStr()
			mutations = append(mutations, &kvrpcpb.Mutation{
				Op:    kvrpcpb.Op_Put,
				Key:   key,
				Value: []byte(value),
			})
			batchSize += len(key) + len(value)

			if batchSize >= maxBatchSize {
				break
			}
		}

		lockedKeys := len(mutations)
		if lockedKeys == 0 {
			return 0, nil
		}

		prewrite := &kvrpcpb.PrewriteRequest{
			Mutations:    mutations,
			PrimaryLock:  primary,
			StartVersion: startTs,
			LockTtl:      uint64(c.lockTTL.Milliseconds()),
		}
		req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, prewrite)

		// Send the requests
		resp, err := c.kv.SendReq(bo, req, loc.Region, time.Second*20)
		if err != nil {
			return 0, errors.Annotatef(
				err,
				"send request failed. region: %+v [%+q, %+q), keys: %+q",
				loc.Region, loc.StartKey, loc.EndKey, keys[0:lockedKeys])
		}
		regionErr, err := resp.GetRegionError()
		if err != nil {
			return 0, errors.Trace(err)
		}
		if regionErr != nil {
			err = bo.Backoff(tikv.BoRegionMiss(), errors.New(regionErr.String()))
			if err != nil {
				return 0, errors.Trace(err)
			}
			continue
		}

		prewriteResp := resp.Resp
		if prewriteResp == nil {
			return 0, errors.Errorf("response body missing")
		}
		if keyErrs := prewriteResp.(*kvrpcpb.PrewriteResponse).GetErrors(); len(keyErrs) > 0 {
			return 0, errors.Errorf("prewrite failed with key errors: %v", keyErrs)
		}
		return lockedKeys, nil
	}
}

func randStr() string {
	length := rand.Intn(128)
	res := ""
	for i := 0; i < length; i++ {
		res += fmt.Sprintf("a%d", rand.Intn(26))
	}
	return res
}
