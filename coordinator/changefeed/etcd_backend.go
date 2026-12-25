// Copyright 2024 PingCAP, Inc.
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

package changefeed

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	cerror "github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/etcd"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// EtcdBackend is the changefeed meta store using etcd as the storage
// todo: compares when commit transaction
type EtcdBackend struct {
	etcdClient etcd.CDCEtcdClient
}

// NewEtcdBackend creates a EtcdBackend
func NewEtcdBackend(etcdClient etcd.CDCEtcdClient) *EtcdBackend {
	b := &EtcdBackend{
		etcdClient: etcdClient,
	}
	return b
}

func (b *EtcdBackend) GetAllChangefeeds(ctx context.Context) (map[common.ChangeFeedID]*ChangefeedMetaWrapper, error) {
	_, kvStatus, kvInfo, err := b.etcdClient.GetChangefeedInfoAndStatus(ctx)
	if err != nil {
		return nil, err
	}

	statusMap := make(map[common.ChangeFeedDisplayName]*config.ChangeFeedStatus)
	cfMap := make(map[common.ChangeFeedID]*ChangefeedMetaWrapper)

	for key, kv := range kvStatus {
		status := &config.ChangeFeedStatus{}
		err = status.Unmarshal(kv.Value)
		if err != nil {
			log.Warn("failed to unmarshal change feed Status, ignore",
				zap.Any("key", key), zap.Error(err))
			continue
		}
		statusMap[key] = status
	}

	for key, kv := range kvInfo {
		detail := &config.ChangeFeedInfo{}
		err = detail.Unmarshal(kv.Value)
		if err != nil {
			log.Warn("failed to unmarshal change feed Info, ignore",
				zap.Any("key", key), zap.Error(err))
			continue
		}

		// we can not load the changefeed name from the value, it must an old version info
		if detail.ChangefeedID.Name() == "" {
			log.Warn("load a old version change feed Info, migrate it to new version",
				zap.Any("key", key))
			detail.ChangefeedID = common.NewChangeFeedIDWithDisplayName(common.ChangeFeedDisplayName{
				Name:     key.Name,
				Keyspace: key.Keyspace,
			})
			if data, err := detail.Marshal(); err != nil {
				log.Warn("failed to marshal change feed Info, ignore",
					zap.Error(err))
			} else {
				_, _ = b.etcdClient.GetEtcdClient().Put(ctx, string(kv.Key), data)
			}
		}

		cfMap[detail.ChangefeedID] = &ChangefeedMetaWrapper{Info: detail}

	}

	for id, wrapper := range cfMap {
		wrapper.Status = statusMap[id.DisplayName]
	}

	// check the invalid cf without Info, add a new Status
	for id, meta := range cfMap {
		if meta.Status == nil {
			log.Warn("failed to load change feed Status, add a new one")
			status := &config.ChangeFeedStatus{
				CheckpointTs: meta.Info.StartTs,
				Progress:     config.ProgressNone,
			}
			data, err := json.Marshal(status)
			if err != nil {
				log.Warn("failed to marshal change feed Status, ignore", zap.Error(err))
				delete(cfMap, id)
				continue
			}
			_, err = b.etcdClient.GetEtcdClient().Put(ctx, etcd.GetEtcdKeyJob(b.etcdClient.GetClusterID(), id.DisplayName), string(data))
			if err != nil {
				log.Warn("failed to save change feed Status, ignore", zap.Error(err))
				delete(cfMap, id)
				continue
			}
			meta.Status = status
		}
	}

	return cfMap, nil
}

// GetChangefeedInfo returns the latest persisted changefeed info from etcd.
func (b *EtcdBackend) GetChangefeedInfo(ctx context.Context, id common.ChangeFeedID) (*config.ChangeFeedInfo, error) {
	info, err := b.etcdClient.GetChangeFeedInfo(ctx, id.DisplayName)
	if err != nil {
		return nil, errors.Trace(err)
	}
	// Old metadata may not embed ChangefeedID in the value. Keep the backend
	// lookup key as the source of truth so callers can safely use the returned
	// info for validation and in-memory replacement.
	if info.ChangefeedID.Name() == "" {
		info.ChangefeedID = id
	}
	return info, nil
}

func (b *EtcdBackend) CreateChangefeed(ctx context.Context,
	info *config.ChangeFeedInfo,
) error {
	infoKey := etcd.GetEtcdKeyChangeFeedInfo(b.etcdClient.GetClusterID(), info.ChangefeedID.DisplayName)
	infoValue, err := info.Marshal()
	if err != nil {
		return errors.Trace(err)
	}
	status := &config.ChangeFeedStatus{
		CheckpointTs: info.StartTs,
		Progress:     config.ProgressNone,
	}
	jobValue, err := status.Marshal()
	if err != nil {
		return errors.Trace(err)
	}
	jobKey := etcd.GetEtcdKeyJob(b.etcdClient.GetClusterID(), info.ChangefeedID.DisplayName)

	opsThen := []clientv3.Op{}
	opsThen = append(opsThen, clientv3.OpPut(infoKey, infoValue))
	opsThen = append(opsThen, clientv3.OpPut(jobKey, jobValue))

	resp, err := b.etcdClient.GetEtcdClient().Txn(ctx, []clientv3.Cmp{
		clientv3.Compare(clientv3.CreateRevision(infoKey), "=", 0),
		clientv3.Compare(clientv3.CreateRevision(jobKey), "=", 0),
	}, opsThen, []clientv3.Op{})
	if err != nil {
		return errors.Trace(err)
	}
	if !resp.Succeeded {
		err = cerror.ErrMetaOpFailed.GenWithStackByArgs(fmt.Sprintf("create changefeed %s", info.ChangefeedID.Name()))
		return errors.Trace(err)
	}
	return nil
}

func (b *EtcdBackend) UpdateChangefeed(ctx context.Context, info *config.ChangeFeedInfo, checkpointTs uint64, progress config.Progress) error {
	infoKey := etcd.GetEtcdKeyChangeFeedInfo(b.etcdClient.GetClusterID(), info.ChangefeedID.DisplayName)
	newStr, err := info.Marshal()
	if err != nil {
		return errors.Trace(err)
	}
	for range 20 {
		status, revision, err := b.etcdClient.GetChangeFeedStatus(ctx, info.ChangefeedID)
		if err != nil {
			return errors.Trace(err)
		}
		status.CheckpointTs = checkpointTs
		status.Progress = progress
		statusStr, err := status.Marshal()
		if err != nil {
			return err
		}
		jobKey := etcd.GetEtcdKeyJob(b.etcdClient.GetClusterID(), info.ChangefeedID.DisplayName)
		resp, err := b.etcdClient.GetEtcdClient().Txn(ctx,
			[]clientv3.Cmp{clientv3.Compare(clientv3.ModRevision(jobKey), "=", revision)},
			[]clientv3.Op{clientv3.OpPut(infoKey, newStr), clientv3.OpPut(jobKey, statusStr)}, nil)
		if err != nil {
			return errors.Trace(err)
		}
		if resp.Succeeded {
			return nil
		}
	}
	return cerror.ErrMetaOpFailed.GenWithStackByArgs("update changefeed status contention")
}

// FinishInit acknowledges initialization without overwriting status
// or metadata concurrently changed by pause, resume, removal, or another owner.
func (b *EtcdBackend) FinishInit(
	ctx context.Context, id common.ChangeFeedID, epoch uint64,
) (*config.ChangeFeedInfo, error) {
	key := etcd.GetEtcdKeyChangeFeedInfo(b.etcdClient.GetClusterID(), id.DisplayName)
	resp, err := b.etcdClient.GetEtcdClient().Get(ctx, key)
	if err != nil {
		return nil, cerror.WrapError(cerror.ErrPDEtcdAPIError, err)
	}
	if len(resp.Kvs) == 0 {
		return nil, nil
	}
	info := &config.ChangeFeedInfo{}
	if err := info.Unmarshal(resp.Kvs[0].Value); err != nil {
		return nil, err
	}
	if info.ChangefeedID != id || info.Epoch != epoch {
		return nil, nil
	}
	if info.BootstrapPending == nil || !*info.BootstrapPending {
		return info, nil
	}
	info.BootstrapPending = nil
	value, err := info.Marshal()
	if err != nil {
		return nil, err
	}
	txn, err := b.etcdClient.GetEtcdClient().Txn(ctx,
		[]clientv3.Cmp{clientv3.Compare(clientv3.ModRevision(key), "=", resp.Kvs[0].ModRevision)},
		[]clientv3.Op{clientv3.OpPut(key, value)}, nil)
	if err != nil {
		return nil, cerror.WrapError(cerror.ErrPDEtcdAPIError, err)
	}
	if !txn.Succeeded {
		return nil, cerror.ErrMetaOpFailed.GenWithStackByArgs("acknowledge changefeed bootstrap")
	}
	return info, nil
}

// BumpChangefeedEpoch atomically persists a strictly newer ownership epoch.
// It can optionally update status in the same transaction so state changes and
// the new owner fence are observed together after coordinator failover.
func (b *EtcdBackend) BumpChangefeedEpoch(
	ctx context.Context,
	id common.ChangeFeedID,
	candidateEpoch uint64,
	options EpochBumpOptions,
) (*config.ChangeFeedInfo, error) {
	// The epoch bump must be serialized at the persisted metadata boundary.
	// Otherwise independent in-memory bumps can generate the same epoch or
	// overwrite a newer epoch written by another coordinator.
	const (
		bumpEpochMaxRetries = 10
		bumpEpochRetryDelay = 25 * time.Millisecond
	)
	infoKey := etcd.GetEtcdKeyChangeFeedInfo(b.etcdClient.GetClusterID(), id.DisplayName)

	for range bumpEpochMaxRetries {
		infoResp, err := b.etcdClient.GetEtcdClient().Get(ctx, infoKey)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if len(infoResp.Kvs) == 0 {
			return nil, errors.Trace(cerror.ErrChangeFeedNotExists.GenWithStackByArgs(id.Name()))
		}

		info := &config.ChangeFeedInfo{}
		if err := info.Unmarshal(infoResp.Kvs[0].Value); err != nil {
			return nil, errors.Trace(err)
		}
		if info.ChangefeedID.Name() == "" {
			info.ChangefeedID = id
		}
		// Keep compatibility defaults when the bumped info replaces the
		// coordinator's in-memory copy after an upgrade.
		info.VerifyAndComplete()
		epoch, err := common.AdvanceChangefeedEpoch(candidateEpoch, info.Epoch)
		if err != nil {
			return nil, errors.Trace(err)
		}
		info.Epoch = epoch
		if options.State != nil {
			info.State = *options.State
		}
		if options.UpdateError {
			info.Error = options.Error
		}
		infoValue, err := info.Marshal()
		if err != nil {
			return nil, errors.Trace(err)
		}

		if !options.UpdateStatus {
			putResp, err := b.etcdClient.GetEtcdClient().Txn(ctx,
				[]clientv3.Cmp{
					clientv3.Compare(clientv3.ModRevision(infoKey), "=", infoResp.Kvs[0].ModRevision),
				},
				[]clientv3.Op{
					clientv3.OpPut(infoKey, infoValue),
				},
				[]clientv3.Op{})
			if err != nil {
				return nil, errors.Trace(err)
			}
			if putResp.Succeeded {
				return info, nil
			}

			select {
			case <-ctx.Done():
				return nil, errors.Trace(ctx.Err())
			case <-time.After(bumpEpochRetryDelay):
			}
			continue
		}

		jobKey := etcd.GetEtcdKeyJob(b.etcdClient.GetClusterID(), id.DisplayName)
		status, statusModRevision, err := b.etcdClient.GetChangeFeedStatus(ctx, id)
		if err != nil {
			return nil, errors.Trace(err)
		}
		status.CheckpointTs = options.CheckpointTs
		status.Progress = options.Progress
		statusValue, err := status.Marshal()
		if err != nil {
			return nil, errors.Trace(err)
		}

		putResp, err := b.etcdClient.GetEtcdClient().Txn(ctx,
			[]clientv3.Cmp{
				clientv3.Compare(clientv3.ModRevision(infoKey), "=", infoResp.Kvs[0].ModRevision),
				clientv3.Compare(clientv3.ModRevision(jobKey), "=", statusModRevision),
			},
			[]clientv3.Op{
				clientv3.OpPut(infoKey, infoValue),
				clientv3.OpPut(jobKey, statusValue),
			},
			[]clientv3.Op{})
		if err != nil {
			return nil, errors.Trace(err)
		}
		if putResp.Succeeded {
			return info, nil
		}

		select {
		case <-ctx.Done():
			return nil, errors.Trace(ctx.Err())
		case <-time.After(bumpEpochRetryDelay):
		}
	}

	err := cerror.ErrMetaOpFailed.GenWithStackByArgs(fmt.Sprintf("bump changefeed epoch %s failed", id.Name()))
	return nil, errors.Trace(err)
}

// ResumeChangefeed persists the resumed state with a new owner epoch.
func (b *EtcdBackend) ResumeChangefeed(
	ctx context.Context,
	id common.ChangeFeedID,
	candidateEpoch uint64,
	checkpointTs uint64,
) (*config.ChangeFeedInfo, error) {
	normalState := config.StateNormal
	return b.BumpChangefeedEpoch(ctx, id, candidateEpoch, EpochBumpOptions{
		CheckpointTs: checkpointTs,
		Progress:     config.ProgressNone,
		UpdateStatus: true,
		State:        &normalState,
		UpdateError:  true,
	})
}

func (b *EtcdBackend) PauseChangefeed(ctx context.Context, id common.ChangeFeedID) error {
	infoKey := etcd.GetEtcdKeyChangeFeedInfo(b.etcdClient.GetClusterID(), id.DisplayName)
	jobKey := etcd.GetEtcdKeyJob(b.etcdClient.GetClusterID(), id.DisplayName)
	client := b.etcdClient.GetEtcdClient()
	for range 20 {
		ir, err := client.Get(ctx, infoKey)
		if err != nil {
			return errors.Trace(err)
		}
		if len(ir.Kvs) != 1 {
			return cerror.ErrChangeFeedNotExists.GenWithStackByArgs(id.Name())
		}
		var info config.ChangeFeedInfo
		if err = info.Unmarshal(ir.Kvs[0].Value); err != nil {
			return err
		}
		if info.ChangefeedID != id {
			return cerror.ErrChangeFeedNotExists.GenWithStackByArgs(id.Name())
		}
		status, revision, err := b.etcdClient.GetChangeFeedStatus(ctx, id)
		if err != nil {
			return errors.Trace(err)
		}
		info.State = config.StateStopped
		status.Progress = config.ProgressStopping
		iv, err := info.Marshal()
		if err != nil {
			return err
		}
		sv, err := status.Marshal()
		if err != nil {
			return err
		}
		resp, err := client.Txn(ctx, []clientv3.Cmp{
			clientv3.Compare(clientv3.ModRevision(infoKey), "=", ir.Kvs[0].ModRevision),
			clientv3.Compare(clientv3.ModRevision(jobKey), "=", revision),
		}, []clientv3.Op{clientv3.OpPut(infoKey, iv), clientv3.OpPut(jobKey, sv)}, nil)
		if err != nil {
			return errors.Trace(err)
		}
		if resp.Succeeded {
			return nil
		}
	}
	return cerror.ErrMetaOpFailed.GenWithStackByArgs("pause changefeed contention")
}

func (b *EtcdBackend) DeleteChangefeed(ctx context.Context,
	changefeedID common.ChangeFeedID,
) error {
	infoKey := etcd.GetEtcdKeyChangeFeedInfo(b.etcdClient.GetClusterID(), changefeedID.DisplayName)
	jobKey := etcd.GetEtcdKeyJob(b.etcdClient.GetClusterID(), changefeedID.DisplayName)
	opsThen := []clientv3.Op{}
	opsThen = append(opsThen, clientv3.OpDelete(infoKey))
	opsThen = append(opsThen, clientv3.OpDelete(jobKey))
	resp, err := b.etcdClient.GetEtcdClient().Txn(ctx, []clientv3.Cmp{}, opsThen, []clientv3.Op{})
	if err != nil {
		return errors.Trace(err)
	}
	if !resp.Succeeded {
		err = cerror.ErrMetaOpFailed.GenWithStackByArgs(fmt.Sprintf("delete changefeed %s", changefeedID.Name()))
		return errors.Trace(err)
	}
	return nil
}

func (b *EtcdBackend) SetChangefeedProgress(ctx context.Context, id common.ChangeFeedID, progress config.Progress) error {
	// SetChangefeedProgress uses etcd ModRevision compare-and-swap (CAS) to avoid
	// overwriting a newer checkpointTs written by the checkpoint updater.
	//
	// The checkpoint updater writes the same key periodically. If it updates the key
	// between our Get and Txn, the compare fails and we must retry; otherwise
	// user-facing APIs like "changefeed remove/pause" can flake with ErrMetaOpFailed.
	const (
		setProgressMaxRetries = 10
		setProgressRetryDelay = 25 * time.Millisecond
	)
	for attempt := 0; attempt < setProgressMaxRetries; attempt++ {
		status, modVersion, err := b.etcdClient.GetChangeFeedStatus(ctx, id)
		if err != nil {
			return errors.Trace(err)
		}
		if status.Progress == progress {
			// Another goroutine (or a previous retry) already persisted the desired progress.
			return nil
		}
		if progress == config.ProgressNone && status.Progress == config.ProgressRemoving {
			// ProgressRemoving is a durable removal intent and must not be cleared.
			return nil
		}

		status.Progress = progress
		jobValue, err := status.Marshal()
		if err != nil {
			return errors.Trace(err)
		}
		jobKey := etcd.GetEtcdKeyJob(b.etcdClient.GetClusterID(), id.DisplayName)
		putResp, err := b.etcdClient.GetEtcdClient().Txn(ctx,
			[]clientv3.Cmp{clientv3.Compare(clientv3.ModRevision(jobKey), "=", modVersion)},
			[]clientv3.Op{clientv3.OpPut(jobKey, jobValue)},
			[]clientv3.Op{})
		if err != nil {
			return errors.Trace(err)
		}
		if putResp.Succeeded {
			return nil
		}

		// Retry unless the caller's context is done.
		select {
		case <-ctx.Done():
			return errors.Trace(ctx.Err())
		case <-time.After(setProgressRetryDelay):
		}
	}

	err := cerror.ErrMetaOpFailed.GenWithStackByArgs(fmt.Sprintf("update changefeed to %s-%d", id.DisplayName, progress))
	return errors.Trace(err)
}

func (b *EtcdBackend) UpdateChangefeedCheckpointTs(ctx context.Context, cps map[common.ChangeFeedID]uint64) error {
	ids := make([]common.ChangeFeedID, 0, len(cps))
	for id := range cps {
		ids = append(ids, id)
	}
	client := b.etcdClient.GetEtcdClient()
	cluster := b.etcdClient.GetClusterID()
	for start := 0; start < len(ids); start += 128 {
		batch := ids[start:min(start+128, len(ids))]
		reads := make([]clientv3.Op, len(batch))
		for i, id := range batch {
			reads[i] = clientv3.OpGet(etcd.GetEtcdKeyJob(cluster, id.DisplayName))
		}
		saved := false
		for range 20 {
			// Read the whole batch at one revision, including on CAS retries.
			current, err := client.Txn(ctx, nil, reads, nil)
			if err != nil {
				return cerror.WrapError(cerror.ErrPDEtcdAPIError, err)
			}
			if len(current.Responses) != len(batch) {
				return cerror.ErrMetaOpFailed.GenWithStackByArgs("incomplete checkpoint batch")
			}
			ops := make([]clientv3.Op, 0, len(batch))
			comparisons := make([]clientv3.Cmp, 0, len(batch))
			for i, id := range batch {
				kvs := current.Responses[i].GetResponseRange().GetKvs()
				if len(kvs) != 1 {
					return cerror.ErrChangeFeedNotExists.GenWithStackByArgs(id.Name())
				}
				var status config.ChangeFeedStatus
				if err := status.Unmarshal(kvs[0].Value); err != nil {
					return err
				}
				status.CheckpointTs = max(status.CheckpointTs, cps[id])
				value, err := status.Marshal()
				if err != nil {
					return err
				}
				key := string(reads[i].KeyBytes())
				comparisons = append(comparisons, clientv3.Compare(clientv3.ModRevision(key), "=", kvs[0].ModRevision))
				ops = append(ops, clientv3.OpPut(key, value))
			}
			response, err := client.Txn(ctx, comparisons, ops, nil)
			if err != nil {
				return cerror.WrapError(cerror.ErrPDEtcdAPIError, err)
			}
			if response.Succeeded {
				saved = true
				break
			}
		}
		if !saved {
			return cerror.ErrMetaOpFailed.GenWithStackByArgs("checkpoint CAS contention")
		}
	}
	return nil
}

func logEtcdOps(ops []clientv3.Op, committed bool) {
	if committed && (log.GetLevel() != zapcore.DebugLevel || len(ops) == 0) {
		return
	}
	logFn := log.Debug
	if !committed {
		logFn = log.Info
	}
	logFn("[etcd] ==========Update State to ETCD==========")
	for _, op := range ops {
		if op.IsDelete() {
			logFn("[etcd] delete key", zap.ByteString("key", op.KeyBytes()))
		} else {
			logFn("[etcd] put key", zap.ByteString("key", op.KeyBytes()))
		}
	}
	logFn("[etcd] ============State Commit=============", zap.Bool("committed", committed))
}
