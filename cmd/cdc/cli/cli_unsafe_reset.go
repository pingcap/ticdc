// Copyright 2021 PingCAP, Inc.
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

package cli

import (
	"context"
	"slices"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/ticdc/cmd/cdc/factory"
	"github.com/pingcap/ticdc/cmd/util"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	cerror "github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/etcd"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/spf13/cobra"
	pd "github.com/tikv/pd/client"
)

// unsafeResetOptions defines flags for the `cli unsafe reset` command.
type unsafeResetOptions struct {
	clusterID       string
	legacySafepoint bool
	etcdClient      *etcd.CDCEtcdClientImpl
	pdClient        pd.Client
}

// newUnsafeResetOptions creates new unsafeResetOptions for the `cli unsafe reset` command.
func newUnsafeResetOptions() *unsafeResetOptions {
	return &unsafeResetOptions{}
}

// complete adapts from the command line args to the data and client required.
func (o *unsafeResetOptions) complete(f factory.Factory) (err error) {
	pdClient, err := f.PdClient()
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			pdClient.Close()
		}
	}()

	o.pdClient = pdClient

	etcdClient, err := f.EtcdClient()
	if err != nil {
		return err
	}
	etcdClient.ClusterID = o.clusterID
	o.etcdClient = etcdClient

	return nil
}

func (o *unsafeResetOptions) addFlags(cmd *cobra.Command) {
	cmd.Flags().StringVar(&o.clusterID, "cluster-id", "default", "cdc cluster id")
	if kerneltype.IsNextGen() {
		cmd.Flags().BoolVar(&o.legacySafepoint, "legacy-safepoint", false, "Delete keyspace service safepoints using the legacy PD V2 API")
	}
}

// run runs the `cli unsafe reset` command.
func (o *unsafeResetOptions) run(cmd *cobra.Command) error {
	ctx := cmd.Context()
	defer o.pdClient.Close()
	defer o.etcdClient.Close()

	leases, err := o.etcdClient.GetCaptureLeases(ctx)
	if err != nil {
		return errors.Trace(err)
	}

	var keyspaceNameMap map[string]struct{}
	if kerneltype.IsNextGen() {
		_, infoMap, err := o.etcdClient.GetChangeFeeds(ctx)
		if err != nil {
			return errors.Trace(err)
		}
		keyspaceNameMap = make(map[string]struct{})
		for key := range infoMap {
			keyspaceNameMap[key.Keyspace] = struct{}{}
		}
	}

	err = o.etcdClient.ClearAllCDCInfo(ctx)
	if err != nil {
		return errors.Trace(err)
	}

	err = o.etcdClient.RevokeAllLeases(ctx, leases)
	if err != nil {
		return errors.Trace(err)
	}

	if kerneltype.IsClassic() {
		err := gc.UnifyDeleteGcSafepoint(ctx, o.pdClient, 0, o.etcdClient.GetGCServiceID())
		if err != nil {
			return errors.Trace(err)
		}
	} else if err := o.removeKeyspaceGCBarrier(ctx, o.etcdClient.GetGCServiceID(), keyspaceNameMap); err != nil {
		return err
	}

	cmd.Println("reset and all metadata truncated in PD!")

	return nil
}

// newCmdReset creates the `cli unsafe reset` command.
func newCmdReset(f factory.Factory, commonOptions *unsafeCommonOptions) *cobra.Command {
	o := newUnsafeResetOptions()

	command := &cobra.Command{
		Use:   "reset",
		Short: "Reset the status of the TiCDC cluster, delete all meta data in etcd, confirm that you know what this command will do and use it at your own risk",
		Args:  cobra.NoArgs,
		Run: func(cmd *cobra.Command, args []string) {
			util.CheckErr(commonOptions.confirmMetaDelete(cmd))
			util.CheckErr(o.complete(f))
			util.CheckErr(o.run(cmd))
		},
	}
	o.addFlags(command)

	return command
}

func (o *unsafeResetOptions) removeKeyspaceGCBarrier(ctx context.Context, serviceID string, keyspaceNameMap map[string]struct{}) error {
	var failed []string
	for keyspace := range keyspaceNameMap {
		keyspaceMeta, err := o.pdClient.LoadKeyspace(ctx, keyspace)
		if err != nil {
			failed = append(failed, keyspace+" (lookup)")
			continue
		}
		err = gc.DeleteKeyspaceGCSafepoint(ctx, o.pdClient, keyspaceMeta.GetId(), serviceID, o.legacySafepoint)
		if err != nil {
			failed = append(failed, keyspace+" (delete)")
		}
	}
	if len(failed) > 0 {
		slices.Sort(failed)
		return cerror.ErrDeleteServiceSafepointFailed.GenWithStack(
			"CDC metadata was cleared, but GC cleanup failed for service %s in keyspaces %s",
			serviceID, strings.Join(failed, ", "))
	}
	return nil
}
