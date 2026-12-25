// Copyright 2022 PingCAP, Inc.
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

package v2

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/api/middleware"
	"github.com/pingcap/ticdc/downstreamadapter/sink"
	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	"github.com/pingcap/ticdc/downstreamadapter/sink/eventrouter"
	"github.com/pingcap/ticdc/downstreamadapter/sink/helper"
	"github.com/pingcap/ticdc/logservice/schemastore"
	"github.com/pingcap/ticdc/pkg/api"
	"github.com/pingcap/ticdc/pkg/check"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/keyspace"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/ordering"
	"github.com/pingcap/ticdc/pkg/routing"
	"github.com/pingcap/ticdc/pkg/server"
	"github.com/pingcap/ticdc/pkg/snapshot/exporter"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/pkg/version"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/tikv/client-go/v2/oracle"
	pd "github.com/tikv/pd/client"
	"go.uber.org/zap"
)

// validateChangefeedIDParam extracts and validates the changefeed ID from the
// URL path parameter. On failure it writes the error to c and returns false.
func validateChangefeedIDParam(c *gin.Context) (common.ChangeFeedDisplayName, bool) {
	changefeedDisplayName := common.NewChangeFeedDisplayName(c.Param(api.APIOpVarChangefeedID), GetKeyspaceValueWithDefault(c))
	if err := common.ValidateChangefeedID(changefeedDisplayName.Name); err != nil {
		_ = c.Error(errors.ErrAPIInvalidParam.GenWithStack("invalid changefeed_id: %s, %s",
			changefeedDisplayName.Name, err.Error()))
		return common.ChangeFeedDisplayName{}, false
	}
	return changefeedDisplayName, true
}

func genSinkURIInvalidError(sinkURI string, err error) error {
	return errors.WrapError(
		errors.ErrSinkURIInvalid, util.MaskSensitiveDataInURLError(err), util.MaskSensitiveDataInURIForError(sinkURI))
}

// CreateChangefeed handles create changefeed request,
// it returns the changefeed's changefeedInfo that it just created
// CreateChangefeed creates a changefeed
// @Summary Create changefeed
// @Description create a new changefeed
// @Tags changefeed,v2
// @Accept json
// @Produce json
// @Param changefeed body ChangefeedConfig true "changefeed config"
// @Param keyspace query string false "default"
// @Success 200 {object} ChangeFeedInfo
// @Failure 500,400 {object} common.HTTPError
// @Router	/api/v2/changefeeds [post]
func (h *OpenAPIV2) CreateChangefeed(c *gin.Context) {
	ctx := c.Request.Context()
	cfg := &ChangefeedConfig{ReplicaConfig: GetDefaultReplicaConfig()}

	var err error
	if err = c.BindJSON(&cfg); err != nil {
		_ = c.Error(errors.WrapError(errors.ErrAPIInvalidParam, err))
		return
	}

	keyspaceName := GetKeyspaceValueWithDefault(c)
	// We use the keyspace in the query parameter
	cfg.Keyspace = keyspaceName

	var changefeedID common.ChangeFeedID
	if cfg.ID == "" {
		changefeedID = common.NewChangefeedID(keyspaceName)
	} else {
		changefeedID = common.NewChangeFeedIDWithName(cfg.ID, keyspaceName)
	}
	// verify changefeedID
	if err = common.ValidateChangefeedID(changefeedID.Name()); err != nil {
		_ = c.Error(errors.ErrAPIInvalidParam.GenWithStack("invalid changefeed_id: %s, %s", changefeedID.Name(), err.Error()))
		return
	}

	// verify changefeed keyspace
	if err = common.ValidateKeyspace(changefeedID.Keyspace()); err != nil {
		_ = c.Error(errors.ErrAPIInvalidParam.GenWithStack("invalid keyspace: %s", cfg.ID))
		return
	}
	middleware.SetChangefeedOperationTarget(c, changefeedID.Keyspace(), changefeedID.Name())

	keyspaceMeta := middleware.GetKeyspaceFromContext(c)
	if keyspaceMeta.State != keyspacepb.KeyspaceState_ENABLED {
		c.IndentedJSON(http.StatusBadRequest, errors.ErrAPIInvalidParam)
		c.Abort()
		return
	}

	co, err := h.server.GetCoordinator()
	if err != nil {
		_ = c.Error(err)
		return
	}

	ok, err := isInitialized(co)
	if err != nil || !ok {
		_ = c.Error(err)
		return
	}

	_, status, err := co.GetChangefeed(ctx, common.NewChangeFeedDisplayName(cfg.ID, cfg.Keyspace))
	if err != nil && errors.ErrChangeFeedNotExists.NotEqual(err) {
		_ = c.Error(err)
		return
	}
	if status != nil {
		err = errors.ErrChangeFeedAlreadyExists.GenWithStackByArgs(cfg.ID)
		_ = c.Error(err)
		return
	}

	if cfg.SinkURI == "" {
		_ = c.Error(errors.ErrSinkURIInvalid.GenWithStackByArgs(
			"sink_uri is empty, cannot create a changefeed without sink_uri"))
		return
	}
	sinkURIParsed, err := url.Parse(cfg.SinkURI)
	if err != nil {
		_ = c.Error(genSinkURIInvalidError(cfg.SinkURI, err))
		return
	}

	scheme := sinkURIParsed.Scheme
	var topic string
	if config.IsMQScheme(scheme) {
		topic, err = helper.GetTopic(sinkURIParsed)
		if err != nil {
			_ = c.Error(errors.WrapError(errors.ErrSinkURIInvalid, err, util.MaskSensitiveDataInURIForError(cfg.SinkURI)))
			return
		}
	}

	// Resolve B before defaulting to now or installing the GC service.
	if err = h.resolveSnapshot(c, cfg); err != nil {
		_ = c.Error(err)
		return
	}
	ts, logical, err := h.server.GetPdClient().GetTS(ctx)
	if err != nil {
		_ = c.Error(errors.ErrPDEtcdAPIError.GenWithStackByArgs("fail to get ts from pd client"))
		return
	}
	currentTSO := oracle.ComposeTS(ts, logical)
	// verify start ts
	if cfg.StartTs == 0 {
		cfg.StartTs = currentTSO
	} else if cfg.StartTs > currentTSO {
		_ = c.Error(errors.ErrAPIInvalidParam.GenWithStack(
			"invalid start-ts %v, larger than current tso %v", cfg.StartTs, currentTSO))
		return
	}

	// verify target ts
	if cfg.TargetTs > 0 && cfg.TargetTs <= cfg.StartTs {
		_ = c.Error(errors.ErrTargetTsBeforeStartTs.GenWithStackByArgs(cfg.TargetTs, cfg.StartTs))
		return
	}
	middleware.SetChangefeedOperationDetails(c, fmt.Sprintf(
		"start_ts=%d target_ts=%d sink_scheme=%s", cfg.StartTs, cfg.TargetTs, scheme))

	// fill replicaConfig
	replicaCfg := cfg.ReplicaConfig.ToInternalReplicaConfig()
	err = replicaCfg.ValidateAndAdjust(sinkURIParsed)
	if err != nil {
		_ = c.Error(errors.WrapError(errors.ErrInvalidReplicaConfig, err))
		return
	}

	// do not shadow err after this point
	pdClient := h.server.GetPdClient()
	if err = hasRunningImport(ctx, h.server.GetEtcdClient().GetEtcdClient(), pdClient.GetClusterID(ctx)); err != nil {
		_ = c.Error(err)
		return
	}

	tmpInfo := &config.ChangeFeedInfo{
		ChangefeedID: changefeedID,
		SinkURI:      cfg.SinkURI,
		Config:       replicaCfg,
	}
	err = check.ValidateActiveActiveTSOIndexes(ctx, pdClient, tmpInfo.ToChangefeedConfig())
	if err != nil {
		_ = c.Error(err)
		return
	}

	// Ensure the start ts is valid in the next 3600 seconds, aka 1 hour
	const ensureTTL = 60 * 60
	createGcServiceID := h.server.GetEtcdClient().GetEnsureGCServiceID(gc.EnsureGCServiceCreating)
	if err = gc.EnsureChangefeedStartTsSafety(
		ctx,
		h.server.GetPdClient(),
		createGcServiceID,
		keyspaceMeta.GetId(),
		changefeedID,
		ensureTTL, protectionTS(cfg.StartTs, replicaCfg.Snapshot != nil)); err != nil {
		if !errors.ErrStartTsBeforeGC.Equal(err) {
			_ = c.Error(errors.ErrPDEtcdAPIError.Wrap(err))
			return
		}
		_ = c.Error(err)
		return
	}

	defer func() {
		if err == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		undoErr := gc.UndoEnsureChangefeedStartTsSafety(
			ctx,
			pdClient,
			keyspaceMeta.GetId(),
			createGcServiceID,
			changefeedID,
		)
		if undoErr != nil {
			log.Warn("undo ensure changefeed start ts safety failed when creating the changefeed",
				zap.String("changefeedID", changefeedID.Name()), zap.Uint64("startTs", cfg.StartTs),
				zap.String("gcServiceID", createGcServiceID),
				zap.Error(undoErr))
		}
		cancel()
	}()

	var kvStorage kv.Storage
	keyspaceManager := appcontext.GetService[keyspace.Manager](appcontext.KeyspaceManager)
	kvStorage, err = keyspaceManager.GetStorage(ctx, keyspaceName)
	if err != nil {
		_ = c.Error(err)
		return
	}

	schemaStore := appcontext.GetService[schemastore.SchemaStore](appcontext.SchemaStore)
	// The ctx's lifecycle is the same as the HTTP request.
	// The schema store may use the context to fetch database information asynchronously.
	// Therefore, we cannot use the context of the HTTP request.
	// We create a new context here.
	schemaCxt := context.Background()
	if err = schemaStore.RegisterKeyspace(schemaCxt, common.KeyspaceMeta{
		ID:   keyspaceMeta.GetId(),
		Name: keyspaceMeta.Name,
	}); err != nil {
		_ = c.Error(err)
		return
	}

	var (
		ineligibleTables []common.TableName
		eligibleTables   []common.TableName
		allTables        []common.TableName
	)
	protocol, _ := config.ParseSinkProtocolFromString(util.GetOrZero(replicaCfg.Sink.Protocol))
	ineligibleTables, eligibleTables, allTables, err = getVerifiedTables(ctx, changefeedID, replicaCfg, kvStorage, cfg.StartTs, scheme, topic, protocol)
	if err != nil {
		_ = c.Error(err)
		return
	}
	if !util.GetOrZero(replicaCfg.ForceReplicate) && !util.GetOrZero(cfg.ReplicaConfig.IgnoreIneligibleTable) {
		if len(ineligibleTables) != 0 {
			err = errors.ErrTableIneligible.GenWithStackByArgs(ineligibleTables)
			_ = c.Error(err)
			return
		}
	}

	info := &config.ChangeFeedInfo{
		UpstreamID:     pdClient.GetClusterID(ctx),
		ChangefeedID:   changefeedID,
		SinkURI:        cfg.SinkURI,
		CreateTime:     time.Now(),
		StartTs:        cfg.StartTs,
		TargetTs:       cfg.TargetTs,
		Config:         replicaCfg,
		State:          config.StateNormal,
		CreatorVersion: version.ReleaseVersion,
		KeyspaceID:     keyspaceMeta.GetId(),
	}

	if util.GetOrZero(cfg.Pause) {
		info.State = config.StateStopped
		info.BootstrapPending = new(true)
	}

	// verify sinkURI
	cfConfig := info.ToChangefeedConfig()
	// Reject a changefeed if the downstream is the same TiDB logical cluster as the upstream.
	isSame, err := check.IsSameUpstreamDownstream(ctx, pdClient, cfConfig)
	if err != nil {
		_ = c.Error(err)
		return
	}
	if isSame {
		_ = c.Error(errors.ErrSameUpstreamDownstream.GenWithStack(
			"TiCDC does not support creating a changefeed with the same TiDB cluster " +
				"as both the source and the target for the changefeed."))
		return
	}
	err = sink.Verify(ctx, cfConfig, changefeedID)
	if err != nil {
		_ = c.Error(errors.WrapError(errors.ErrSinkURIInvalid, err, util.MaskSensitiveDataInURIForError(cfg.SinkURI)))
		return
	}

	err = co.CreateChangefeed(ctx, info)
	if err != nil {
		_ = c.Error(err)
		return
	}

	log.Info("create changefeed successfully",
		zap.String("changefeedID", info.ChangefeedID.Name()),
		zap.String("state", string(info.State)),
		zap.String("changefeedInfo", info.String()),
		zap.Int("eligibleTablesLength", len(eligibleTables)),
		zap.Int("ineligibleTablesLength", len(ineligibleTables)),
		zap.Int("allTablesLength", len(allTables)),
	)

	c.JSON(getStatus(c), CfInfoToAPIModel(
		info,
		&config.ChangeFeedStatus{
			CheckpointTs: info.StartTs,
		},
		nil,
	))
}

// ListChangeFeeds lists all changefeeds in cdc cluster
// @Summary List changefeed
// @Description list all changefeeds in cdc cluster
// @Tags changefeed,v2
// @Accept json
// @Produce json
// @Param state query string false "state"
// @Param keyspace query string false "default"
// @Success 200 {array} ChangefeedCommonInfo
// @Failure 500 {object} common.HTTPError
// @Router /api/v2/changefeeds [get]
func (h *OpenAPIV2) ListChangeFeeds(c *gin.Context) {
	co, err := h.server.GetCoordinator()
	if err != nil {
		_ = c.Error(err)
		return
	}

	ok, err := isInitialized(co)
	if err != nil || !ok {
		_ = c.Error(err)
		return
	}

	keyspace := GetKeyspaceValueWithDefault(c)
	changefeeds, statuses, err := co.ListChangefeeds(c, keyspace)
	if err != nil {
		_ = c.Error(err)
		return
	}
	if len(changefeeds) == 0 {
		c.JSON(http.StatusOK, toListResponse(c, []ChangefeedCommonInfo{}))
		return
	}
	info := changefeeds[0]
	middleware.SetKeyspaceInContext(c, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: info.KeyspaceID},
		Name:     info.ChangefeedID.Keyspace(),
	})
	if !middleware.AuthenticateRequest(c, h.server) {
		return
	}
	state := c.Query(api.APIOpVarChangefeedState)
	commonInfos := make([]ChangefeedCommonInfo, 0)
	for idx, changefeed := range changefeeds {
		if !changefeed.State.IsNeeded(state) {
			continue
		}
		status := statuses[idx]
		var runningErr *config.RunningError
		if changefeed.Error != nil {
			runningErr = changefeed.Error
		} else {
			runningErr = changefeed.Warning
		}
		commonInfos = append(commonInfos, ChangefeedCommonInfo{
			UpstreamID:     changefeed.UpstreamID,
			ID:             changefeed.ChangefeedID.Name(),
			Keyspace:       changefeed.ChangefeedID.Keyspace(),
			FeedState:      changefeed.State,
			CheckpointTSO:  status.CheckpointTs,
			CheckpointTime: api.JSONTime(oracle.GetTimeFromTS(status.CheckpointTs)),
			RunningError:   runningErr,
		})
	}

	c.JSON(http.StatusOK, toListResponse(c, commonInfos))
}

// GetAllTables return ineligibleTables and EligibleTables.
func (h *OpenAPIV2) GetAllTables(c *gin.Context) {
	ctx := c.Request.Context()
	cfg := &ChangefeedConfig{ReplicaConfig: GetDefaultReplicaConfig()}

	if err := c.BindJSON(&cfg); err != nil {
		_ = c.Error(errors.WrapError(errors.ErrAPIInvalidParam, err))
		return
	}

	// fill replicaConfig
	replicaCfg := cfg.ReplicaConfig.ToInternalReplicaConfig()

	keyspaceManager := appcontext.GetService[keyspace.Manager](appcontext.KeyspaceManager)
	keyspaceName := GetKeyspaceValueWithDefault(c)
	kvStorage, err := keyspaceManager.GetStorage(ctx, keyspaceName)
	if err != nil {
		_ = c.Error(err)
		return
	}

	f, err := filter.NewFilter(replicaCfg.Filter, "", util.GetOrZero(replicaCfg.CaseSensitive), util.GetOrZero(replicaCfg.ForceReplicate))
	if err != nil {
		_ = c.Error(err)
		return
	}
	_, ineligibleTables, eligibleTables, allTables, err := schemastore.
		VerifyTables(f, kvStorage, cfg.StartTs)
	if err != nil {
		_ = c.Error(err)
		return
	}
	tables := &Tables{
		IneligibleTables: toAPIModelFunc(ineligibleTables),
		EligibleTables:   toAPIModelFunc(eligibleTables),
		AllTables:        toAPIModelFunc(allTables),
	}
	c.JSON(http.StatusOK, tables)
}

// The coordinator protects checkpoint-1. Use the same boundary while the
// temporary NG barrier owns the snapshot, without moving the actual start TS.
// Legacy GC already checks startTS strictly against the returned safe point.
func protectionTS(ts uint64, snapshot bool) uint64 {
	if snapshot && ts > 1 && kerneltype.IsNextGen() && !config.GetGlobalServerConfig().EnableLegacySafePoint {
		return ts - 1
	}
	return ts
}

func (h *OpenAPIV2) resolveSnapshot(c *gin.Context, cfg *ChangefeedConfig) error {
	if cfg.ReplicaConfig == nil || cfg.ReplicaConfig.Snapshot == nil {
		return nil
	}
	ctx := c.Request.Context()
	if config.GetGlobalServerConfig().SnapshotCSEBinary == "" {
		return protocol.Invalid("snapshot requires a configured CSE binary")
	}
	ts, err := exporter.Inspect(ctx, cfg.ReplicaConfig.Snapshot,
		h.server.GetPdClient().GetClusterID(ctx), middleware.GetKeyspaceFromContext(c).GetId(), cfg.StartTs)
	if err != nil {
		return err
	}
	cfg.StartTs = ts
	return nil
}

func (h *OpenAPIV2) VerifyTable(c *gin.Context) {
	ctx := c.Request.Context()
	cfg := &ChangefeedConfig{ReplicaConfig: GetDefaultReplicaConfig()}

	if err := c.BindJSON(&cfg); err != nil {
		_ = c.Error(errors.WrapError(errors.ErrAPIInvalidParam, err))
		return
	}

	// fill replicaConfig
	replicaCfg := cfg.ReplicaConfig.ToInternalReplicaConfig()
	if err := h.resolveSnapshot(c, cfg); err != nil {
		_ = c.Error(err)
		return
	}
	// VerifyTable is a preflight API. Keep configuration validation free of
	// storage side effects; CreateChangefeed performs the actual accessibility
	// check before persisting the changefeed.
	replicaCfg.EnableRedoIOCheck = new(false)

	// verify replicaConfig
	sinkURIParsed, err := url.Parse(cfg.SinkURI)
	if err != nil {
		_ = c.Error(genSinkURIInvalidError(cfg.SinkURI, err))
		return
	}
	err = replicaCfg.ValidateAndAdjust(sinkURIParsed)
	if err != nil {
		_ = c.Error(errors.WrapError(errors.ErrInvalidReplicaConfig, err))
		return
	}

	scheme := sinkURIParsed.Scheme
	topic := ""
	if config.IsMQScheme(scheme) {
		topic, err = helper.GetTopic(sinkURIParsed)
		if err != nil {
			_ = c.Error(errors.WrapError(errors.ErrSinkURIInvalid, err, util.MaskSensitiveDataInURIForError(cfg.SinkURI)))
			return
		}
	}
	protocol, _ := config.ParseSinkProtocolFromString(util.GetOrZero(replicaCfg.Sink.Protocol))

	keyspaceManager := appcontext.GetService[keyspace.Manager](appcontext.KeyspaceManager)
	keyspaceName := GetKeyspaceValueWithDefault(c)
	kvStorage, err := keyspaceManager.GetStorage(ctx, keyspaceName)
	if err != nil {
		_ = c.Error(err)
		return
	}
	changefeedID := common.NewChangeFeedIDWithName(cfg.ID, keyspaceName)
	ineligibleTables, eligibleTables, allTables, err := getVerifiedTables(ctx, changefeedID, replicaCfg, kvStorage, cfg.StartTs, scheme, topic, protocol)
	if err != nil {
		_ = c.Error(err)
		return
	}
	log.Info("verify table",
		zap.Bool("forceReplicate", util.GetOrZero(replicaCfg.ForceReplicate)),
		zap.Bool("ignoreIneligibleTable", util.GetOrZero(cfg.ReplicaConfig.IgnoreIneligibleTable)),
	)

	tables := &Tables{
		IneligibleTables: toAPIModelFunc(ineligibleTables),
		EligibleTables:   toAPIModelFunc(eligibleTables),
		AllTables:        toAPIModelFunc(allTables),
	}
	c.JSON(http.StatusOK, tables)
}

// getChangefeed get detailed info of a changefeed
// @Summary Get changefeed
// @Description get detail information of a changefeed
// @Tags changefeed,v2
// @Accept json
// @Produce json
// @Param changefeed_id  path  string  true  "changefeed_id"
// @Param keyspace query string false "default"
// @Success 200 {object} ChangeFeedInfo
// @Failure 500,400 {object} common.HTTPError
// @Router /api/v2/changefeeds/{changefeed_id} [get]
func (h *OpenAPIV2) GetChangeFeed(c *gin.Context) {
	changefeedDisplayName := common.NewChangeFeedDisplayName(c.Param(api.APIOpVarChangefeedID), GetKeyspaceValueWithDefault(c))
	co, err := h.server.GetCoordinator()
	if err != nil {
		_ = c.Error(err)
		return
	}

	ok, err := isInitialized(co)
	if err != nil || !ok {
		_ = c.Error(err)
		return
	}

	cfInfo, status, err := co.GetChangefeed(c, changefeedDisplayName)
	if err != nil {
		_ = c.Error(err)
		return
	}
	middleware.SetKeyspaceInContext(c, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: cfInfo.KeyspaceID},
		Name:     cfInfo.ChangefeedID.Keyspace(),
	})
	if !middleware.AuthenticateRequest(c, h.server) {
		return
	}

	taskStatus := make([]config.CaptureTaskStatus, 0)
	detail := CfInfoToAPIModel(cfInfo, status, taskStatus)
	respondWithFormat(c, http.StatusOK, detail)
}

func shouldShowRunningError(state config.FeedState) bool {
	switch state {
	case config.StateNormal, config.StateStopped, config.StateFinished, config.StateRemoved:
		return false
	default:
		return true
	}
}

func toAPIModelFunc(tbls []common.TableName) []TableName {
	var apiModels []TableName
	for _, tbl := range tbls {
		apiModels = append(apiModels, TableName{
			Schema:      tbl.Schema,
			Table:       tbl.Table,
			TableID:     tbl.TableID,
			IsPartition: tbl.IsPartition,
		})
	}
	return apiModels
}

func CfInfoToAPIModel(
	info *config.ChangeFeedInfo,
	status *config.ChangeFeedStatus,
	taskStatus []config.CaptureTaskStatus,
) *ChangeFeedInfo {
	var runningError *config.RunningError

	// if the state is normal, we shall not return the error info
	// because changefeed will is retrying. errors will confuse the users
	if info.Error != nil && shouldShowRunningError(info.State) {
		runningError = &config.RunningError{
			Addr:    info.Error.Addr,
			Code:    info.Error.Code,
			Message: info.Error.Message,
		}
	}

	var replicaConfig *ReplicaConfig
	if info.Config != nil {
		replicaConfig = ToAPIReplicaConfig(info.Config)
		replicaConfig.omitSensitiveData()
	}

	apiInfoModel := &ChangeFeedInfo{
		Snapshot: status.Snapshot,
		BootstrapComplete: info.Config == nil ||
			info.Config.Snapshot == nil ||
			status.Snapshot != nil && status.Snapshot.Phase == "SNAPSHOT_COMMITTED",
		UpstreamID:     info.UpstreamID,
		ID:             info.ChangefeedID.Name(),
		Keyspace:       info.ChangefeedID.Keyspace(),
		SinkURI:        util.MaskSensitiveDataInURI(info.SinkURI),
		CreateTime:     info.CreateTime,
		StartTs:        info.StartTs,
		TargetTs:       info.TargetTs,
		AdminJobType:   info.AdminJobType,
		Config:         replicaConfig,
		State:          info.State,
		Error:          runningError,
		CreatorVersion: info.CreatorVersion,
		CheckpointTs:   status.CheckpointTs,
		ResolvedTs:     status.CheckpointTs,
		CheckpointTime: api.JSONTime(oracle.GetTimeFromTS(status.CheckpointTs)),
		TaskStatus:     taskStatus,
		MaintainerAddr: status.GetMaintainerAddr(),
		GID:            info.ChangefeedID.ID(),
	}
	return apiInfoModel
}

// DeleteChangefeed handles delete changefeed request
// @Summary Remove a changefeed
// @Description Remove a changefeed
// @Tags changefeed,v2
// @Accept json
// @Produce json
// @Param changefeed_id path string true "changefeed_id"
// @Param keyspace query string false "default"
// @Success 200 {object} EmptyResponse
// @Failure 500,400 {object} common.HTTPError
// @Router	/api/v2/changefeeds/{changefeed_id} [delete]
func (h *OpenAPIV2) DeleteChangefeed(c *gin.Context) {
	ctx := c.Request.Context()
	changefeedDisplayName, ok := validateChangefeedIDParam(c)
	if !ok {
		return
	}
	co, err := h.server.GetCoordinator()
	if err != nil {
		_ = c.Error(err)
		return
	}

	ok, err = isInitialized(co)
	if err != nil || !ok {
		_ = c.Error(err)
		return
	}

	cfInfo, status, err := co.GetChangefeed(c, changefeedDisplayName)
	if err != nil {
		if errors.ErrChangeFeedNotExists.Equal(err) {
			setKeyspaceInContextForAuthentication(c)
			if !middleware.AuthenticateRequest(c, h.server) {
				return
			}
			c.JSON(getStatus(c), nil)
			return
		}
		_ = c.Error(err)
		return
	}
	middleware.SetChangefeedOperationTarget(c, cfInfo.ChangefeedID.Keyspace(), cfInfo.ChangefeedID.Name())
	middleware.SetKeyspaceInContext(c, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: cfInfo.KeyspaceID},
		Name:     cfInfo.ChangefeedID.Keyspace(),
	})
	if !middleware.AuthenticateRequest(c, h.server) {
		return
	}
	var previousCheckpointTs uint64
	if status != nil {
		previousCheckpointTs = status.CheckpointTs
	}
	middleware.SetChangefeedOperationDetails(c, fmt.Sprintf(
		"previous_state=%s previous_checkpoint_ts=%d", cfInfo.State, previousCheckpointTs))
	_, err = co.RemoveChangefeed(ctx, cfInfo.ChangefeedID)
	if err != nil {
		_ = c.Error(err)
		return
	}
	c.JSON(getStatus(c), &EmptyResponse{})
}

// setKeyspaceInContextForAuthentication restores the keyspace context that the
// keyspace checker used to provide before authentication was moved into the
// delete handler. It is needed when an idempotent delete cannot obtain the
// keyspace ID from a persisted changefeed.
func setKeyspaceInContextForAuthentication(c *gin.Context) {
	security := config.GetGlobalServerConfig().Security
	if !kerneltype.IsNextGen() || security == nil || !security.ClientUserRequired {
		return
	}
	if _, _, ok := c.Request.BasicAuth(); !ok {
		return
	}

	keyspaceManager := appcontext.GetService[keyspace.Manager](appcontext.KeyspaceManager)
	loadKeyspaceInContext(c, keyspaceManager)
}

func loadKeyspaceInContext(c *gin.Context, keyspaceManager keyspace.Manager) {
	keyspaceMeta, err := keyspaceManager.LoadKeyspace(c.Request.Context(), GetKeyspaceValueWithDefault(c))
	if err == nil {
		middleware.SetKeyspaceInContext(c, keyspaceMeta)
	}
}

// PauseChangefeed handles pause changefeed request
// PauseChangefeed pauses a changefeed
// @Summary Pause a changefeed
// @Description Pause a changefeed
// @Tags changefeed,v2
// @Accept json
// @Produce json
// @Param changefeed_id  path  string  true  "changefeed_id"
// @Param keyspace query string false "default"
// @Success 200 {object} EmptyResponse
// @Failure 500,400 {object} common.HTTPError
// @Router /api/v2/changefeeds/{changefeed_id}/pause [post]
func (h *OpenAPIV2) PauseChangefeed(c *gin.Context) {
	ctx := c.Request.Context()
	changefeedDisplayName, ok := validateChangefeedIDParam(c)
	if !ok {
		return
	}

	co, err := h.server.GetCoordinator()
	if err != nil {
		_ = c.Error(err)
		return
	}

	ok, err = isInitialized(co)
	if err != nil || !ok {
		_ = c.Error(err)
		return
	}

	cfInfo, _, err := co.GetChangefeed(c, changefeedDisplayName)
	if err != nil {
		_ = c.Error(err)
		return
	}
	middleware.SetChangefeedOperationTarget(c, cfInfo.ChangefeedID.Keyspace(), cfInfo.ChangefeedID.Name())
	middleware.SetKeyspaceInContext(c, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: cfInfo.KeyspaceID},
		Name:     cfInfo.ChangefeedID.Keyspace(),
	})
	if !middleware.AuthenticateRequest(c, h.server) {
		return
	}
	middleware.SetChangefeedOperationDetails(c, fmt.Sprintf(
		"previous_state=%s", cfInfo.State))
	err = co.PauseChangefeed(ctx, cfInfo.ChangefeedID)
	if err != nil {
		_ = c.Error(err)
		return
	}
	c.JSON(getStatus(c), &EmptyResponse{})
}

// ResumeChangefeed handles resume changefeed request.
// ResumeChangefeed resumes a changefeed
// @Summary Resume a changefeed
// @Description Resume a changefeed
// @Tags changefeed,v2
// @Accept json
// @Produce json
// @Param changefeed_id path string true "changefeed_id"
// @Param keyspace query string false "default"
// @Param resumeConfig body ResumeChangefeedConfig true "resume config"
// @Success 200 {object} EmptyResponse
// @Failure 500,400 {object} common.HTTPError
// @Router	/api/v2/changefeeds/{changefeed_id}/resume [post]
func (h *OpenAPIV2) ResumeChangefeed(c *gin.Context) {
	ctx := c.Request.Context()

	var err error
	changefeedDisplayName, ok := validateChangefeedIDParam(c)
	if !ok {
		return
	}

	cfg := new(ResumeChangefeedConfig)
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		_ = c.Error(errors.WrapError(errors.ErrAPIInvalidParam, err))
		return
	}

	// Check if body is empty
	if len(body) == 0 {
		log.Info("resume changefeed config is empty, using defaults")
	} else {
		if err = json.Unmarshal(body, cfg); err != nil {
			log.Error("failed to bind resume changefeed config", zap.Error(err), zap.String("body", string(body)))
			_ = c.Error(errors.WrapError(errors.ErrAPIInvalidParam, err))
			return
		}
	}

	co, err := h.server.GetCoordinator()
	if err != nil {
		_ = c.Error(err)
		return
	}

	ok, err = isInitialized(co)
	if err != nil || !ok {
		_ = c.Error(err)
		return
	}

	cfInfo, status, err := co.GetChangefeed(c, changefeedDisplayName)
	if err != nil {
		_ = c.Error(err)
		return
	}
	middleware.SetChangefeedOperationTarget(c, cfInfo.ChangefeedID.Keyspace(), cfInfo.ChangefeedID.Name())

	// Resume validation must use persisted metadata because stopped changefeeds
	// can be edited outside the coordinator process during legacy migration.
	cfInfo, err = co.GetPersistedChangefeedInfo(ctx, cfInfo.ChangefeedID)
	if err != nil {
		_ = c.Error(err)
		return
	}

	// If there is no overrideCheckpointTs, then check whether the currentCheckpointTs is smaller than gc safepoint or not.
	newCheckpointTs := status.CheckpointTs
	overwriteCheckpointTs := false
	snapshotPending := cfInfo.Config != nil && cfInfo.Config.Snapshot != nil &&
		(status.Snapshot == nil || status.Snapshot.Phase != "SNAPSHOT_COMMITTED")
	if cfg.OverwriteCheckpointTs != 0 {
		if snapshotPending && cfg.OverwriteCheckpointTs != cfInfo.StartTs {
			_ = c.Error(errors.ErrAPIInvalidParam.GenWithStack("cannot change checkpoint during snapshot bootstrap"))
			return
		}
		newCheckpointTs = cfg.OverwriteCheckpointTs
		overwriteCheckpointTs = true
	}
	if cfInfo.TargetTs != 0 && newCheckpointTs > cfInfo.TargetTs {
		_ = c.Error(errors.ErrTargetTsBeforeStartTs.GenWithStackByArgs(cfInfo.TargetTs, newCheckpointTs))
		return
	}
	middleware.SetChangefeedOperationDetails(c, fmt.Sprintf(
		"overwrite_checkpoint_ts=%t new_checkpoint_ts=%d", overwriteCheckpointTs, newCheckpointTs))

	keyspaceMeta := middleware.GetKeyspaceFromContext(c)

	if keyspaceMeta.State != keyspacepb.KeyspaceState_ENABLED {
		c.IndentedJSON(http.StatusBadRequest, errors.ErrAPIInvalidParam)
		c.Abort()
		return
	}
	if err = validateResumeChangefeedState(cfInfo.State); err != nil {
		_ = c.Error(err)
		return
	}

	// Reject a changefeed if the downstream is the same TiDB logical cluster as the upstream.
	isSame, err := check.IsSameUpstreamDownstream(ctx, h.server.GetPdClient(), cfInfo.ToChangefeedConfig())
	if err != nil {
		_ = c.Error(err)
		return
	}
	if isSame {
		_ = c.Error(errors.ErrSameUpstreamDownstream.GenWithStack(
			"TiCDC does not support resuming a changefeed with the same TiDB cluster " +
				"as both the source and the target for the changefeed."))
		return
	}

	err = check.ValidateActiveActiveTSOIndexes(ctx, h.server.GetPdClient(), cfInfo.ToChangefeedConfig())
	if err != nil {
		_ = c.Error(err)
		return
	}

	// do not shadow err after this point
	resumeGcServiceID := h.server.GetEtcdClient().GetEnsureGCServiceID(gc.EnsureGCServiceResuming)
	if err = verifyResumeChangefeedConfig(
		ctx,
		h.server.GetPdClient(),
		resumeGcServiceID,
		keyspaceMeta.GetId(),
		cfInfo.ChangefeedID,
		newCheckpointTs, snapshotPending); err != nil {
		_ = c.Error(err)
		return
	}
	defer func() {
		if err == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		undoErr := gc.UndoEnsureChangefeedStartTsSafety(
			ctx,
			h.server.GetPdClient(),
			keyspaceMeta.GetId(),
			resumeGcServiceID,
			cfInfo.ChangefeedID,
		)
		if undoErr != nil {
			log.Warn("undo ensure changefeed start ts safety failed when resuming the changefeed",
				zap.String("changefeedID", cfInfo.ChangefeedID.Name()), zap.Uint64("startTs", newCheckpointTs),
				zap.String("gcServiceID", resumeGcServiceID),
				zap.Error(undoErr))
		}
		cancel()
	}()

	var (
		eligibleTables   []common.TableName
		ineligibleTables []common.TableName
		allTables        []common.TableName
	)
	if overwriteCheckpointTs {
		var (
			sinkURIParsed *url.URL
			topic         string
		)
		sinkURIParsed, err = url.Parse(cfInfo.SinkURI)
		if err != nil {
			_ = c.Error(genSinkURIInvalidError(cfInfo.SinkURI, err))
			return
		}
		scheme := sinkURIParsed.Scheme
		if config.IsMQScheme(scheme) {
			topic, err = helper.GetTopic(sinkURIParsed)
			if err != nil {
				_ = c.Error(errors.WrapError(errors.ErrSinkURIInvalid, err, util.MaskSensitiveDataInURIForError(cfInfo.SinkURI)))
				return
			}
		}
		protocol, _ := config.ParseSinkProtocolFromString(util.GetOrZero(cfInfo.Config.Sink.Protocol))

		var kvStorage kv.Storage
		keyspaceManager := appcontext.GetService[keyspace.Manager](appcontext.KeyspaceManager)
		kvStorage, err = keyspaceManager.GetStorage(ctx, changefeedDisplayName.Keyspace)
		if err != nil {
			_ = c.Error(err)
			return
		}
		ineligibleTables, eligibleTables, allTables, err = getVerifiedTables(ctx, cfInfo.ChangefeedID, cfInfo.Config, kvStorage, newCheckpointTs, scheme, topic, protocol)
		if err != nil {
			_ = c.Error(err)
			return
		}
	}

	err = co.ResumeChangefeed(ctx, cfInfo.ChangefeedID, newCheckpointTs, overwriteCheckpointTs)
	if err != nil {
		_ = c.Error(err)
		return
	}
	c.Errors = nil
	log.Info("resume changefeed successfully",
		zap.String("changefeedID", cfInfo.ChangefeedID.Name()),
		zap.String("state", string(cfInfo.State)),
		zap.String("changefeedInfo", cfInfo.String()),
		zap.Bool("overwriteCheckpointTs", overwriteCheckpointTs),
		zap.Int("eligibleTablesLength", len(eligibleTables)),
		zap.Int("ineligibleTablesLength", len(ineligibleTables)),
		zap.Int("allTablesLength", len(allTables)),
	)
	c.JSON(getStatus(c), &EmptyResponse{})
}

// UpdateChangefeed handles update changefeed request,
// it returns the updated changefeedInfo
// Can only update a changefeed's: TargetTs, SinkURI,
// ReplicaConfig, PDAddrs, CAPath, CertPath, KeyPath,
// SyncPointEnabled, SyncPointInterval
// UpdateChangefeed updates a changefeed
// @Summary Update a changefeed
// @Description Update a changefeed
// @Tags changefeed,v2
// @Accept json
// @Produce json
// @Param changefeed_id  path  string  true  "changefeed_id"
// @Param keyspace query string false "default"
// @Param changefeedConfig body ChangefeedConfig true "changefeed config"
// @Success 200 {object} ChangeFeedInfo
// @Failure 500,400 {object} common.HTTPError
// @Router /api/v2/changefeeds/{changefeed_id} [put]
func (h *OpenAPIV2) UpdateChangefeed(c *gin.Context) {
	ctx := c.Request.Context()

	keyspaceName := GetKeyspaceValueWithDefault(c)

	keyspaceMeta := middleware.GetKeyspaceFromContext(c)

	if keyspaceMeta.State != keyspacepb.KeyspaceState_ENABLED {
		c.IndentedJSON(http.StatusBadRequest, errors.ErrAPIInvalidParam)
		c.Abort()
		return
	}

	changefeedDisplayName, ok := validateChangefeedIDParam(c)
	if !ok {
		return
	}
	middleware.SetChangefeedOperationTarget(c, changefeedDisplayName.Keyspace, changefeedDisplayName.Name)
	co, err := h.server.GetCoordinator()
	if err != nil {
		_ = c.Error(err)
		return
	}

	ok, err = isInitialized(co)
	if err != nil || !ok {
		_ = c.Error(err)
		return
	}

	oldCfInfo, status, err := co.GetChangefeed(c, changefeedDisplayName)
	if err != nil {
		_ = c.Error(err)
		return
	}

	switch oldCfInfo.State {
	case config.StateStopped, config.StateFailed:
	default:
		_ = c.Error(
			errors.ErrChangefeedUpdateRefused.GenWithStackByArgs(
				"can only update changefeed config when it is stopped or failed",
			),
		)
		return
	}

	updateCfConfig := &struct {
		ChangefeedConfig
		ReplicaConfig json.RawMessage `json:"replica_config"`
	}{}
	if err = c.BindJSON(updateCfConfig); err != nil {
		_ = c.Error(errors.WrapError(errors.ErrAPIInvalidParam, err))
		return
	}

	var configUpdated, sinkURIUpdated, targetTsUpdated bool
	if updateCfConfig.TargetTs != 0 {
		if updateCfConfig.TargetTs <= oldCfInfo.StartTs {
			_ = c.Error(errors.ErrChangefeedUpdateRefused.GenWithStack(
				"can not update target_ts:%d less than start_ts:%d",
				updateCfConfig.TargetTs, oldCfInfo.StartTs))
			return
		}
		if updateCfConfig.TargetTs < status.CheckpointTs {
			_ = c.Error(errors.ErrChangefeedUpdateRefused.GenWithStack(
				"can not update target_ts:%d less than checkpoint_ts:%d",
				updateCfConfig.TargetTs, status.CheckpointTs))
			return
		}
		oldCfInfo.TargetTs = updateCfConfig.TargetTs
		targetTsUpdated = true
	}
	if len(updateCfConfig.ReplicaConfig) != 0 && string(updateCfConfig.ReplicaConfig) != "null" {
		configUpdated = true
		// Apply supplied fields to a copy of the real configuration. API responses
		// omit credentials, and explicit replacement values are always used literally.
		replicaConfig := ToAPIReplicaConfig(oldCfInfo.Config)
		if err := json.Unmarshal(updateCfConfig.ReplicaConfig, replicaConfig); err != nil {
			_ = c.Error(errors.WrapError(errors.ErrAPIInvalidParam, err))
			return
		}
		if next := replicaConfig.Snapshot; next != nil && !next.SameSource(oldCfInfo.Config.Snapshot) {
			_ = c.Error(errors.ErrChangefeedUpdateRefused.GenWithStackByArgs("snapshot source can only be set at creation"))
			return
		}
		if oldCfInfo.Config.Snapshot != nil && replicaConfig.Snapshot == nil &&
			(status.Snapshot == nil || status.Snapshot.Phase != "SNAPSHOT_COMMITTED") {
			_ = c.Error(errors.ErrChangefeedUpdateRefused.GenWithStackByArgs("cannot remove an unfinished snapshot"))
			return
		}
		oldCfInfo.Config = replicaConfig.ToInternalReplicaConfig()
	}
	if updateCfConfig.SinkURI != "" {
		sinkURIUpdated = true
		oldCfInfo.SinkURI = updateCfConfig.SinkURI
	}
	if updateCfConfig.StartTs != 0 {
		_ = c.Error(errors.ErrAPIInvalidParam.GenWithStack("start_ts can not be updated"))
		return
	}
	middleware.SetChangefeedOperationDetails(c, fmt.Sprintf(
		"target_ts_changed=%t sink_uri_changed=%t replica_config_changed=%t",
		targetTsUpdated, sinkURIUpdated, configUpdated))

	var (
		ineligibleTables []common.TableName
		eligibleTables   []common.TableName
		allTables        []common.TableName
	)
	if configUpdated || sinkURIUpdated {
		// verify replicaConfig
		sinkURIParsed, err := url.Parse(oldCfInfo.SinkURI)
		if err != nil {
			_ = c.Error(genSinkURIInvalidError(oldCfInfo.SinkURI, err))
			return
		}
		err = oldCfInfo.Config.ValidateAndAdjust(sinkURIParsed)
		if err != nil {
			_ = c.Error(errors.WrapError(errors.ErrInvalidReplicaConfig, err))
			return
		}

		scheme := sinkURIParsed.Scheme
		topic := ""
		if config.IsMQScheme(scheme) {
			topic, err = helper.GetTopic(sinkURIParsed)
			if err != nil {
				_ = c.Error(errors.WrapError(errors.ErrSinkURIInvalid, err, util.MaskSensitiveDataInURIForError(oldCfInfo.SinkURI)))
				return
			}
		}
		protocol, _ := config.ParseSinkProtocolFromString(util.GetOrZero(oldCfInfo.Config.Sink.Protocol))

		keyspaceManager := appcontext.GetService[keyspace.Manager](appcontext.KeyspaceManager)

		kvStorage, err := keyspaceManager.GetStorage(ctx, keyspaceName)
		if err != nil {
			_ = c.Error(err)
			return
		}

		// use checkpointTs get snapshot from kv storage
		ineligibleTables, eligibleTables, allTables, err = getVerifiedTables(ctx, oldCfInfo.ChangefeedID, oldCfInfo.Config, kvStorage, status.CheckpointTs, scheme, topic, protocol)
		if err != nil {
			_ = c.Error(errors.ErrChangefeedUpdateRefused.GenWithStackByCause(err))
			return
		}
		if !util.GetOrZero(oldCfInfo.Config.ForceReplicate) && !util.GetOrZero(oldCfInfo.Config.IgnoreIneligibleTable) {
			if len(ineligibleTables) != 0 {
				_ = c.Error(errors.ErrTableIneligible.GenWithStackByArgs(ineligibleTables))
				return
			}
		}
	}

	// verify sink
	// Reject a changefeed if the downstream is the same TiDB logical cluster as the upstream.
	isSame, err := check.IsSameUpstreamDownstream(ctx, h.server.GetPdClient(), oldCfInfo.ToChangefeedConfig())
	if err != nil {
		_ = c.Error(err)
		return
	}
	if isSame {
		_ = c.Error(errors.ErrSameUpstreamDownstream.GenWithStack(
			"TiCDC does not support updating a changefeed with the same TiDB cluster " +
				"as both the source and the target for the changefeed."))
		return
	}

	err = check.ValidateActiveActiveTSOIndexes(ctx, h.server.GetPdClient(), oldCfInfo.ToChangefeedConfig())
	if err != nil {
		_ = c.Error(err)
		return
	}

	err = sink.Verify(ctx, oldCfInfo.ToChangefeedConfig(), oldCfInfo.ChangefeedID)
	if err != nil {
		_ = c.Error(errors.WrapError(errors.ErrSinkURIInvalid, err, util.MaskSensitiveDataInURIForError(oldCfInfo.SinkURI)))
		return
	}

	if err = co.UpdateChangefeed(ctx, oldCfInfo); err != nil {
		_ = c.Error(err)
		return
	}

	log.Info("Update changefeed successfully",
		zap.String("id", oldCfInfo.ChangefeedID.Name()),
		zap.String("state", string(oldCfInfo.State)),
		zap.String("changefeedInfo", oldCfInfo.String()),
		zap.Bool("configUpdated", configUpdated),
		zap.Bool("sinkURIUpdated", sinkURIUpdated),
		zap.Int("eligibleTablesLength", len(eligibleTables)),
		zap.Int("ineligibleTablesLength", len(ineligibleTables)),
		zap.Int("allTables", len(allTables)),
	)

	c.JSON(getStatus(c), CfInfoToAPIModel(oldCfInfo, status, nil))
}

func validateResumeChangefeedState(state config.FeedState) error {
	if state.IsResumable() {
		return nil
	}
	return errors.ErrChangefeedUpdateRefused.GenWithStackByArgs(
		fmt.Sprintf("can only resume changefeed when it is stopped, failed, or finished, but current state is %s", state),
	)
}

// verifyResumeChangefeedConfig verifies the changefeed config before resuming a changefeed
// overrideCheckpointTs is the checkpointTs of the changefeed that specified by the user.
// or it is the checkpointTs of the changefeed before it is paused.
// we need to check weather the resuming changefeed is gc safe or not.
func verifyResumeChangefeedConfig(
	ctx context.Context,
	pdClient pd.Client,
	gcServiceID string,
	keyspaceID uint32,
	changefeedID common.ChangeFeedID,
	overrideCheckpointTs uint64,
	snapshotPending bool,
) error {
	if overrideCheckpointTs == 0 {
		return nil
	}

	ts, logical, err := pdClient.GetTS(ctx)
	if err != nil {
		return errors.ErrPDEtcdAPIError.GenWithStackByArgs("fail to get ts from pd client")
	}
	currentTSO := oracle.ComposeTS(ts, logical)
	if overrideCheckpointTs > currentTSO {
		return errors.ErrAPIInvalidParam.GenWithStack(
			"invalid checkpoint-ts %v, larger than current tso %v", overrideCheckpointTs, currentTSO)
	}

	// 1h is enough for resuming a changefeed.
	gcTTL := int64(60 * 60)
	err = gc.EnsureChangefeedStartTsSafety(
		ctx,
		pdClient,
		gcServiceID,
		keyspaceID,
		changefeedID,
		gcTTL, protectionTS(overrideCheckpointTs, snapshotPending))
	if err != nil {
		if !errors.ErrStartTsBeforeGC.Equal(err) {
			return errors.ErrPDEtcdAPIError.Wrap(err)
		}
		return err
	}

	return nil
}

// MoveTable handles move table in changefeed to target node,
// it returns the move result(success or err)
// This api is for inner test use, not public use. It may be removed in the future.
// Usage:
// curl -X POST http://127.0.0.1:8300/api/v2/changefeeds/changefeed-test1/move_table?tableID={tableID}&targetNodeID={targetNodeID}
// Note:
// 1. tableID is the table id in the changefeed
// 2. targetNodeID is the node id to move the table to
// You can find the node id by using the list_captures api
func (h *OpenAPIV2) MoveTable(c *gin.Context) {
	tableIdStr := c.Query("tableID")
	tableId, err := strconv.ParseInt(tableIdStr, 10, 64)
	if err != nil {
		log.Error("failed to parse tableID", zap.Error(err), zap.String("tableID", tableIdStr))
		_ = c.Error(err)
		return
	}

	changefeedDisplayName, ok := validateChangefeedIDParam(c)
	if !ok {
		return
	}

	// get changefeedID first
	cfInfo, err := h.getChangeFeed(c.Request.Context(), changefeedDisplayName.Keyspace, changefeedDisplayName.Name)
	if err != nil {
		_ = c.Error(err)
		return
	}

	if cfInfo.MaintainerAddr == "" {
		_ = c.Error(errors.New("Can't not find maintainer for changefeed: " + changefeedDisplayName.Name))
		return
	}

	selfInfo, err := h.server.SelfInfo()
	if err != nil {
		_ = c.Error(err)
		return
	}

	if cfInfo.MaintainerAddr != selfInfo.AdvertiseAddr {
		// Forward the request to the maintainer
		middleware.ForwardToServer(c, selfInfo.ID, cfInfo.MaintainerAddr)
		c.Abort()
		return
	}

	changefeedID := common.ChangeFeedID{
		Id:          cfInfo.GID,
		DisplayName: common.NewChangeFeedDisplayName(cfInfo.ID, cfInfo.Keyspace),
	}

	maintainerManager := h.server.GetMaintainerManager()
	maintainer, ok := maintainerManager.GetMaintainerForChangefeed(changefeedID)

	if !ok {
		log.Error("maintainer not found for changefeed in this node", zap.String("GID", changefeedID.Id.String()), zap.String("Name", changefeedID.DisplayName.String()))
		_ = c.Error(errors.ErrMaintainerNotFounded)
		return
	}

	targetNodeID := c.Query("targetNodeID")
	mode, _ := strconv.ParseInt(c.Query("mode"), 10, 64)
	wait := true
	if waitStr := c.Query("wait"); waitStr != "" {
		wait, err = strconv.ParseBool(waitStr)
		if err != nil {
			log.Error("failed to parse wait", zap.Error(err), zap.String("wait", waitStr))
			_ = c.Error(err)
			return
		}
	}
	err = maintainer.MoveTable(int64(tableId), node.ID(targetNodeID), mode, wait)
	if err != nil {
		log.Error("failed to move table", zap.Error(err), zap.Int64("tableID", tableId), zap.String("targetNodeID", targetNodeID))
		_ = c.Error(err)
		return
	}
	c.JSON(getStatus(c), &EmptyResponse{})
}

// MoveSplitTable handles move all dispatchers in the splited table in changefeed to target node,
// it returns the move result(success or err)
// This api is for inner test use, not public use. It may be removed in the future.
// Usage:
// curl -X POST http://127.0.0.1:8300/api/v2/changefeeds/changefeed-test1/move_split_table?tableID={tableID}&targetNodeID={targetNodeID}
// Note:
// 1. tableID is the table id in the changefeed
// 2. targetNodeID is the node id to move the table to
// You can find the node id by using the list_captures api
func (h *OpenAPIV2) MoveSplitTable(c *gin.Context) {
	tableIdStr := c.Query("tableID")
	tableId, err := strconv.ParseInt(tableIdStr, 10, 64)
	if err != nil {
		log.Error("failed to parse tableID", zap.Error(err), zap.String("tableID", tableIdStr))
		_ = c.Error(err)
		return
	}

	changefeedDisplayName, ok := validateChangefeedIDParam(c)
	if !ok {
		return
	}

	// get changefeedID first
	cfInfo, err := h.getChangeFeed(c.Request.Context(), changefeedDisplayName.Keyspace, changefeedDisplayName.Name)
	if err != nil {
		_ = c.Error(err)
		return
	}

	if cfInfo.MaintainerAddr == "" {
		_ = c.Error(errors.New("Can't not find maintainer for changefeed: " + changefeedDisplayName.Name))
		return
	}

	selfInfo, err := h.server.SelfInfo()
	if err != nil {
		_ = c.Error(err)
		return
	}

	if cfInfo.MaintainerAddr != selfInfo.AdvertiseAddr {
		// Forward the request to the maintainer
		middleware.ForwardToServer(c, selfInfo.ID, cfInfo.MaintainerAddr)
		c.Abort()
		return
	}

	changefeedID := common.ChangeFeedID{
		Id:          cfInfo.GID,
		DisplayName: common.NewChangeFeedDisplayName(cfInfo.ID, cfInfo.Keyspace),
	}

	maintainerManager := h.server.GetMaintainerManager()
	maintainer, ok := maintainerManager.GetMaintainerForChangefeed(changefeedID)

	if !ok {
		log.Error("maintainer not found for changefeed in this node", zap.String("GID", changefeedID.Id.String()), zap.String("Name", changefeedID.DisplayName.String()))
		_ = c.Error(errors.ErrMaintainerNotFounded)
		return
	}

	targetNodeID := c.Query("targetNodeID")
	mode, _ := strconv.ParseInt(c.Query("mode"), 10, 64)
	err = maintainer.MoveSplitTable(int64(tableId), node.ID(targetNodeID), mode)
	if err != nil {
		log.Error("failed to move split table", zap.Error(err), zap.Int64("tableID", tableId), zap.String("targetNodeID", targetNodeID))
		_ = c.Error(err)
		return
	}
	c.JSON(getStatus(c), &EmptyResponse{})
}

// SplitTableByRegionCount do split table by region count in changefeed,
// it can also split the table when there are multiple dispatchers in the table.
// it returns the split result(success or err)
// This api is for inner test use, not public use. It may be removed in the future.
// Usage:
// curl -X POST http://127.0.0.1:8300/api/v2/changefeeds/changefeed-test1/split_table_by_region_count?tableID={tableID}
// Note:
// 1. tableID is the table id in the changefeed
func (h *OpenAPIV2) SplitTableByRegionCount(c *gin.Context) {
	tableIdStr := c.Query("tableID")
	tableId, err := strconv.ParseInt(tableIdStr, 10, 64)
	if err != nil {
		log.Error("failed to parse tableID", zap.Error(err), zap.String("tableID", tableIdStr))
		_ = c.Error(err)
		return
	}

	changefeedDisplayName, ok := validateChangefeedIDParam(c)
	if !ok {
		return
	}

	// get changefeedID first
	cfInfo, err := h.getChangeFeed(c.Request.Context(), changefeedDisplayName.Keyspace, changefeedDisplayName.Name)
	if err != nil {
		_ = c.Error(err)
		return
	}

	if !util.GetOrZero(cfInfo.Config.Scheduler.EnableTableAcrossNodes) {
		_ = c.Error(errors.ErrAPIInvalidParam.GenWithStack("enable_table_across_nodes should be true when spliting one table to multiple spans"))
		return
	}

	if cfInfo.MaintainerAddr == "" {
		_ = c.Error(errors.New("Can't not find maintainer for changefeed: " + changefeedDisplayName.Name))
		return
	}

	selfInfo, err := h.server.SelfInfo()
	if err != nil {
		_ = c.Error(err)
		return
	}

	if cfInfo.MaintainerAddr != selfInfo.AdvertiseAddr {
		// Forward the request to the maintainer
		middleware.ForwardToServer(c, selfInfo.ID, cfInfo.MaintainerAddr)
		c.Abort()
		return
	}

	changefeedID := common.ChangeFeedID{
		Id:          cfInfo.GID,
		DisplayName: common.NewChangeFeedDisplayName(cfInfo.ID, cfInfo.Keyspace),
	}

	maintainerManager := h.server.GetMaintainerManager()
	maintainer, ok := maintainerManager.GetMaintainerForChangefeed(changefeedID)

	if !ok {
		log.Error("maintainer not found for changefeed in this node", zap.String("GID", changefeedID.Id.String()), zap.String("Name", changefeedID.DisplayName.String()))
		_ = c.Error(errors.ErrMaintainerNotFounded)
		return
	}
	mode, _ := strconv.ParseInt(c.Query("mode"), 10, 64)
	err = maintainer.SplitTableByRegionCount(int64(tableId), mode)
	if err != nil {
		log.Error("failed to split table by region count", zap.Error(err), zap.Int64("tableID", tableId))
		_ = c.Error(err)
		return
	}
	c.JSON(getStatus(c), &EmptyResponse{})
}

// MergeTable merges the split table in changefeed, it just merge two nearby dispatchers into one dispatcher in this table.
// it returns the split result(success or err)
// This api is for inner test use, not public use. It may be removed in the future.
// Usage:
// curl -X POST http://127.0.0.1:8300/api/v2/changefeeds/changefeed-test1/merge_table?tableID={tableID}
// Note:
// 1. tableID is the table id in the changefeed
func (h *OpenAPIV2) MergeTable(c *gin.Context) {
	tableIdStr := c.Query("tableID")
	tableId, err := strconv.ParseInt(tableIdStr, 10, 64)
	if err != nil {
		log.Error("failed to parse tableID", zap.Error(err), zap.String("tableID", tableIdStr))
		_ = c.Error(err)
		return
	}

	changefeedDisplayName, ok := validateChangefeedIDParam(c)
	if !ok {
		return
	}

	// get changefeedID first
	cfInfo, err := h.getChangeFeed(c.Request.Context(), changefeedDisplayName.Keyspace, changefeedDisplayName.Name)
	if err != nil {
		_ = c.Error(err)
		return
	}

	if cfInfo.MaintainerAddr == "" {
		_ = c.Error(errors.New("Can't not find maintainer for changefeed: " + changefeedDisplayName.Name))
		return
	}

	selfInfo, err := h.server.SelfInfo()
	if err != nil {
		_ = c.Error(err)
		return
	}

	if cfInfo.MaintainerAddr != selfInfo.AdvertiseAddr {
		// Forward the request to the maintainer
		middleware.ForwardToServer(c, selfInfo.ID, cfInfo.MaintainerAddr)
		c.Abort()
		return
	}

	changefeedID := common.ChangeFeedID{
		Id:          cfInfo.GID,
		DisplayName: common.NewChangeFeedDisplayName(cfInfo.ID, cfInfo.Keyspace),
	}

	maintainerManager := h.server.GetMaintainerManager()
	maintainer, ok := maintainerManager.GetMaintainerForChangefeed(changefeedID)

	if !ok {
		log.Error("maintainer not found for changefeed in this node", zap.String("GID", changefeedID.Id.String()), zap.String("Name", changefeedID.DisplayName.String()))
		_ = c.Error(errors.ErrMaintainerNotFounded)
		return
	}

	mode, _ := strconv.ParseInt(c.Query("mode"), 10, 64)
	err = maintainer.MergeTable(int64(tableId), mode)
	if err != nil {
		log.Error("failed to merge table", zap.Error(err), zap.Int64("tableID", tableId))
		_ = c.Error(err)
		return
	}
	c.JSON(getStatus(c), &EmptyResponse{})
}

// ListTables lists all tables in a changefeed
// Usage:
// curl -X GET http://127.0.0.1:8300/api/v2/changefeeds/changefeed-test1/tables
// Note: This api is for inner test use, not public use. It may be changed or removed in the future.
func (h *OpenAPIV2) ListTables(c *gin.Context) {
	changefeedDisplayName, ok := validateChangefeedIDParam(c)
	if !ok {
		return
	}

	// get changefeedID first
	cfInfo, err := h.getChangeFeed(c.Request.Context(), changefeedDisplayName.Keyspace, changefeedDisplayName.Name)
	if err != nil {
		_ = c.Error(err)
		return
	}

	if cfInfo.MaintainerAddr == "" {
		_ = c.Error(errors.New("Can't not find maintainer for changefeed: " + changefeedDisplayName.Name))
		return
	}

	selfInfo, err := h.server.SelfInfo()
	if err != nil {
		_ = c.Error(err)
		return
	}

	if cfInfo.MaintainerAddr != selfInfo.AdvertiseAddr {
		// Forward the request to the maintainer
		middleware.ForwardToServer(c, selfInfo.ID, cfInfo.MaintainerAddr)
		c.Abort()
		return
	}

	changefeedID := common.ChangeFeedID{
		Id:          cfInfo.GID,
		DisplayName: common.NewChangeFeedDisplayName(cfInfo.ID, cfInfo.Keyspace),
	}

	maintainerManager := h.server.GetMaintainerManager()
	maintainer, ok := maintainerManager.GetMaintainerForChangefeed(changefeedID)
	if !ok {
		log.Error("maintainer not found for changefeed in this node", zap.String("GID", changefeedID.Id.String()), zap.String("Name", changefeedID.DisplayName.String()))
		_ = c.Error(errors.ErrMaintainerNotFounded)
		return
	}

	mode, _ := strconv.ParseInt(c.Query("mode"), 10, 64)
	tables := maintainer.GetTables(mode)

	nodeTableInfoMap := make(map[string]*NodeTableInfo)

	for _, table := range tables {
		nodeID := table.GetNodeID().String()
		nodeTableInfo, ok := nodeTableInfoMap[nodeID]
		if !ok {
			nodeTableInfo = newNodeTableInfo(nodeID)
			nodeTableInfoMap[nodeID] = nodeTableInfo
		}
		nodeTableInfo.addTableID(table.Span.TableID)
	}

	infos := make([]NodeTableInfo, 0, len(nodeTableInfoMap))
	for _, nodeTableInfo := range nodeTableInfoMap {
		infos = append(infos, *nodeTableInfo)
	}

	c.JSON(http.StatusOK, toListResponse(c, infos))
}

// getDispatcherCount returns the count of dispatcher.
// getDispatcherCount is just for inner test use, not public use.
func (h *OpenAPIV2) getDispatcherCount(c *gin.Context) {
	changefeedDisplayName, ok := validateChangefeedIDParam(c)
	if !ok {
		return
	}

	cfInfo, err := h.getChangeFeed(c.Request.Context(), changefeedDisplayName.Keyspace, changefeedDisplayName.Name)
	if err != nil {
		_ = c.Error(err)
		return
	}

	if cfInfo.MaintainerAddr == "" {
		_ = c.Error(errors.New("Can't not find maintainer for changefeed: " + changefeedDisplayName.Name))
		return
	}

	selfInfo, err := h.server.SelfInfo()
	if err != nil {
		_ = c.Error(err)
		return
	}

	if cfInfo.MaintainerAddr != selfInfo.AdvertiseAddr {
		// Forward the request to the maintainer
		middleware.ForwardToServer(c, selfInfo.ID, cfInfo.MaintainerAddr)
		c.Abort()
		return
	}

	changefeedID := common.ChangeFeedID{
		Id:          cfInfo.GID,
		DisplayName: common.NewChangeFeedDisplayName(cfInfo.ID, cfInfo.Keyspace),
	}

	maintainerManager := h.server.GetMaintainerManager()
	maintainer, ok := maintainerManager.GetMaintainerForChangefeed(changefeedID)

	if !ok {
		log.Error("maintainer not found for changefeed in this node", zap.String("GID", changefeedID.Id.String()), zap.String("changefeed", changefeedID.String()))
		_ = c.Error(errors.ErrMaintainerNotFounded)
		return
	}

	mode, _ := strconv.ParseInt(c.Query("mode"), 10, 64)
	number := maintainer.GetDispatcherCount(mode)
	c.JSON(http.StatusOK, &DispatcherCount{Count: number})
}

// status returns the status of a changefeed.
// Usage:
// curl -X GET http://127.0.0.1:8300/api/v2/changefeeds/changefeed-test1/status
func runtimeChangefeed(
	ctx context.Context, co server.Coordinator, id common.ChangeFeedDisplayName,
) (*config.ChangeFeedInfo, *config.ChangeFeedStatus, error) {
	if reader, ok := co.(interface {
		GetRuntimeChangefeed(context.Context, common.ChangeFeedDisplayName) (*config.ChangeFeedInfo, *config.ChangeFeedStatus, error)
	}); ok {
		return reader.GetRuntimeChangefeed(ctx, id)
	}
	return co.GetChangefeed(ctx, id)
}

func (h *OpenAPIV2) status(c *gin.Context) {
	changefeedDisplayName := common.NewChangeFeedDisplayName(c.Param(api.APIOpVarChangefeedID), GetKeyspaceValueWithDefault(c))
	co, err := h.server.GetCoordinator()
	if err != nil {
		_ = c.Error(err)
		return
	}

	ok, err := isInitialized(co)
	if err != nil || !ok {
		_ = c.Error(err)
		return
	}

	info, status, err := runtimeChangefeed(c, co, changefeedDisplayName)
	if err != nil {
		_ = c.Error(err)
		return
	}
	middleware.SetKeyspaceInContext(c, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: info.KeyspaceID},
		Name:     info.ChangefeedID.Keyspace(),
	})
	if !middleware.AuthenticateRequest(c, h.server) {
		return
	}
	var (
		lastError   *config.RunningError
		lastWarning *config.RunningError
	)
	if info.Error != nil &&
		oracle.GetTimeFromTS(status.CheckpointTs).Before(info.Error.Time) {
		err := &config.RunningError{
			Time:    info.Error.Time,
			Addr:    info.Error.Addr,
			Code:    info.Error.Code,
			Message: info.Error.Message,
		}
		switch info.State {
		case config.StateFailed:
			lastError = err
		case config.StateWarning:
			lastWarning = err
		}
	}

	c.JSON(http.StatusOK, &ChangefeedStatus{
		State:        string(info.State),
		CheckpointTs: status.CheckpointTs,
		// FIXME: add correct resolvedTs
		ResolvedTs:  status.CheckpointTs,
		LastError:   lastError,
		LastWarning: lastWarning,
	})
}

// synced returns the sync state of a changefeed.
// Usage:
// curl -X GET http://127.0.0.1:8300/api/v2/changefeeds/changefeed-test1/synced
func (h *OpenAPIV2) synced(c *gin.Context) {
	changefeedDisplayName := common.NewChangeFeedDisplayName(c.Param(api.APIOpVarChangefeedID), GetKeyspaceValueWithDefault(c))
	co, err := h.server.GetCoordinator()
	if err != nil {
		_ = c.Error(err)
		return
	}

	ok, err := isInitialized(co)
	if err != nil || !ok {
		_ = c.Error(err)
		return
	}

	co.RequestResolvedTsFromLogCoordinator(c, changefeedDisplayName)
	info, status, err := runtimeChangefeed(c, co, changefeedDisplayName)
	if err != nil {
		_ = c.Error(err)
		return
	}

	syncedCheckInterval := util.GetOrZero(info.Config.SyncedStatus.SyncedCheckInterval)
	checkpointInterval := util.GetOrZero(info.Config.SyncedStatus.CheckpointInterval)

	if syncedCheckInterval == 0 || checkpointInterval == 0 {
		syncedCheckInterval = util.GetOrZero(config.GetDefaultReplicaConfig().SyncedStatus.SyncedCheckInterval)
		checkpointInterval = util.GetOrZero(config.GetDefaultReplicaConfig().SyncedStatus.CheckpointInterval)
	}

	// get time from pd
	ctx := c.Request.Context()
	ts, _, err := h.server.GetPdClient().GetTS(ctx)
	if err != nil {
		_ = c.Error(errors.ErrPDEtcdAPIError.GenWithStackByArgs("fail to get ts from pd client"))
		return
	}

	// If physcialNow - lastSyncedTs > SyncedCheckInterval && physcialNow - CheckpointTs < CheckpointInterval
	//         --> reach strict synced status
	if (ts-oracle.ExtractPhysical(status.LastSyncedTs) > syncedCheckInterval*1000) &&
		(ts-oracle.ExtractPhysical(status.CheckpointTs) < checkpointInterval*1000) {
		c.JSON(http.StatusOK, SyncedStatus{
			Synced:           true,
			SinkCheckpointTs: api.JSONTime(oracle.GetTimeFromTS(status.CheckpointTs)),
			PullerResolvedTs: api.JSONTime(oracle.GetTimeFromTS(status.LogCoordinatorResolvedTs)),
			LastSyncedTs:     api.JSONTime(oracle.GetTimeFromTS(status.LastSyncedTs)),
			NowTs:            api.JSONTime(time.Unix(ts/1e3, 0)),
			Info:             "The data syncing is finished",
		})
		return
	}

	// If physcialNow - lastSyncedTs > SyncedCheckInterval && physcialNow - CheckpointTs > CheckpointInterval
	//         we should consider the situation that pd or tikv region is not healthy and blocked the advancing resolveTs.
	//         if pullerResolvedTs - checkpointTs > CheckpointInterval-->  data is not synced
	//         otherwise, if pd & tikv is healthy --> data is not synced
	//                    if not healthy --> data is synced
	if ts-oracle.ExtractPhysical(status.LastSyncedTs) > syncedCheckInterval*1000 {
		var message string
		if oracle.ExtractPhysical(status.LogCoordinatorResolvedTs)-oracle.ExtractPhysical(status.CheckpointTs) < checkpointInterval*1000 {
			message = fmt.Sprintf("Please check whether PD is online and TiKV Regions are all available. " +
				"If PD is offline or some TiKV regions are not available, it means that the data syncing process is complete. " +
				"If the gap is large, such as a few minutes, it means that some regions in TiKV are unavailable. " +
				"Otherwise, if the gap is small and PD is online, it means the data syncing is incomplete, so please wait")
		} else {
			message = "The data syncing is not finished, please wait"
		}
		c.JSON(http.StatusOK, SyncedStatus{
			Synced:           false,
			SinkCheckpointTs: api.JSONTime(oracle.GetTimeFromTS(status.CheckpointTs)),
			PullerResolvedTs: api.JSONTime(oracle.GetTimeFromTS(status.LogCoordinatorResolvedTs)),
			LastSyncedTs:     api.JSONTime(oracle.GetTimeFromTS(status.LastSyncedTs)),
			NowTs:            api.JSONTime(time.Unix(ts/1e3, 0)),
			Info:             message,
		})
		return
	}

	// If physcialNow - lastSyncedTs < SyncedCheckInterval --> data is not synced
	c.JSON(http.StatusOK, SyncedStatus{
		Synced:           false,
		SinkCheckpointTs: api.JSONTime(oracle.GetTimeFromTS(status.CheckpointTs)),
		PullerResolvedTs: api.JSONTime(oracle.GetTimeFromTS(status.LogCoordinatorResolvedTs)),
		LastSyncedTs:     api.JSONTime(oracle.GetTimeFromTS(status.LastSyncedTs)),
		NowTs:            api.JSONTime(time.Unix(ts/1e3, 0)),
		Info:             "The data syncing is not finished, please wait",
	})
}

func getVerifiedTables(
	ctx context.Context,
	changefeedID common.ChangeFeedID,
	replicaConfig *config.ReplicaConfig,
	storage kv.Storage, startTs uint64,
	scheme string, topic string, protocol config.Protocol,
) ([]common.TableName, []common.TableName, []common.TableName, error) {
	f, err := filter.NewFilter(replicaConfig.Filter, "", util.GetOrZero(replicaConfig.CaseSensitive), util.GetOrZero(replicaConfig.ForceReplicate))
	if err != nil {
		return nil, nil, nil, err
	}
	tableInfos, ineligibleTables, eligibleTables, allTables, err := schemastore.VerifyTables(f, storage, startTs)
	if err != nil {
		return nil, nil, nil, err
	}

	err = f.Verify(tableInfos)
	if err != nil {
		return nil, nil, nil, err
	}

	if err := verifyTablesForSink(replicaConfig, scheme, topic, protocol, tableInfos); err != nil {
		return nil, nil, nil, err
	}

	if err := verifyRouteConflict(changefeedID, eligibleTables, ineligibleTables, replicaConfig); err != nil {
		return nil, nil, nil, err
	}

	if ctx.Err() != nil {
		return nil, nil, nil, errors.Trace(ctx.Err())
	}

	return ineligibleTables, eligibleTables, allTables, nil
}

func verifyTablesForSink(
	replicaConfig *config.ReplicaConfig,
	scheme string,
	topic string,
	protocol config.Protocol,
	tableInfos []*common.TableInfo,
) error {
	if config.IsMySQLCompatibleScheme(scheme) {
		matcher, err := ordering.NewTxnOrderMatcher(replicaConfig.Sink.GetTxnOrderTables(scheme), util.GetOrZero(replicaConfig.CaseSensitive))
		if err != nil {
			return err
		}
		for _, tableInfo := range tableInfos {
			if tableInfo.IsEligible(util.GetOrZero(replicaConfig.ForceReplicate)) && tableInfo.IsPartitionTable() &&
				matcher.Match(tableInfo.GetSchemaName(), tableInfo.GetTableName()) {
				return errors.ErrInvalidReplicaConfig.GenWithStackByArgs(
					"sink.mysql-config.txn-order-tables does not support partitioned table " + tableInfo.TableName.String())
			}
		}
		return nil
	}
	if config.IsStorageScheme(scheme) {
		selectors, err := columnselector.New(replicaConfig.Sink, util.GetOrZero(replicaConfig.CaseSensitive))
		if err != nil {
			return err
		}
		return selectors.VerifyTables(tableInfos, nil)
	}

	if !config.IsMQScheme(scheme) {
		return nil
	}

	isAvroLike := protocol == config.ProtocolAvro || protocol == config.ProtocolDebeziumAvro
	eventRouter, err := eventrouter.NewEventRouter(replicaConfig.Sink, util.GetOrZero(replicaConfig.CaseSensitive), topic, config.IsPulsarScheme(scheme), isAvroLike)
	if err != nil {
		return err
	}
	if err = eventRouter.VerifyTables(tableInfos); err != nil {
		return err
	}

	selectors, err := columnselector.New(replicaConfig.Sink, util.GetOrZero(replicaConfig.CaseSensitive))
	if err != nil {
		return err
	}
	return selectors.VerifyTables(tableInfos, eventRouter)
}

func verifyRouteConflict(
	changefeedID common.ChangeFeedID,
	eligibleTables []common.TableName,
	ineligibleTables []common.TableName,
	replicaCfg *config.ReplicaConfig,
) error {
	if replicaCfg == nil || replicaCfg.Sink == nil || len(replicaCfg.Sink.DispatchRules) == 0 {
		return nil
	}
	if util.GetOrZero(replicaCfg.ForceReplicate) {
		return routing.ValidateNoStaticRouteConflict(
			changefeedID,
			util.GetOrZero(replicaCfg.CaseSensitive),
			replicaCfg.Sink.DispatchRules,
			eligibleTables,
			ineligibleTables,
		)
	}
	return routing.ValidateNoStaticRouteConflict(
		changefeedID,
		util.GetOrZero(replicaCfg.CaseSensitive),
		replicaCfg.Sink.DispatchRules,
		eligibleTables,
	)
}

func GetKeyspaceValueWithDefault(c *gin.Context) string {
	if kerneltype.IsClassic() {
		return common.DefaultKeyspaceName
	}

	keyspace := c.Query(api.APIOpVarKeyspace)
	if keyspace == "" {
		keyspace = common.DefaultKeyspaceName
	}
	return keyspace
}
