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

package source

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/sink/helper"
	"github.com/pingcap/ticdc/pkg/cloudstorage"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	storageScanInterval = 2 * time.Second
	// The deepest data directory is <schema>/<table>/<version>/<partition>/<date>.
	storageDiscoveryDepth   = 5
	defaultS3Region         = "us-east-1"
	storageReadBatchFiles   = 16
	multiDispatcherSentinel = "\x00"
)

// storageMetadata decodes the root cloud-storage metadata checkpoint file.
type storageMetadata struct {
	CheckpointTs uint64 `json:"checkpoint-ts"`
}

// storageIndexRange bounds new contiguous DML file indices to read for a key.
type storageIndexRange struct {
	start uint64
	end   uint64
}

// storageRange represents a pending sequential cursor over DML files under key.
type storageRange struct {
	key             cloudstorage.DMLPathKey
	index           cloudstorage.FileIndex
	end             uint64 // The pending range is expanded one file at a time.
	multiDispatcher bool
}

type storageFileReadSpec struct {
	item    storageRange
	schema  *cloudstorage.SchemaFile
	tableID int64
	isMulti bool
	path    string
	data    []byte
}

// storageReader incrementally scans cloud-storage schema and DML index files.
type storageReader struct {
	// tableIDs assigns stable synthetic TableIDs per (schema, table, partition).
	tableIDs         map[common.TableName]int64
	tableDispatchers map[int64]string
	nextTableID      int64
	storage          storeapi.Storage
	dateSeparator    config.DateSeparator
	fileExtension    string
	fileIndexWidth   int
	sourceCheckpoint uint64
	watermark        uint64
	// schemas caches loaded SchemaFile entries until retired past ddlWatermarks.
	schemas map[cloudstorage.SchemaPathKey]*cloudstorage.SchemaFile
	// pathTableKeys maps filesystem-sanitized path keys back to quoted table names.
	pathTableKeys map[string]string
	// fileIndices tracks the highest dispatched file index per path and dispatcher.
	fileIndices map[cloudstorage.DMLPathKey]map[cloudstorage.FileIndexKey]uint64
	// mu guards ddlWatermarks updated concurrently by conductor via MarkProcessed.
	ddlWatermarks map[string]uint64
	mu            sync.Mutex
	ranges        []storageRange
	scanned       bool
	// dispatchedFiles counts DML files read since the last completed scan was reported.
	dispatchedFiles uint64
	scanDuration    time.Duration
	scanInterval    time.Duration
	// Listing a directory needs a client that returns common prefixes.
	bucket     string
	bucketPath string
	localPath  string
	s3Client   *s3.Client
}

// newStorageReader opens the storage described by the upstream URI.
func newStorageReader(ctx context.Context, opts Options) *storageReader {
	replicaConfig := opts.ReplicaConfig

	storage, err := util.GetExternalStorageWithDefaultTimeout(ctx, opts.UpstreamURI.String())
	if err != nil {
		log.Panic("storage client initialization failed", zap.Error(err))
	}

	scanInterval := opts.FlushInterval
	if scanInterval <= 0 {
		scanInterval = storageScanInterval
	}

	reader := &storageReader{
		storage:          storage,
		dateSeparator:    util.GetOrZero(replicaConfig.Sink.DateSeparator),
		fileExtension:    helper.GetFileExtension(opts.CodecConfig.Protocol),
		fileIndexWidth:   util.GetOrZero(replicaConfig.Sink.FileIndexWidth),
		scanInterval:     scanInterval,
		schemas:          make(map[cloudstorage.SchemaPathKey]*cloudstorage.SchemaFile),
		pathTableKeys:    make(map[string]string),
		fileIndices:      make(map[cloudstorage.DMLPathKey]map[cloudstorage.FileIndexKey]uint64),
		ddlWatermarks:    make(map[string]uint64),
		tableIDs:         make(map[common.TableName]int64),
		tableDispatchers: make(map[int64]string),
	}

	switch opts.UpstreamURI.Scheme {
	case "file", "local":
		reader.localPath = opts.UpstreamURI.Path
	case "s3", "ks3", "oss":
		reader.bucket = opts.UpstreamURI.Host
		reader.bucketPath = opts.UpstreamURI.Path
		reader.s3Client = newS3Client(ctx, opts.UpstreamURI)
	case config.GCSScheme, config.GSScheme, config.AzblobScheme, config.AzureScheme:
	default:
		log.Panic("storage consumer does not support the storage schema", zap.String("scheme", opts.UpstreamURI.Scheme))
	}
	return reader
}

func (c *storageReader) schemaWatermarkLocked(key cloudstorage.SchemaPathKey, schema *cloudstorage.SchemaFile) uint64 {
	if schema != nil && schema.Schema != "" {
		return c.ddlWatermarks[common.QuoteSchema(schema.Schema, schema.Table)]
	}
	pathKey := key.GetKey()
	if realKey, ok := c.pathTableKeys[pathKey]; ok {
		return c.ddlWatermarks[realKey]
	}
	return c.ddlWatermarks[pathKey]
}

func (c *storageReader) schemaWatermark(key cloudstorage.SchemaPathKey, schema *cloudstorage.SchemaFile) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.schemaWatermarkLocked(key, schema)
}

func (c *storageReader) scanFiles(ctx context.Context) (map[cloudstorage.DMLPathKey]map[cloudstorage.FileIndexKey]storageIndexRange, error) {
	// Read already rejects older schema versions after observing their DDL.
	// Retire those caches at the next scan, after its captured inputs are drained.
	c.mu.Lock()
	for key := range c.fileIndices {
		if key.TableVersion < c.schemaWatermarkLocked(key.SchemaPathKey, c.schemas[key.SchemaPathKey]) {
			delete(c.fileIndices, key)
		}
	}

	for key, schema := range c.schemas {
		if key.TableVersion < c.schemaWatermarkLocked(key, schema) {
			delete(c.schemas, key)
		}
	}
	c.mu.Unlock()

	files := make(map[cloudstorage.DMLPathKey]map[cloudstorage.FileIndexKey]storageIndexRange)

	if c.localPath != "" || c.s3Client != nil {
		if err := c.discoverDir(ctx, "", 0, files); err != nil {
			return nil, err
		}
		return files, nil
	}

	if err := c.walkStorage(ctx, files); err != nil {
		return nil, err
	}

	return files, nil
}

func (c *storageReader) walkStorage(
	ctx context.Context,
	files map[cloudstorage.DMLPathKey]map[cloudstorage.FileIndexKey]storageIndexRange,
) error {
	return c.storage.WalkDir(ctx, &storeapi.WalkOption{SubDir: ""}, func(filePath string, _ int64) error {
		normalized := strings.TrimPrefix(filePath, "/")

		switch {
		case cloudstorage.IsSchemaFile(normalized):
			key, added, err := c.readSchema(ctx, normalized)
			if err != nil {
				return err
			}

			if added {
				files[cloudstorage.NewSchemaFileDMLPathKey(key)] = nil
			}
		case strings.HasSuffix(normalized, ".index"):
			var key cloudstorage.DMLPathKey
			if key.ParseIndexFilePath(c.dateSeparator, normalized) == nil {
				if err := c.addIndex(ctx, key, normalized, files); err != nil {
					return err
				}
			}
		}

		return nil
	})
}

// discoverDir finds data directories and schema files below dir. Only
// directories are listed; the data files themselves are read from the index.
func (c *storageReader) discoverDir(
	ctx context.Context, dir string, depth int,
	files map[cloudstorage.DMLPathKey]map[cloudstorage.FileIndexKey]storageIndexRange,
) error {
	dirs, _, err := c.listEntries(ctx, dir)
	if err != nil {
		return err
	}

	var skipMetaDir bool
	if depth > 0 && slices.Contains(dirs, "meta") {
		meta := path.Join(dir, "meta")
		metaDirs, names, err := c.listEntries(ctx, meta)
		if err != nil {
			return err
		}

		indices := make([]string, 0, len(names))
		for _, name := range names {
			fullPath := path.Join(meta, name)

			switch {
			case strings.HasSuffix(name, ".index"):
				indices = append(indices, fullPath)
			case cloudstorage.IsSchemaFile(fullPath):
				key, added, err := c.readSchema(ctx, fullPath)
				if err != nil {
					return err
				}

				if added {
					files[cloudstorage.NewSchemaFileDMLPathKey(key)] = nil
				}
			}
		}

		if len(indices) > 0 {
			matched := false
			for _, indexPath := range indices {
				var key cloudstorage.DMLPathKey
				if key.ParseIndexFilePath(c.dateSeparator, indexPath) != nil {
					continue
				}

				matched = true
				if err := c.addIndex(ctx, key, indexPath, files); err != nil {
					return err
				}
			}

			if matched {
				return nil
			}
		}

		// Keep descending into "meta" when it is a table under a database (depth == 1 with
		// subdirs) or a database at root (depth == 0); skip pure metadata directories.
		skipMetaDir = depth >= 2 || len(metaDirs) == 0
	}

	if depth == storageDiscoveryDepth {
		return nil
	}

	for _, child := range dirs {
		if child == "meta" && skipMetaDir {
			continue
		}

		if err := c.discoverDir(ctx, path.Join(dir, child), depth+1, files); err != nil {
			return err
		}
	}

	return nil
}

// addIndex records any new DML file range referenced by indexPath.
func (c *storageReader) addIndex(
	ctx context.Context, key cloudstorage.DMLPathKey, indexPath string,
	files map[cloudstorage.DMLPathKey]map[cloudstorage.FileIndexKey]storageIndexRange,
) error {
	if (c.sourceCheckpoint > 0 && key.TableVersion > c.sourceCheckpoint) ||
		key.TableVersion < c.schemaWatermark(key.SchemaPathKey, c.schemas[key.SchemaPathKey]) {
		return nil
	}

	index, err := c.readIndex(ctx, indexPath)
	if err != nil {
		return err
	}

	indices := c.fileIndices[key]
	if indices == nil {
		indices = make(map[cloudstorage.FileIndexKey]uint64)
		c.fileIndices[key] = indices
	}

	previous := indices[index.FileIndexKey]
	indices[index.FileIndexKey] = max(previous, index.Idx)
	if index.Idx > previous {
		if files[key] == nil {
			files[key] = make(map[cloudstorage.FileIndexKey]storageIndexRange)
		}

		files[key][index.FileIndexKey] = storageIndexRange{
			start: previous + 1,
			end:   index.Idx,
		}
	}

	return nil
}

// listEntries returns the immediate child directories and files of dir.
func (c *storageReader) listEntries(ctx context.Context, dir string) ([]string, []string, error) {
	if c.localPath != "" {
		entries, err := os.ReadDir(filepath.Join(c.localPath, filepath.FromSlash(dir)))
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, nil
		}
		if err != nil {
			return nil, nil, errors.WrapError(errors.ErrExternalStorageAPI, err)
		}

		dirs := make([]string, 0, len(entries))
		files := make([]string, 0, len(entries))
		for _, entry := range entries {
			if entry.IsDir() {
				dirs = append(dirs, entry.Name())
				continue
			}
			files = append(files, entry.Name())
		}

		return dirs, files, nil
	}

	prefix := c.s3Prefix(dir)
	request := &s3.ListObjectsV2Input{
		Bucket:    aws.String(c.bucket),
		Prefix:    aws.String(prefix),
		Delimiter: aws.String("/"),
	}

	var dirs, files []string
	for {
		output, err := c.s3Client.ListObjectsV2(ctx, request)
		if err != nil {
			return nil, nil, errors.WrapError(errors.ErrExternalStorageAPI, err)
		}

		for _, commonPrefix := range output.CommonPrefixes {
			name := strings.Trim(strings.TrimPrefix(aws.ToString(commonPrefix.Prefix), prefix), "/")
			if name != "" {
				dirs = append(dirs, name)
			}
		}

		for _, object := range output.Contents {
			name := strings.TrimPrefix(aws.ToString(object.Key), prefix)
			if name != "" && !strings.Contains(name, "/") {
				files = append(files, name)
			}
		}

		if !aws.ToBool(output.IsTruncated) {
			break
		}

		request.ContinuationToken = output.NextContinuationToken
	}

	slices.Sort(dirs)
	slices.Sort(files)

	return dirs, files, nil
}

func (c *storageReader) s3Prefix(dir string) string {
	prefix := path.Join(strings.Trim(c.bucketPath, "/"), strings.Trim(dir, "/"))
	if prefix != "" {
		prefix += "/"
	}
	return prefix
}

func (c *storageReader) readIndex(ctx context.Context, path string) (cloudstorage.FileIndex, error) {
	data, err := c.storage.ReadFile(ctx, path)
	if err != nil {
		return cloudstorage.FileIndex{}, err
	}
	index, err := cloudstorage.ParseFileIndexFromFileName(strings.TrimSuffix(string(data), "\n"), c.fileExtension)
	if err != nil {
		log.Error("parse storage index file failed", zap.String("path", path), zap.Error(err))
		return cloudstorage.FileIndex{}, err
	}
	return index, nil
}

func (c *storageReader) readSchema(ctx context.Context, path string) (cloudstorage.SchemaPathKey, bool, error) {
	var key cloudstorage.SchemaPathKey
	key.Parse(path)

	if (c.sourceCheckpoint > 0 && key.TableVersion > c.sourceCheckpoint) ||
		c.schemas[key] != nil ||
		key.TableVersion < c.schemaWatermark(key, nil) {
		return key, false, nil
	}

	data, err := c.storage.ReadFile(ctx, path)
	if err != nil {
		return key, false, err
	}

	var file cloudstorage.SchemaFile
	if err := json.Unmarshal(data, &file); err != nil {
		return key, false, errors.WrapError(errors.ErrCodecDecode, err)
	}

	_, checksumText, found := strings.CutLast(path, "_")
	if !found {
		return key, false, errors.ErrStorageSinkInvalidFileName.FastGen("Storage schema file name does not contain a checksum")
	}
	checksumText = strings.TrimSuffix(checksumText, ".json")
	checksum, err := strconv.ParseUint(checksumText, 10, 32)
	if err != nil {
		return key, false, errors.WrapError(errors.ErrStorageSinkInvalidFileName, err)
	}

	if file.Checksum() != uint32(checksum) || key.TableVersion != file.TableVersion {
		return key, false, errors.ErrCodecDecode.FastGen("Storage schema checksum or table version does not match its path")
	}

	if file.Schema != "" {
		if realKey := common.QuoteSchema(file.Schema, file.Table); realKey != key.GetKey() {
			c.pathTableKeys[key.GetKey()] = realKey
		}
	}

	if file.TableVersion < c.schemaWatermark(key, &file) {
		return key, false, nil
	}

	c.schemas[key] = &file
	return key, true, nil
}

func (c *storageReader) Read(ctx context.Context) ([]*Payload, error) {
	for {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		if len(c.ranges) == 0 {
			if c.scanned && c.sourceCheckpoint > c.watermark {
				c.watermark = c.sourceCheckpoint
				// The metadata checkpoint covers every file in the completed scan.
				log.Info("storage scan done",
					zap.Uint64("checkpointTs", c.sourceCheckpoint),
					zap.Uint64("files", c.dispatchedFiles),
					zap.Int("tables", len(c.schemas)),
					zap.Duration("duration", c.scanDuration))
				c.dispatchedFiles = 0
				return []*Payload{{Kind: PayloadStorageWatermark, Watermark: c.sourceCheckpoint}}, nil
			}
			if c.scanned {
				select {
				case <-ctx.Done():
					return nil, context.Cause(ctx)
				case <-time.After(c.scanInterval):
				}
			}

			start := time.Now()
			if err := c.scanInputs(ctx); err != nil {
				return nil, err
			}
			c.scanDuration = time.Since(start)
			continue
		}
		item := c.ranges[0]
		key := item.key
		// Ranges are sorted by TableVersion ascending, and every row or DDL under
		// a schema version has CommitTs >= TableVersion. Once every lower-version
		// range has been dispatched, advancing the watermark up to
		// min(key.TableVersion-1, c.sourceCheckpoint) lets the writer flush
		// earlier versions before the full scan finishes.
		if c.sourceCheckpoint > 0 && key.TableVersion > 0 {
			if candidate := min(key.TableVersion-1, c.sourceCheckpoint); candidate > c.watermark {
				c.watermark = candidate
				return []*Payload{{Kind: PayloadStorageWatermark, Watermark: candidate}}, nil
			}
		}
		schema := c.schemas[key.SchemaPathKey]
		ddlWatermark := c.schemaWatermark(key.SchemaPathKey, schema)

		if key.IsSchemaFileDMLPathKey() {
			c.popHeadRange()
			if schema.Query == "" || key.TableVersion <= ddlWatermark {
				continue
			}
			return []*Payload{{Kind: PayloadStorageDDL, File: &File{Schema: schema}}}, nil
		}

		if key.TableVersion < ddlWatermark {
			c.popHeadRange()
			c.fileIndices[key][item.index.FileIndexKey] = max(item.index.Idx, item.end)
			continue
		}

		specs := c.collectDMLBatch(ddlWatermark)
		if len(specs) == 1 {
			data, err := c.storage.ReadFile(ctx, specs[0].path)
			if err != nil {
				return nil, err
			}
			specs[0].data = data
		} else {
			g, gCtx := errgroup.WithContext(ctx)
			for i := range specs {
				idx := i
				g.Go(func() error {
					data, err := c.storage.ReadFile(gCtx, specs[idx].path)
					if err != nil {
						return err
					}
					specs[idx].data = data
					return nil
				})
			}
			if err := g.Wait(); err != nil {
				return nil, err
			}
		}

		payloads := make([]*Payload, len(specs))
		for i, spec := range specs {
			c.fileIndices[spec.item.key][spec.item.index.FileIndexKey] = spec.item.index.Idx
			payloads[i] = &Payload{
				Kind:  PayloadStorageDML,
				Value: spec.data,
				File: &File{
					Schema:          spec.schema,
					TableID:         spec.tableID,
					MultiDispatcher: spec.isMulti,
				},
			}
		}
		return payloads, nil
	}
}

func (c *storageReader) popHeadRange() storageRange {
	item := c.ranges[0]
	c.ranges[0] = storageRange{}
	c.ranges = c.ranges[1:]
	if len(c.ranges) == 0 {
		c.ranges = nil
	}
	c.dispatchedFiles++
	return item
}

func (c *storageReader) stepRange(ddlWatermark uint64) storageRange {
	item := c.ranges[0]
	if item.index.Idx < item.end && item.key.TableVersion >= ddlWatermark {
		c.ranges[0].index.Idx++
		return item
	}
	return c.popHeadRange()
}

func (c *storageReader) resolveTableMeta(item storageRange, schema *cloudstorage.SchemaFile) (int64, bool) {
	schemaName, tableName := item.key.Schema, item.key.Table
	if schema.Schema != "" {
		schemaName, tableName = schema.Schema, schema.Table
	}
	idKey := common.TableName{
		Schema:  schemaName,
		Table:   tableName,
		TableID: item.key.PartitionNum,
	}
	tableID := c.tableIDs[idKey]
	if tableID == 0 {
		c.nextTableID++
		tableID = c.nextTableID
		c.tableIDs[idKey] = tableID
	}

	prev, ok := c.tableDispatchers[tableID]
	if prev == multiDispatcherSentinel {
		return tableID, true
	}
	if item.multiDispatcher {
		c.tableDispatchers[tableID] = multiDispatcherSentinel
		return tableID, true
	}
	if disp := item.index.DispatcherID; disp != "" {
		if !ok {
			c.tableDispatchers[tableID] = disp
		} else if prev != disp {
			c.tableDispatchers[tableID] = multiDispatcherSentinel
			return tableID, true
		}
	}
	return tableID, false
}

func (c *storageReader) collectDMLBatch(firstDDLWatermark uint64) []storageFileReadSpec {
	specs := make([]storageFileReadSpec, 0, min(len(c.ranges), storageReadBatchFiles))
	ddlWatermark := firstDDLWatermark
	var prevKey cloudstorage.SchemaPathKey

	for len(specs) < storageReadBatchFiles && len(c.ranges) > 0 {
		head := c.ranges[0]
		key := head.key
		if len(specs) > 0 {
			if key.IsSchemaFileDMLPathKey() {
				break
			}
			if c.sourceCheckpoint > 0 && key.TableVersion > 0 && min(key.TableVersion-1, c.sourceCheckpoint) > c.watermark {
				break
			}
			if key.SchemaPathKey != prevKey {
				ddlWatermark = c.schemaWatermark(key.SchemaPathKey, c.schemas[key.SchemaPathKey])
			}
			if key.TableVersion < ddlWatermark {
				break
			}
		}
		prevKey = key.SchemaPathKey
		schema := c.schemas[key.SchemaPathKey]
		item := c.stepRange(ddlWatermark)
		tableID, isMulti := c.resolveTableMeta(item, schema)
		specs = append(specs, storageFileReadSpec{
			item:    item,
			schema:  schema,
			tableID: tableID,
			isMulti: isMulti,
			path:    item.key.GenerateDMLFilePath(&item.index, c.fileExtension, c.fileIndexWidth),
		})
	}
	return specs
}

func (c *storageReader) scanInputs(ctx context.Context) error {
	c.scanned = true

	exists, err := c.storage.FileExists(ctx, "metadata")
	if err != nil {
		return err
	}

	if exists {
		data, err := c.storage.ReadFile(ctx, "metadata")
		if err != nil {
			return err
		}

		var metadata storageMetadata
		if err := json.Unmarshal(data, &metadata); err != nil {
			return errors.WrapError(errors.ErrCodecDecode, err)
		}

		c.sourceCheckpoint = max(c.sourceCheckpoint, metadata.CheckpointTs)
	}

	files, err := c.scanFiles(ctx)
	if err != nil {
		return err
	}

	keys := slices.SortedFunc(maps.Keys(files), cloudstorage.CompareDMLPathKey)
	for _, key := range keys {
		if key.IsSchemaFileDMLPathKey() {
			c.ranges = append(c.ranges, storageRange{key: key})
			continue
		}

		indexKeys := slices.SortedFunc(maps.Keys(files[key]), func(a, b cloudstorage.FileIndexKey) int {
			if byDispatcher := cmp.Compare(a.DispatcherID, b.DispatcherID); byDispatcher != 0 {
				return byDispatcher
			}

			if a.EnableTableAcrossNodes == b.EnableTableAcrossNodes {
				return 0
			}

			if a.EnableTableAcrossNodes {
				return 1
			}

			return -1
		})

		multiDispatcher := len(indexKeys) > 1
		for _, indexKey := range indexKeys {
			span := files[key][indexKey]
			c.ranges = append(c.ranges, storageRange{
				key: key,
				index: cloudstorage.FileIndex{
					FileIndexKey: indexKey,
					Idx:          span.start,
				},
				end:             span.end,
				multiDispatcher: multiDispatcher,
			})
		}
	}

	return nil
}

// storageReader scans files in order, so its inputs carry no partition.
func (*storageReader) Partitions() int32 {
	return 0
}

func (c *storageReader) MarkProcessed(tables []event.SchemaTableName, timestamp uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, table := range tables {
		key := common.QuoteSchema(table.SchemaName, table.TableName)
		c.ddlWatermarks[key] = max(c.ddlWatermarks[key], timestamp)
	}
}

func (c *storageReader) Close() {
	c.storage.Close()
}

func newS3Client(ctx context.Context, uri *url.URL) *s3.Client {
	backend, err := objstore.ParseBackend(uri.String(), nil)
	if err != nil {
		log.Panic("storage client initialization failed", zap.String("uri", util.MaskSensitiveDataInURIForError(uri.String())))
	}

	s3Backend := backend.GetS3()

	region := s3Backend.GetRegion()
	cfgOpts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(cmp.Or(region, defaultS3Region)),
	}
	profile := s3Backend.GetProfile()
	if profile != "" {
		cfgOpts = append(cfgOpts, awsconfig.WithSharedConfigProfile(profile))
	}
	accessKey := s3Backend.GetAccessKey()
	secretKey := s3Backend.GetSecretAccessKey()
	sessionToken := s3Backend.GetSessionToken()
	if profile == "" && cmp.Or(accessKey, secretKey, sessionToken) != "" {
		cfgOpts = append(cfgOpts, awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			accessKey,
			secretKey,
			sessionToken,
		)))
	}

	cfg, err := awsconfig.LoadDefaultConfig(ctx, cfgOpts...)
	if err != nil {
		log.Panic("storage client initialization failed", zap.Error(err))
	}

	if roleARN := s3Backend.GetRoleArn(); roleARN != "" {
		// Create STS client before overriding cfg.Credentials with the assumed-role provider.
		stsClient := sts.NewFromConfig(cfg)
		var assumeOpts []func(*stscreds.AssumeRoleOptions)
		if externalID := s3Backend.GetExternalId(); externalID != "" {
			assumeOpts = append(assumeOpts, func(o *stscreds.AssumeRoleOptions) {
				o.ExternalID = aws.String(externalID)
			})
		}
		cfg.Credentials = aws.NewCredentialsCache(stscreds.NewAssumeRoleProvider(stsClient, roleARN, assumeOpts...))
	}

	var options []func(*s3.Options)
	endpoint := s3Backend.GetEndpoint()
	if endpoint != "" {
		options = append(options, func(o *s3.Options) {
			o.BaseEndpoint = aws.String(endpoint)
		})
	}
	if endpoint != "" || s3Backend.GetForcePathStyle() {
		options = append(options, func(o *s3.Options) {
			o.UsePathStyle = true
		})
	}

	client := s3.NewFromConfig(cfg, options...)

	// Only an AWS bucket served without an endpoint needs region detection.
	provider := s3Backend.GetProvider()
	if region != "" || endpoint != "" || (provider != "" && !strings.EqualFold(provider, "aws")) {
		return client
	}

	bucket := cmp.Or(s3Backend.GetBucket(), uri.Host)
	detected, err := manager.GetBucketRegion(ctx, client, bucket, func(o *s3.Options) {
		if cred := client.Options().Credentials; cred != nil {
			o.Credentials = cred
		}
	})
	if err != nil {
		log.Panic("detect storage bucket region failed", zap.String("bucket", bucket), zap.Error(err))
	}

	if detected == "" || detected == cfg.Region {
		return client
	}
	cfg.Region = detected
	return s3.NewFromConfig(cfg, options...)
}
