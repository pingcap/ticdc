// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"cmp"
	"context"
	"io"
	"io/fs"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/gogo/protobuf/proto"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
)

// Wire-compatible projection of kvenginepb.PackedBackup (CSE changeset.proto).
// Only the dumper needs the potentially large shard and file lists.
type packedIdentity struct {
	ClusterID     uint64 `protobuf:"varint,2,opt,name=cluster_id,proto3"`
	BackupTS      uint64 `protobuf:"varint,3,opt,name=backup_ts,proto3"`
	SafeTS        uint64 `protobuf:"varint,4,opt,name=safe_ts,proto3"`
	KeyspaceID    uint32 `protobuf:"varint,5,opt,name=keyspace_id,proto3"`
	ContentBucket string `protobuf:"bytes,7,opt,name=content_bucket,proto3"`
	Unpacked      bool   `protobuf:"varint,12,opt,name=unpacked,proto3"`
}

func (m *packedIdentity) Reset()       { *m = packedIdentity{} }
func (*packedIdentity) String() string { return "PackedBackup" }
func (*packedIdentity) ProtoMessage()  {}

// The dumper accepts bucket/object, not a URL. Both readers use the server's
// DFS endpoint and identity. Never pass credentials or query parameters in argv.
func packedPath(raw string) (string, string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "s3" || u.Host == "" || u.User != nil || u.Host != u.Hostname() ||
		u.RawQuery != "" || u.Fragment != "" || u.ForceQuery || !strings.HasSuffix(u.Path, ".packed.meta") {
		return "", "", protocol.Invalid("snapshot requires s3://bucket/path/to/backup.packed.meta without credentials or query parameters")
	}
	key := strings.TrimPrefix(u.Path, "/")
	if !fs.ValidPath(key) || strings.ContainsAny(key, "?#\x00\r\n") {
		return "", "", protocol.Invalid("invalid packed backup path")
	}
	return u.Host, key, nil
}

func backupRegion() string { return cmp.Or(os.Getenv("DFS_S3_REGION"), "us-east-1") }

func readManifest(ctx context.Context, bucket, key string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	region := backupRegion()
	endpoint := cmp.Or(os.Getenv("DFS_S3_ENDPOINT"), "https://s3."+region+".amazonaws.com")
	addr, err := url.Parse(endpoint)
	if err != nil || addr.Host == "" || addr.User != nil || (addr.Scheme != "https" && addr.Scheme != "http") {
		return nil, protocol.Invalid("invalid DFS S3 endpoint")
	}
	opts := []func(*config.LoadOptions) error{config.WithRegion(region)}
	if id := os.Getenv("DFS_S3_KEY_ID"); id != "" {
		opts = append(opts, config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(id, os.Getenv("DFS_S3_SECRET_KEY"), ""),
		))
	}
	cfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, protocol.Invalid("cannot initialize packed backup storage")
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		// Match CSE's addressing rule for private S3 endpoints with a port.
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = addr.Port() != ""
	})
	obj, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	if err != nil {
		return nil, protocol.Invalid("cannot read packed backup manifest")
	}
	defer func() { _ = obj.Body.Close() }()
	if obj.ContentLength == nil || *obj.ContentLength <= 0 {
		return nil, protocol.Invalid("missing packed backup manifest size")
	}
	if err = protocol.ValidateMetadataSize(*obj.ContentLength); err != nil {
		return nil, err
	}
	data := make([]byte, *obj.ContentLength)
	if _, err = io.ReadFull(obj.Body, data); err != nil {
		return nil, protocol.Invalid("incomplete packed backup manifest")
	}
	return data, nil
}

// Inspect pins the packed manifest before CDC installs the upstream GC barrier.
func Inspect(ctx context.Context, cfg *protocol.Config, cluster uint64, keyspace uint32, start uint64) (uint64, error) {
	bucket, key, err := packedPath(cfg.BackupURI)
	if err != nil {
		return 0, err
	}
	data, err := readManifest(ctx, bucket, key)
	if err != nil {
		return 0, err
	}
	var id packedIdentity
	if proto.Unmarshal(data, &id) != nil || id.BackupTS <= 1 || id.SafeTS > id.BackupTS {
		return 0, protocol.Invalid("invalid packed backup manifest")
	}
	if id.Unpacked {
		return 0, protocol.Invalid("unpacked backup cannot be scanned by the dumper")
	}
	if id.ClusterID != cluster || id.KeyspaceID != keyspace {
		return 0, protocol.Invalid("packed backup cluster or keyspace mismatch")
	}
	if id.ContentBucket != "" && id.ContentBucket != bucket {
		return 0, protocol.Invalid("packed backup content must be in the manifest bucket")
	}
	if start != 0 && start != id.BackupTS {
		return 0, protocol.Invalid("start-ts must equal backup timestamp")
	}
	digest := protocol.Digest(data)
	if cfg.BackupDigest != "" && cfg.BackupDigest != digest {
		return 0, protocol.Invalid("packed backup digest mismatch")
	}
	cfg.BackupDigest = digest
	return id.BackupTS, nil
}
