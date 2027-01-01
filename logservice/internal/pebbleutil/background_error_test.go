// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package pebbleutil

import (
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/cockroachdb/pebble/vfs/errorfs"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestDiskFullDuringFlush(t *testing.T) {
	storageErrCh := make(chan error, 1)
	var failFlush atomic.Bool
	fs := errorfs.Wrap(vfs.NewMem(), errorfs.InjectorFunc(func(op errorfs.Op, path string) error {
		if op == errorfs.OpCreate && strings.HasSuffix(path, ".sst") && failFlush.Load() {
			return &os.PathError{Op: "create", Path: path, Err: syscall.ENOSPC}
		}
		return nil
	}))
	db, err := pebble.Open("db", &pebble.Options{
		DisableWAL: true,
		FS:         fs,
		EventListener: &pebble.EventListener{
			BackgroundError: BackgroundErrorHandler(storageErrCh, zap.String("id", "1")),
		},
	})
	require.NoError(t, err)
	defer func() {
		failFlush.Store(false)
		require.NoError(t, db.Close())
	}()

	require.NoError(t, db.Set([]byte("key"), []byte("value"), pebble.NoSync))
	failFlush.Store(true)
	flushed, err := db.AsyncFlush()
	require.NoError(t, err)
	select {
	case err := <-storageErrCh:
		require.ErrorIs(t, err, syscall.ENOSPC)
		code, ok := errors.RFCCode(err)
		require.True(t, ok)
		require.Equal(t, errors.ErrDiskFull.RFCCode(), code)
	case <-time.After(5 * time.Second):
		t.Fatal("disk full was not reported while flush was blocked")
	}

	failFlush.Store(false)
	select {
	case <-flushed:
	case <-time.After(5 * time.Second):
		t.Fatal("flush did not finish after disk space was restored")
	}
	require.Empty(t, storageErrCh)
}

func TestBackgroundErrorHandler(t *testing.T) {
	storageErrCh := make(chan error, 1)
	handle := BackgroundErrorHandler(storageErrCh, zap.String("id", "1"))
	handle(syscall.EIO)
	require.Empty(t, storageErrCh)

	handle(syscall.ENOSPC)
	done := make(chan struct{})
	go func() {
		BackgroundErrorHandler(storageErrCh, zap.String("id", "2"))(syscall.ENOSPC)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("second DB blocked on a pending error")
	}
	require.ErrorIs(t, <-storageErrCh, syscall.ENOSPC)
	handle(syscall.ENOSPC)
	require.Empty(t, storageErrCh)
}
