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
	"github.com/cockroachdb/pebble/vfs"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/zap"
	"golang.org/x/time/rate"
)

// BackgroundErrorHandler reports disk exhaustion to the local changefeeds. Pebble
// retries failed flushes, so a stalled writer may never return an error itself.
func BackgroundErrorHandler(storageErrCh chan<- error, db zap.Field) func(error) {
	// Keep reporting during a persistent failure so restarted changefeeds
	// and new maintainers also receive the error.
	limiter := rate.NewLimiter(rate.Every(common.DiskFullReportInterval), 1)
	return func(err error) {
		if !vfs.IsNoSpaceError(err) {
			log.Warn("pebble background error", db, zap.Error(err))
			return
		}

		// Pebble can hold the DB mutex while calling this listener.
		if limiter.Allow() {
			select {
			case storageErrCh <- errors.WrapError(errors.ErrDiskFull, err):
			default:
			}
		}
	}
}
