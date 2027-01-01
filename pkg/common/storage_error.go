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

package common

import (
	"time"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/errors"
)

// DiskFullReportInterval limits repeated Pebble notifications. The coordinator
// must allow for this gap before treating checkpoint progress as recovery.
const DiskFullReportInterval = 5 * time.Second

func IsDiskFullError(err *heartbeatpb.RunningError) bool {
	return err != nil && err.Code == string(errors.ErrDiskFull.RFCCode())
}
