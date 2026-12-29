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

package middleware

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/api"
	"go.uber.org/zap"
)

const changefeedOperationContextKey = "changefeed-operation-info"

type changefeedOperationInfo struct {
	keyspace   string
	changefeed string
	details    string
}

// ChangefeedOperationMiddleware logs user-initiated changefeed operations.
func ChangefeedOperationMiddleware(operation string) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()

		statusCode := c.Writer.Status()
		lastError := c.Errors.Last()
		// ErrorHandleMiddleware writes the error response after this middleware
		// returns, so sample the status it is about to write. A handler that
		// already wrote a response keeps its status.
		if lastError != nil && statusCode < http.StatusBadRequest && !c.Writer.Written() {
			statusCode = errorResponseStatus(lastError.Err)
		}
		result := "success"
		if statusCode >= http.StatusBadRequest || lastError != nil {
			result = "failed"
		}

		info := getChangefeedOperationInfo(c)
		if info.keyspace == "" {
			info.keyspace = c.Query(api.APIOpVarKeyspace)
		}
		if info.changefeed == "" {
			info.changefeed = c.Param(api.APIOpVarChangefeedID)
		}

		// The name is the one the caller supplied, the same as LogMiddleware
		// records. It is verified only when client user authentication is on.
		username, _, _ := c.Request.BasicAuth()
		if username == "" {
			username = "anonymous"
		}

		var operationErr error
		if lastError != nil {
			operationErr = lastError.Err
		}

		log.Info("changefeed operation",
			zap.String("operation", operation),
			zap.String("result", result),
			zap.String("keyspace", info.keyspace),
			zap.String("changefeedID", info.changefeed),
			zap.String("details", info.details),
			zap.Int("status", statusCode),
			zap.String("username", username),
			zap.String("ip", c.ClientIP()),
			zap.String("userAgent", c.Request.UserAgent()),
			zap.String("clientVersion", c.Request.Header.Get(ClientVersionHeader)),
			zap.Duration("duration", time.Since(start)),
			zap.Error(operationErr),
		)
	}
}

// SetChangefeedOperationTarget attaches the logical changefeed identity that the
// current mutation request targets.
func SetChangefeedOperationTarget(c *gin.Context, keyspace, changefeed string) {
	info := getChangefeedOperationInfo(c)
	info.keyspace = keyspace
	info.changefeed = changefeed
	c.Set(changefeedOperationContextKey, info)
}

// SetChangefeedOperationDetails attaches a concise, non-sensitive summary for
// the current mutation request.
func SetChangefeedOperationDetails(c *gin.Context, details string) {
	info := getChangefeedOperationInfo(c)
	info.details = details
	c.Set(changefeedOperationContextKey, info)
}

func getChangefeedOperationInfo(c *gin.Context) changefeedOperationInfo {
	raw, ok := c.Get(changefeedOperationContextKey)
	if !ok {
		return changefeedOperationInfo{}
	}
	info, ok := raw.(changefeedOperationInfo)
	if !ok {
		return changefeedOperationInfo{}
	}
	return info
}
