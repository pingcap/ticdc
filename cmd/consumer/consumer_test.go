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

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHTTPAddrFlags(t *testing.T) {
	cmd := newCommand()
	addr, err := cmd.Flags().GetString("addr")
	require.NoError(t, err)
	require.Equal(t, defaultHTTPAddr, addr)

	require.NoError(t, cmd.Flags().Parse([]string{"--addr=127.0.0.1:8310"}))
	addr, err = cmd.Flags().GetString("addr")
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:8310", addr)
}

func TestHTTPServerStatusAndProfiling(t *testing.T) {
	var checkpoint atomic.Uint64
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	boundAddr, serve, err := startHTTPServer(ctx, "127.0.0.1:0", false, checkpoint.Load)
	require.NoError(t, err)

	errCh := make(chan error, 1)
	go func() {
		errCh <- serve()
	}()

	getStatus := func(baseAddr string) statusResponse {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+baseAddr+"/status", nil)
		require.NoError(t, err)
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()

		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Contains(t, resp.Header.Get("Content-Type"), "application/json")

		var status statusResponse
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&status))
		return status
	}

	require.Equal(t, uint64(0), getStatus(boundAddr).CheckpointTs)

	checkpoint.Store(454123456789012345)
	require.Equal(t, uint64(454123456789012345), getStatus(boundAddr).CheckpointTs)

	postReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+boundAddr+"/status", nil)
	require.NoError(t, err)
	postResp, err := http.DefaultClient.Do(postReq)
	require.NoError(t, err)
	postResp.Body.Close()
	require.Equal(t, http.StatusMethodNotAllowed, postResp.StatusCode)

	pprofReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+boundAddr+"/debug/pprof/", nil)
	require.NoError(t, err)
	pprofResp, err := http.DefaultClient.Do(pprofReq)
	require.NoError(t, err)
	pprofResp.Body.Close()
	require.Equal(t, http.StatusNotFound, pprofResp.StatusCode)

	_, _, err = startHTTPServer(ctx, boundAddr, false, checkpoint.Load)
	require.Error(t, err)

	cancel()
	require.NoError(t, <-errCh)

	profCtx, profCancel := context.WithCancel(t.Context())
	defer profCancel()
	profAddr, profServe, err := startHTTPServer(profCtx, "127.0.0.1:0", true, checkpoint.Load)
	require.NoError(t, err)

	profErrCh := make(chan error, 1)
	go func() {
		profErrCh <- profServe()
	}()

	require.Equal(t, uint64(454123456789012345), getStatus(profAddr).CheckpointTs)

	cmdReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+profAddr+"/debug/pprof/cmdline", nil)
	require.NoError(t, err)
	cmdResp, err := http.DefaultClient.Do(cmdReq)
	require.NoError(t, err)
	cmdResp.Body.Close()
	require.Equal(t, http.StatusOK, cmdResp.StatusCode)

	profCancel()
	require.NoError(t, <-profErrCh)
}
