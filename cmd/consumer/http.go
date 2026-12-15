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
	"net"
	"net/http"
	"net/http/pprof" //nolint:gosec // pprof routes are registered only when --enable-profiling is set.
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/zap"
)

const defaultHTTPAddr = "127.0.0.1:6060"

type statusResponse struct {
	CheckpointTs uint64 `json:"checkpoint_ts"`
}

func newHTTPHandler(checkpoint func() uint64, enableProfiling bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(statusResponse{CheckpointTs: checkpoint()})
	})
	if enableProfiling {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	return mux
}

func startHTTPServer(
	ctx context.Context,
	addr string,
	enableProfiling bool,
	checkpoint func() uint64,
) (string, func() error, error) {
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return "", nil, err
	}
	server := &http.Server{
		Handler:           newHTTPHandler(checkpoint, enableProfiling),
		ReadHeaderTimeout: 5 * time.Second,
	}
	boundAddr := ln.Addr().String()
	log.Info("consumer HTTP server listening",
		zap.String("addr", boundAddr),
		zap.Bool("profiling", enableProfiling))

	return boundAddr, func() error {
		serveDone := make(chan struct{})
		go func() {
			select {
			case <-ctx.Done():
				shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = server.Shutdown(shutdownCtx)
			case <-serveDone:
			}
		}()
		err := server.Serve(ln)
		close(serveDone)
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}, nil
}
