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
// See the License for the specific language governing permissions and
// limitations under the License.

package eventstore

import (
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"go.uber.org/zap"
)

const (
	// Amortize handoff over multi-block inputs. Larger outliers stay on the
	// writer so the extra raw buffer and in-flight result are always bounded.
	minParallelKVSize = 128 << 10
	maxParallelKVSize = 1 << 20
)

// A batchEncoder belongs to one writer. The writer can ask one helper to
// compress the next wide KV while it encodes the current KV. Only the writer
// visits the batch in order, encrypts values and writes to Pebble.
type batchEncoder struct {
	local   valueEncoder
	jobs    chan common.RawKVEntry
	results chan []byte
	pending *common.RawKVEntry
}

func (b *batchEncoder) encode(events []eventWithCallback, index, threshold int, compress bool) ([]byte, CompressionType) {
	kv := &events[0].kvs[index]
	if !compress {
		return b.local.encode(kv, false), CompressionNone
	}
	if b.pending == kv {
		b.pending = nil
		return <-b.results, CompressionZSTD
	}
	if size := kv.GetSize(); b.pending == nil && size >= minParallelKVSize && size <= maxParallelKVSize {
		if next := nextWideKV(events, index+1, threshold); next != nil {
			if b.jobs == nil {
				b.jobs = make(chan common.RawKVEntry, 1)
				b.results = make(chan []byte, 1)
				go b.run()
			}
			// EncodeTo mutates the length fields. Send a shallow copy, even
			// if multiple events refer to the same underlying KV slice.
			b.pending = next
			b.jobs <- *next
		}
	}
	return b.local.encode(kv, true), CompressionZSTD
}

func nextWideKV(events []eventWithCallback, index, threshold int) *common.RawKVEntry {
	for i := range events {
		event := &events[i]
		for ; index < len(event.kvs); index++ {
			kv := &event.kvs[index]
			if kv.CRTs <= event.currentResolvedTs {
				continue
			}
			size := kv.GetSize()
			if size > maxParallelKVSize {
				return nil
			}
			if size >= minParallelKVSize && size > int64(threshold) {
				return kv
			}
		}
		index = 0
	}
	return nil
}

func (b *batchEncoder) run() {
	defer close(b.results)
	var enc valueEncoder
	defer enc.close()
	idle := time.NewTimer(time.Minute)
	defer idle.Stop()
	for {
		select {
		case kv, ok := <-b.jobs:
			if !ok {
				return
			}
			// No next job is sent until this value has been copied to Pebble.
			b.results <- enc.encode(&kv, true)
			idle.Reset(time.Minute)
		case <-idle.C:
			enc.close()
		}
	}
}

func (b *batchEncoder) finishBatch() {
	// On an early return (e.g. failed encryption), join the only outstanding
	// job before the caller can release its input or start another batch.
	if b.pending != nil {
		<-b.results
		b.pending = nil
	}
	if cap(b.local.raw) > maxParallelKVSize {
		b.local.raw = nil
		b.local.dst = nil
	}
}

func (b *batchEncoder) close() {
	if b.jobs != nil {
		close(b.jobs)
		for range b.results {
			// Drain any outstanding result and wait for the helper to exit.
		}
	}
	b.local.close()
}

type valueEncoder struct {
	encoder *zstd.Encoder
	raw     []byte
	dst     []byte
}

func (e *valueEncoder) encode(kv *common.RawKVEntry, compress bool) []byte {
	e.raw = kv.EncodeTo(ensureValueBuffer(e.raw, int(kv.GetSize())))
	if !compress {
		return e.raw
	}
	if e.encoder == nil {
		// EncodeAll is serial on each lane. The default would rotate through
		// GOMAXPROCS histories even for a single caller.
		encoder, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
		if err != nil {
			log.Panic("failed to create zstd encoder", zap.Error(err))
		}
		e.encoder = encoder
	}
	e.dst = e.encoder.EncodeAll(e.raw, ensureValueBuffer(e.dst, e.encoder.MaxEncodedSize(len(e.raw))))
	return e.dst
}

func (e *valueEncoder) close() {
	if e.encoder != nil {
		_ = e.encoder.Close()
	}
	*e = valueEncoder{}
}

func ensureValueBuffer(buf []byte, minCap int) []byte {
	if cap(buf) < minCap {
		return make([]byte, 0, minCap)
	}
	return buf[:0]
}
