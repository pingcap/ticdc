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

package gccleaner

import (
	"context"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	pd "github.com/tikv/pd/client"
	"go.uber.org/zap"
)

const (
	maxTasksPerTick        = 4
	clearSafepointTimeout  = 10 * time.Second
	maxCleanerBackoffDelay = 30 * time.Second
)

type protection struct {
	keyspaceID uint32
	serviceID  string
}

type pendingEntry struct {
	changefeedID       common.ChangeFeedID
	addedEpoch         uint64
	lastSucceededEpoch uint64
	changefeedRemoved  bool
	inFlight           bool
}

// Cleaner cleans up changefeed-level service GC safepoints/barriers set when creating or resuming changefeeds.
// It is triggered when the coordinator takes over GC protection or a changefeed is removed.
type Cleaner struct {
	pdClient pd.Client

	mu sync.Mutex
	// updateEpoch increases at the beginning of each coordinator GC tick.
	updateEpoch uint64
	pending     map[protection]pendingEntry

	triggerCh chan struct{}
}

func New(pdClient pd.Client) *Cleaner {
	return &Cleaner{
		pdClient:  pdClient,
		pending:   make(map[protection]pendingEntry),
		triggerCh: make(chan struct{}, 1),
	}
}

func (c *Cleaner) Add(changefeedID common.ChangeFeedID, keyspaceID uint32, serviceID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pending[protection{keyspaceID: keyspaceID, serviceID: serviceID}] = pendingEntry{changefeedID: changefeedID, addedEpoch: c.updateEpoch}
}

// OnChangefeedRemoved releases every tracked protection for the removed incarnation.
func (c *Cleaner) OnChangefeedRemoved(id common.ChangeFeedID) {
	c.mu.Lock()
	wake := false
	for task, entry := range c.pending {
		if entry.changefeedID == id && !entry.changefeedRemoved {
			entry.changefeedRemoved = true
			c.pending[task] = entry
			wake = true
		}
	}
	c.mu.Unlock()
	if wake {
		c.trigger()
	}
}

func (c *Cleaner) BeginGCTick() {
	c.mu.Lock()
	c.updateEpoch++
	c.mu.Unlock()
}

// OnGCTickFinished releases cleanup once a tick has installed protection for
// the feed's durable checkpoint or the feed no longer needs protection.
func (c *Cleaner) OnGCTickFinished(canRelease func(common.ChangeFeedID, uint32) bool) {
	c.mu.Lock()
	for task, entry := range c.pending {
		if entry.addedEpoch < c.updateEpoch && canRelease(entry.changefeedID, task.keyspaceID) {
			entry.lastSucceededEpoch = c.updateEpoch
			c.pending[task] = entry
		}
	}
	c.mu.Unlock()

	c.trigger()
}

func (c *Cleaner) trigger() {
	select {
	case c.triggerCh <- struct{}{}:
	default:
	}
}

// PendingLen returns the number of pending temporary GC protections.
func (c *Cleaner) PendingLen() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	count := 0
	for _, entry := range c.pending {
		if !entry.inFlight {
			count++
		}
	}
	return count
}

func (c *Cleaner) Run(ctx context.Context) error {
	backoff := time.Second
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-c.triggerCh:
			ok := c.tryClearEnsureGCSafepoint(ctx)
			if ok {
				backoff = time.Second
				continue
			}

			select {
			case <-ctx.Done():
				return nil
			case <-time.After(backoff):
			}
			backoff *= 2
			if backoff > maxCleanerBackoffDelay {
				backoff = maxCleanerBackoffDelay
			}
		}
	}
}

func (c *Cleaner) takeReady(maxTasks int) (tasks []protection, moreRemoved bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	tasks = make([]protection, 0, maxTasks)
	// Prioritize removed changefeeds so their cleanup can finish between ticks.
	for _, removed := range []bool{true, false} {
		for task, entry := range c.pending {
			if entry.inFlight || entry.changefeedRemoved != removed {
				continue
			}
			if !removed && entry.addedEpoch >= entry.lastSucceededEpoch {
				continue
			}
			if len(tasks) == maxTasks {
				return tasks, removed
			}
			tasks = append(tasks, task)
			entry.inFlight = true
			c.pending[task] = entry
		}
	}
	return tasks, false
}

func (c *Cleaner) requeue(tasks []protection) {
	c.mu.Lock()
	retryRemoved := false
	for _, task := range tasks {
		entry := c.pending[task]
		entry.inFlight = false
		entry.addedEpoch = c.updateEpoch
		c.pending[task] = entry
		retryRemoved = retryRemoved || entry.changefeedRemoved
	}
	c.mu.Unlock()
	if retryRemoved {
		c.trigger()
	}
}

// tryClearEnsureGCSafepoint clears up to maxTasksPerTick ensure-GC safepoints.
//
// It returns true when the current run finishes successfully (or there is nothing to do),
// and returns false after the first failure (the remaining tasks are re-queued).
//
// We intentionally return bool instead of error because the caller only needs to decide
// whether to apply backoff and retry, while the error details are logged here.
func (c *Cleaner) tryClearEnsureGCSafepoint(ctx context.Context) bool {
	tasks, moreRemoved := c.takeReady(maxTasksPerTick)
	for i, task := range tasks {
		childCtx, cancel := context.WithTimeout(ctx, clearSafepointTimeout)
		err := gc.UnifyDeleteGcSafepoint(childCtx, c.pdClient, task.keyspaceID, task.serviceID)
		cancel()
		if err == nil {
			c.mu.Lock()
			delete(c.pending, task)
			c.mu.Unlock()
			continue
		}

		log.Warn("failed to delete temporary gc protection", zap.Uint32("keyspaceID", task.keyspaceID),
			zap.String("serviceID", task.serviceID), zap.Error(err))

		c.requeue(tasks[i:])
		return false
	}
	if moreRemoved {
		c.trigger()
	}
	return true
}
