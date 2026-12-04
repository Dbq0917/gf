// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file contains behavior tests for AdapterFile, including cross-instance
// visibility, absolute TTL across restart, corruption recovery and real
// multi-process single-flight claims.

package gcache_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gogf/gf/v2/errors/gerror"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/os/gcache"
	"github.com/gogf/gf/v2/test/gtest"
	"github.com/gogf/gf/v2/util/gconv"
)

var fileCacheTestCtx = context.Background()

const (
	fileWorkerEnv       = "GCACHE_FILE_WORKER"
	fileWorkerModeEnv   = "GCACHE_FILE_WORKER_MODE"
	fileWorkerDirEnv    = "GCACHE_FILE_DIR"
	fileWorkerModeClaim = "claim"
	fileWorkerModeWrite = "write"
)

// cacheCloser is implemented by both *gcache.AdapterFile and *gcache.Cache.
type cacheCloser interface {
	Close(ctx context.Context) error
}

// closeFileAdapter closes the cache and reports cleanup errors through t.
func closeFileAdapter(t *testing.T, closer cacheCloser) {
	t.Helper()
	if err := closer.Close(fileCacheTestCtx); err != nil {
		t.Errorf("close file cache failed: %v", err)
	}
}

// TestAdapterFile_BasicCRUD covers Set/Get/Contains/Size/Keys/Update/Remove
// through the public Adapter surface.
func TestAdapterFile_BasicCRUD(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		cache := gcache.NewWithAdapter(gcache.NewAdapterFile(dir))
		defer closeFileAdapter(t.T, cache)

		t.AssertNil(cache.Set(fileCacheTestCtx, "name", "GoFrame", 0))
		value, err := cache.Get(fileCacheTestCtx, "name")
		t.AssertNil(err)
		t.Assert(value, "GoFrame")
		contained, err := cache.Contains(fileCacheTestCtx, "name")
		t.AssertNil(err)
		t.Assert(contained, true)

		t.AssertNil(cache.Set(fileCacheTestCtx, 42, 100, 0))
		value, _ = cache.Get(fileCacheTestCtx, 42)
		t.Assert(value, 100)

		product := g.Map{"id": 1001, "price": 9900}
		t.AssertNil(cache.Set(fileCacheTestCtx, "product:1", product, 0))
		value, _ = cache.Get(fileCacheTestCtx, "product:1")
		t.Assert(gconv.Int(value.Map()["price"]), 9900)

		size, err := cache.Size(fileCacheTestCtx)
		t.AssertNil(err)
		t.Assert(size, 3)
		keys, err := cache.Keys(fileCacheTestCtx)
		t.AssertNil(err)
		t.Assert(len(keys), 3)
		values, err := cache.Values(fileCacheTestCtx)
		t.AssertNil(err)
		t.Assert(len(values), 3)
		data, err := cache.Data(fileCacheTestCtx)
		t.AssertNil(err)
		t.Assert(len(data), 3)

		oldValue, exist, err := cache.Update(fileCacheTestCtx, "name", "GoFrame2")
		t.AssertNil(err)
		t.Assert(exist, true)
		t.Assert(oldValue, "GoFrame")
		value, _ = cache.Get(fileCacheTestCtx, "name")
		t.Assert(value, "GoFrame2")

		lastValue, err := cache.Remove(fileCacheTestCtx, "name", "missing-key")
		t.AssertNil(err)
		t.Assert(lastValue, "GoFrame2")
		value, _ = cache.Get(fileCacheTestCtx, "name")
		t.Assert(value, nil)
		contained, _ = cache.Contains(fileCacheTestCtx, "name")
		t.Assert(contained, false)

		_, err = cache.Remove(fileCacheTestCtx, "not-exist")
		t.AssertNil(err)
	})
}

// TestAdapterFile_SetMapAndNilDeletion verifies batch writes and nil/negative
// duration deletion semantics.
func TestAdapterFile_SetMapAndNilDeletion(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		cache := gcache.NewAdapterFile(t.TempDir())
		defer closeFileAdapter(t.T, cache)

		t.AssertNil(cache.SetMap(fileCacheTestCtx, map[any]any{
			"a": 1, "b": 2,
		}, time.Hour))
		value, _ := cache.Get(fileCacheTestCtx, "a")
		t.Assert(value, 1)
		value, _ = cache.Get(fileCacheTestCtx, "b")
		t.Assert(value, 2)

		t.AssertNil(cache.Set(fileCacheTestCtx, "a", nil, 0))
		value, _ = cache.Get(fileCacheTestCtx, "a")
		t.Assert(value, nil)

		t.AssertNil(cache.Set(fileCacheTestCtx, "b", 22, 0))
		t.AssertNil(cache.Set(fileCacheTestCtx, "b", 0, -time.Second))
		value, _ = cache.Get(fileCacheTestCtx, "b")
		t.Assert(value, nil)
	})
}

// TestAdapterFile_RestartReplay verifies a fresh adapter over the same directory
// rebuilds all entries from the frame log, including TTL metadata.
func TestAdapterFile_RestartReplay(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		cache := gcache.NewAdapterFile(dir)
		t.AssertNil(cache.Set(fileCacheTestCtx, "a", "alpha", 0))
		t.AssertNil(cache.Set(fileCacheTestCtx, "b", "beta", time.Hour))
		t.AssertNil(cache.SetMap(fileCacheTestCtx, map[any]any{
			"c": "gamma", "d": "delta",
		}, 0))
		closeFileAdapter(t.T, cache)

		reopened := gcache.NewAdapterFile(dir)
		defer closeFileAdapter(t.T, reopened)
		for key, want := range map[string]string{
			"a": "alpha", "b": "beta", "c": "gamma", "d": "delta",
		} {
			value, err := reopened.Get(fileCacheTestCtx, key)
			t.AssertNil(err)
			t.Assert(value, want)
		}
		size, err := reopened.Size(fileCacheTestCtx)
		t.AssertNil(err)
		t.Assert(size, 4)

		expire, err := reopened.GetExpire(fileCacheTestCtx, "a")
		t.AssertNil(err)
		t.Assert(expire, time.Duration(0))
		expire, err = reopened.GetExpire(fileCacheTestCtx, "missing")
		t.AssertNil(err)
		t.AssertEQ(expire, time.Duration(-1))
		expire, err = reopened.GetExpire(fileCacheTestCtx, "b")
		t.AssertNil(err)
		t.Assert(expire > 59*time.Minute, true)
	})
}

// TestAdapterFile_CrossInstanceVisibility verifies two adapter instances sharing
// one directory see each other's appends immediately on the next read.
func TestAdapterFile_CrossInstanceVisibility(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		first := gcache.NewAdapterFile(dir)
		second := gcache.NewAdapterFile(dir)
		defer closeFileAdapter(t.T, first)
		defer closeFileAdapter(t.T, second)

		t.AssertNil(first.Set(fileCacheTestCtx, "price", "100", 0))
		value, err := second.Get(fileCacheTestCtx, "price")
		t.AssertNil(err)
		t.Assert(value, "100")

		t.AssertNil(first.Set(fileCacheTestCtx, "price", "120", 0))
		value, _ = second.Get(fileCacheTestCtx, "price")
		t.Assert(value, "120")

		t.AssertNil(second.Set(fileCacheTestCtx, "stock", 7, 0))
		value, _ = first.Get(fileCacheTestCtx, "stock")
		t.Assert(value, 7)

		_, removeErr := first.Remove(fileCacheTestCtx, "price")
		t.AssertNil(removeErr)
		value, _ = second.Get(fileCacheTestCtx, "price")
		t.Assert(value, nil)
	})
}

// TestAdapterFile_TTLAbsoluteAcrossRestart verifies the absolute deadline is
// not reset by reopening: the key survives a restart before its deadline and
// expires at the original moment afterwards.
func TestAdapterFile_TTLAbsoluteAcrossRestart(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		cache := gcache.NewAdapterFile(dir)
		t.AssertNil(cache.Set(fileCacheTestCtx, "ttl", "alive", 800*time.Millisecond))
		time.Sleep(300 * time.Millisecond)
		closeFileAdapter(t.T, cache)

		reopened := gcache.NewAdapterFile(dir)
		value, err := reopened.Get(fileCacheTestCtx, "ttl")
		t.AssertNil(err)
		t.Assert(value, "alive")

		time.Sleep(550 * time.Millisecond)
		value, _ = reopened.Get(fileCacheTestCtx, "ttl")
		t.Assert(value, nil)
		size, err := reopened.Size(fileCacheTestCtx)
		t.AssertNil(err)
		t.Assert(size, 0)
		keys, err := reopened.Keys(fileCacheTestCtx)
		t.AssertNil(err)
		t.Assert(len(keys), 0)
		closeFileAdapter(t.T, reopened)
	})
}

// TestAdapterFile_ExpiredKeyTreatedAsAbsent verifies expired entries are
// evicted from the live view: Update/UpdateExpire/GetExpire/Remove behave as
// if the key never existed, and an Update after expiry must not persist a
// frame carrying a past deadline (which would stay unreadable forever).
func TestAdapterFile_ExpiredKeyTreatedAsAbsent(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		cache := gcache.NewAdapterFile(dir)
		ctx := fileCacheTestCtx
		t.AssertNil(cache.Set(ctx, "expired", "old-value", 120*time.Millisecond))
		time.Sleep(260 * time.Millisecond)

		value, err := cache.Get(ctx, "expired")
		t.AssertNil(err)
		t.Assert(value, nil)
		size, err := cache.Size(ctx)
		t.AssertNil(err)
		t.Assert(size, 0)

		oldValue, exist, err := cache.Update(ctx, "expired", "new-value")
		t.AssertNil(err)
		t.Assert(exist, false)
		t.Assert(oldValue, nil)

		oldDuration, err := cache.UpdateExpire(ctx, "expired", time.Hour)
		t.AssertNil(err)
		t.AssertEQ(oldDuration, time.Duration(-1))

		remaining, err := cache.GetExpire(ctx, "expired")
		t.AssertNil(err)
		t.AssertEQ(remaining, time.Duration(-1))

		lastRemoved, err := cache.Remove(ctx, "expired")
		t.AssertNil(err)
		t.Assert(lastRemoved.Val(), nil)

		closeFileAdapter(t.T, cache)

		// A restart must not resurrect the expired key nor any dead Update frame.
		reopened := gcache.NewAdapterFile(dir)
		defer closeFileAdapter(t.T, reopened)
		value, err = reopened.Get(ctx, "expired")
		t.AssertNil(err)
		t.Assert(value, nil)
		size, err = reopened.Size(ctx)
		t.AssertNil(err)
		t.Assert(size, 0)
	})
}

// TestAdapterFile_ClearPropagation verifies Clear appends a Clear frame that
// propagates to other instances and stays effective after restart.
func TestAdapterFile_ClearPropagation(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		first := gcache.NewAdapterFile(dir)
		second := gcache.NewAdapterFile(dir)
		t.AssertNil(first.Set(fileCacheTestCtx, "k1", "v1", 0))
		t.AssertNil(first.Set(fileCacheTestCtx, "k2", "v2", 0))
		value, err := second.Get(fileCacheTestCtx, "k1")
		t.AssertNil(err)
		t.Assert(value, "v1")

		t.AssertNil(first.Clear(fileCacheTestCtx))
		value, _ = second.Get(fileCacheTestCtx, "k1")
		t.Assert(value, nil)
		size, err := second.Size(fileCacheTestCtx)
		t.AssertNil(err)
		t.Assert(size, 0)

		closeFileAdapter(t.T, first)
		closeFileAdapter(t.T, second)
		restarted := gcache.NewAdapterFile(dir)
		defer closeFileAdapter(t.T, restarted)
		size, err = restarted.Size(fileCacheTestCtx)
		t.AssertNil(err)
		t.Assert(size, 0)
	})
}

// TestAdapterFile_SetIfNotExistClaim verifies the claim-based check-and-set
// has exactly one winner across competing callers.
func TestAdapterFile_SetIfNotExistClaim(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		cache := gcache.NewAdapterFile(t.TempDir())
		defer closeFileAdapter(t.T, cache)

		ok, err := cache.SetIfNotExist(fileCacheTestCtx, "once", "first", time.Minute)
		t.AssertNil(err)
		t.Assert(ok, true)
		ok, err = cache.SetIfNotExist(fileCacheTestCtx, "once", "second", time.Minute)
		t.AssertNil(err)
		t.Assert(ok, false)
		value, _ := cache.Get(fileCacheTestCtx, "once")
		t.Assert(value, "first")

		ok, err = cache.SetIfNotExistFuncLock(fileCacheTestCtx, "once-func", func(ctx context.Context) (any, error) {
			return "from-func", nil
		}, time.Minute)
		t.AssertNil(err)
		t.Assert(ok, true)
		ok, err = cache.SetIfNotExistFuncLock(fileCacheTestCtx, "once-func", func(ctx context.Context) (any, error) {
			t.Errorf("source function must not run for an existing key")
			return "should-not-win", nil
		}, time.Minute)
		t.AssertNil(err)
		t.Assert(ok, false)
	})
}

// TestAdapterFile_FuncErrorAndNilResult verifies source errors are returned and
// neither errors nor nil results are cached.
func TestAdapterFile_FuncErrorAndNilResult(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		cache := gcache.NewAdapterFile(t.TempDir())
		defer closeFileAdapter(t.T, cache)

		_, err := cache.GetOrSetFuncLock(fileCacheTestCtx, "err-key", func(ctx context.Context) (any, error) {
			return nil, gerror.New("source unavailable")
		}, time.Minute)
		t.AssertNE(err, nil)
		value, getErr := cache.Get(fileCacheTestCtx, "err-key")
		t.AssertNil(getErr)
		t.Assert(value, nil)

		value, err = cache.GetOrSetFuncLock(fileCacheTestCtx, "nil-key", func(ctx context.Context) (any, error) {
			return nil, nil
		}, time.Minute)
		t.AssertNil(err)
		t.Assert(value, nil)
	})
}

// TestAdapterFile_GetOrSetFuncLock_SingleFlight verifies that concurrent
// goroutines on one adapter execute the source function exactly once and all
// receive the same value.
func TestAdapterFile_GetOrSetFuncLock_SingleFlight(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		cache := gcache.NewAdapterFile(t.TempDir())
		defer closeFileAdapter(t.T, cache)

		const goroutineCount = 64
		var (
			callCount  int64
			errorCount int64
			wg         sync.WaitGroup
			start      = make(chan struct{})
		)
		for i := 0; i < goroutineCount; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				value, err := cache.GetOrSetFuncLock(fileCacheTestCtx, "hot-key", func(ctx context.Context) (any, error) {
					atomic.AddInt64(&callCount, 1)
					time.Sleep(30 * time.Millisecond)
					return g.Map{"price": 9900}, nil
				}, time.Minute)
				if err != nil || value == nil || gconv.Int(value.Map()["price"]) != 9900 {
					atomic.AddInt64(&errorCount, 1)
				}
			}()
		}
		close(start)
		wg.Wait()
		t.Assert(atomic.LoadInt64(&errorCount), int64(0))
		t.Assert(atomic.LoadInt64(&callCount), int64(1))
	})
}

// TestAdapterFile_CrossInstanceSingleFlight verifies the cross-process claim
// works between multiple adapter instances in one process: the source runs once
// per shared key even when dozens of callers race across instances.
func TestAdapterFile_CrossInstanceSingleFlight(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		const adapterCount = 4
		const goroutinesPerAdapter = 16
		caches := make([]*gcache.AdapterFile, adapterCount)
		for i := range caches {
			caches[i] = gcache.NewAdapterFile(dir)
		}
		defer func() {
			for _, cache := range caches {
				closeFileAdapter(t.T, cache)
			}
		}()

		var (
			callCount  int64
			errorCount int64
			wg         sync.WaitGroup
			start      = make(chan struct{})
		)
		for _, cache := range caches {
			for i := 0; i < goroutinesPerAdapter; i++ {
				wg.Add(1)
				go func(adapter *gcache.AdapterFile) {
					defer wg.Done()
					<-start
					value, err := adapter.GetOrSetFuncLock(fileCacheTestCtx, "shared-hot-key", func(ctx context.Context) (any, error) {
						atomic.AddInt64(&callCount, 1)
						time.Sleep(50 * time.Millisecond)
						return g.Map{"price": 9900}, nil
					}, time.Minute)
					if err != nil || value == nil || gconv.Int(value.Map()["price"]) != 9900 {
						atomic.AddInt64(&errorCount, 1)
					}
				}(cache)
			}
		}
		close(start)
		wg.Wait()
		t.Assert(atomic.LoadInt64(&errorCount), int64(0))
		t.Assert(atomic.LoadInt64(&callCount), int64(1))

		for _, cache := range caches {
			value, err := cache.Get(fileCacheTestCtx, "shared-hot-key")
			t.AssertNil(err)
			t.Assert(gconv.Int(value.Map()["price"]), 9900)
		}
	})
}

// TestAdapterFile_DefaultAdapterUnchanged verifies the default gcache cache
// still uses the in-memory adapter when no directory is configured.
func TestAdapterFile_DefaultAdapterUnchanged(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		cache := gcache.New()
		defer func() {
			if err := cache.Close(fileCacheTestCtx); err != nil {
				t.Errorf("close default cache failed: %v", err)
			}
		}()
		_, ok := cache.GetAdapter().(*gcache.AdapterMemory)
		t.Assert(ok, true)
	})
}

// TestAdapterFile_InvalidConfig verifies construction rejects an empty directory.
func TestAdapterFile_InvalidConfig(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		_, err := gcache.NewAdapterFileWithConfig(gcache.AdapterFileConfig{})
		t.AssertNE(err, nil)

		// A directory path that is an existing file cannot be used as a cache dir.
		filePath := filepath.Join(t.TempDir(), "not-a-directory")
		t.AssertNil(os.WriteFile(filePath, []byte("x"), 0o600))
		_, err = gcache.NewAdapterFileWithConfig(gcache.AdapterFileConfig{Dir: filePath})
		t.AssertNE(err, nil)
	})
}

// TestAdapterFile_NewAdapterFilePanicsOnInvalidDir verifies the convenience
// constructor panics instead of returning an adapter for an unusable directory.
func TestAdapterFile_NewAdapterFilePanicsOnInvalidDir(t *testing.T) {
	defer func() {
		if recoverValue := recover(); recoverValue == nil {
			t.Fatal("expected panic from NewAdapterFile with empty directory")
		}
	}()
	_ = gcache.NewAdapterFile("")
}

// TestAdapterFile_ContractMethods covers the remaining Adapter operations:
// GetOrSet (including function-typed values), GetOrSetFunc, SetIfNotExistFunc
// and UpdateExpire semantics.
func TestAdapterFile_ContractMethods(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		cache := gcache.NewAdapterFile(t.TempDir())
		defer closeFileAdapter(t.T, cache)
		ctx := fileCacheTestCtx

		// GetOrSet stores the concrete value on miss and returns the existing one on hit.
		value, err := cache.GetOrSet(ctx, "gos", "first", time.Minute)
		t.AssertNil(err)
		t.Assert(value, "first")
		value, err = cache.GetOrSet(ctx, "gos", "second", time.Minute)
		t.AssertNil(err)
		t.Assert(value, "first")

		// GetOrSet accepts a function value defensively and evaluates it once.
		value, err = cache.GetOrSet(ctx, "gos-func", func(ctx context.Context) (any, error) {
			return "from-func-value", nil
		}, time.Minute)
		t.AssertNil(err)
		t.Assert(value, "from-func-value")

		// GetOrSet with a nil result caches nothing.
		value, err = cache.GetOrSet(ctx, "gos-nil", nil, time.Minute)
		t.AssertNil(err)
		t.Assert(value, nil)
		value, err = cache.Get(ctx, "gos-nil")
		t.AssertNil(err)
		t.Assert(value, nil)

		// GetOrSetFunc runs the source on miss and skips it on hit.
		var getOrSetCalls int64
		value, err = cache.GetOrSetFunc(ctx, "gosf", func(ctx context.Context) (any, error) {
			atomic.AddInt64(&getOrSetCalls, 1)
			return "func-result", nil
		}, time.Minute)
		t.AssertNil(err)
		t.Assert(value, "func-result")
		value, err = cache.GetOrSetFunc(ctx, "gosf", func(ctx context.Context) (any, error) {
			atomic.AddInt64(&getOrSetCalls, 1)
			return "should-not-run", nil
		}, time.Minute)
		t.AssertNil(err)
		t.Assert(value, "func-result")
		t.Assert(atomic.LoadInt64(&getOrSetCalls), int64(1))

		// SetIfNotExistFunc runs only when absent and reports the winner flag.
		var setIfNotExistCalls int64
		ok, err := cache.SetIfNotExistFunc(ctx, "sinf", func(ctx context.Context) (any, error) {
			atomic.AddInt64(&setIfNotExistCalls, 1)
			return "sinf-value", nil
		}, time.Minute)
		t.AssertNil(err)
		t.Assert(ok, true)
		ok, err = cache.SetIfNotExistFunc(ctx, "sinf", func(ctx context.Context) (any, error) {
			atomic.AddInt64(&setIfNotExistCalls, 1)
			return "should-not-run", nil
		}, time.Minute)
		t.AssertNil(err)
		t.Assert(ok, false)
		t.Assert(atomic.LoadInt64(&setIfNotExistCalls), int64(1))

		// UpdateExpire preserves the value and replaces the absolute deadline.
		t.AssertNil(cache.Set(ctx, "exp", "exp-value", time.Hour))
		oldRemaining, err := cache.UpdateExpire(ctx, "exp", 10*time.Second)
		t.AssertNil(err)
		t.Assert(oldRemaining > 59*time.Minute, true)
		remaining, err := cache.GetExpire(ctx, "exp")
		t.AssertNil(err)
		t.Assert(remaining > 9*time.Second && remaining <= 10*time.Second, true)
		value, err = cache.Get(ctx, "exp")
		t.AssertNil(err)
		t.Assert(value, "exp-value")

		// UpdateExpire on a missing key returns -1 and does nothing.
		oldRemaining, err = cache.UpdateExpire(ctx, "missing-exp", time.Second)
		t.AssertNil(err)
		t.AssertEQ(oldRemaining, time.Duration(-1))

		// UpdateExpire with a negative duration deletes the key.
		oldRemaining, err = cache.UpdateExpire(ctx, "exp", -time.Second)
		t.AssertNil(err)
		value, err = cache.Get(ctx, "exp")
		t.AssertNil(err)
		t.Assert(value, nil)
	})
}

// TestAdapterFile_ErrorPathsAndEdgeBranches exercises defensive error and
// recovery branches of the file adapter.
func TestAdapterFile_ErrorPathsAndEdgeBranches(t *testing.T) {
	gtest.C(t, func(t *gtest.T) {
		ctx := fileCacheTestCtx
		dir := t.TempDir()
		cache := gcache.NewAdapterFile(dir)
		defer closeFileAdapter(t.T, cache)
		t.Assert(cache.Dir(), dir)

		// Keys and values that cannot be JSON-marshaled return errors instead of panicking.
		badKey := make(chan int)
		err := cache.Set(ctx, badKey, "v", 0)
		t.AssertNE(err, nil)
		_, err = cache.Get(ctx, badKey)
		t.AssertNE(err, nil)
		_, _, err = cache.Update(ctx, badKey, "v")
		t.AssertNE(err, nil)
		_, err = cache.UpdateExpire(ctx, badKey, time.Second)
		t.AssertNE(err, nil)
		_, err = cache.GetExpire(ctx, badKey)
		t.AssertNE(err, nil)
		_, err = cache.Remove(ctx, badKey)
		t.AssertNE(err, nil)

		err = cache.Set(ctx, "bad-value", make(chan int), 0)
		t.AssertNE(err, nil)

		// Update on a missing key reports exist=false without writing.
		oldValue, exist, err := cache.Update(ctx, "missing-update", "v")
		t.AssertNil(err)
		t.Assert(exist, false)
		t.Assert(oldValue, nil)

		// Update with nil value deletes the existing key and returns the old value.
		t.AssertNil(cache.Set(ctx, "update-nil", "old", 0))
		oldValue, exist, err = cache.Update(ctx, "update-nil", nil)
		t.AssertNil(err)
		t.Assert(exist, true)
		t.Assert(oldValue, "old")
		value, getErr := cache.Get(ctx, "update-nil")
		t.AssertNil(getErr)
		t.Assert(value, nil)

		// SetIfNotExist with nil value performs the delete branch under the claim.
		ok, err := cache.SetIfNotExist(ctx, "sin-nil", nil, 0)
		t.AssertNil(err)
		t.Assert(ok, true)

		// Externally truncating the log below the replay position triggers full recovery.
		t.AssertNil(cache.Set(ctx, "truncate-me", "v", 0))
		logPath := filepath.Join(dir, "gcache.log")
		t.AssertNil(os.Truncate(logPath, 0))
		value, err = cache.Get(ctx, "truncate-me")
		t.AssertNil(err)
		t.Assert(value, nil)
		// A write after the rewound log repairs and appends from the empty file.
		t.AssertNil(cache.Set(ctx, "after-truncate", "ok", 0))
		value, err = cache.Get(ctx, "after-truncate")
		t.AssertNil(err)
		t.Assert(value, "ok")
	})

	// Using a directory path as the log file makes construction fail.
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		t.AssertNil(os.Mkdir(filepath.Join(dir, "gcache.log"), 0o755))
		_, err := gcache.NewAdapterFileWithConfig(gcache.AdapterFileConfig{Dir: dir})
		t.AssertNE(err, nil)
	})

	// Operations on a closed adapter return an error rather than panicking.
	gtest.C(t, func(t *gtest.T) {
		cache := gcache.NewAdapterFile(t.TempDir())
		t.AssertNil(cache.Close(ctx))
		_, err := cache.Get(ctx, "k")
		t.AssertNE(err, nil)
		err = cache.Set(ctx, "k", "v", 0)
		t.AssertNE(err, nil)
	})
}

// TestAdapterFile_MultiProcessClaim is the real cross-process single-flight
// test. When the worker environment variable is set, the test binary acts as a
// worker process; otherwise the parent spawns several worker processes that
// race for the same key and asserts the source function runs exactly once.
func TestAdapterFile_MultiProcessClaim(t *testing.T) {
	if os.Getenv(fileWorkerEnv) == "1" {
		os.Exit(runAdapterFileWorker())
		return
	}
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		const workerCount = 6
		var (
			wg      sync.WaitGroup
			outputs = make([][]byte, workerCount)
			runErrs = make([]error, workerCount)
		)
		for i := 0; i < workerCount; i++ {
			wg.Add(1)
			go func(index int) {
				defer wg.Done()
				cmd := exec.Command(os.Args[0], "-test.run=^TestAdapterFile_MultiProcessClaim$", "-test.count=1")
				cmd.Env = append(os.Environ(),
					fileWorkerEnv+"=1",
					fileWorkerModeEnv+"="+fileWorkerModeClaim,
					fileWorkerDirEnv+"="+dir,
				)
				outputs[index], runErrs[index] = cmd.CombinedOutput()
			}(i)
		}
		wg.Wait()
		for i := 0; i < workerCount; i++ {
			if runErrs[i] != nil {
				t.Fatalf("claim worker %d failed: %v\noutput:\n%s", i, runErrs[i], outputs[i])
			}
			t.Assert(bytes.Contains(outputs[i], []byte(`"price":9900`)), true)
		}

		callBytes, err := os.ReadFile(filepath.Join(dir, "source_calls.log"))
		t.AssertNil(err)
		t.Assert(strings.Count(string(callBytes), "call\n"), 1)

		parent := gcache.NewAdapterFile(dir)
		defer closeFileAdapter(t.T, parent)
		value, err := parent.Get(fileCacheTestCtx, "product:detail:1001")
		t.AssertNil(err)
		t.Assert(gconv.Int(value.Map()["price"]), 9900)
	})
}

// TestAdapterFile_MultiProcessVisibility spawns a real writer process and then
// reads its committed frame from the parent process through a fresh adapter.
func TestAdapterFile_MultiProcessVisibility(t *testing.T) {
	if os.Getenv(fileWorkerEnv) == "1" {
		os.Exit(runAdapterFileWorker())
		return
	}
	gtest.C(t, func(t *gtest.T) {
		dir := t.TempDir()
		cmd := exec.Command(os.Args[0], "-test.run=^TestAdapterFile_MultiProcessVisibility$", "-test.count=1")
		cmd.Env = append(os.Environ(),
			fileWorkerEnv+"=1",
			fileWorkerModeEnv+"="+fileWorkerModeWrite,
			fileWorkerDirEnv+"="+dir,
		)
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("writer worker failed: %v\noutput:\n%s", err, output)
		}

		reader := gcache.NewAdapterFile(dir)
		defer closeFileAdapter(t.T, reader)
		value, err := reader.Get(fileCacheTestCtx, "sku:price:1")
		t.AssertNil(err)
		t.Assert(value, "new-price")
	})
}

// runAdapterFileWorker runs the worker side of the subprocess tests and returns
// the process exit code; the caller invokes os.Exit after deferred cleanup runs.
func runAdapterFileWorker() int {
	dir := os.Getenv(fileWorkerDirEnv)
	mode := os.Getenv(fileWorkerModeEnv)
	ctx := context.Background()
	cache := gcache.NewAdapterFile(dir)
	defer func() {
		if err := cache.Close(ctx); err != nil {
			fmt.Fprintf(os.Stderr, "close worker cache failed: %+v\n", err)
		}
	}()

	switch mode {
	case fileWorkerModeClaim:
		value, err := cache.GetOrSetFuncLock(ctx, "product:detail:1001", func(ctx context.Context) (any, error) {
			callPath := filepath.Join(dir, "source_calls.log")
			callFile, openErr := os.OpenFile(callPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
			if openErr != nil {
				return nil, openErr
			}
			if _, writeErr := callFile.WriteString("call\n"); writeErr != nil {
				if closeErr := callFile.Close(); closeErr != nil {
					fmt.Fprintf(os.Stderr, "close source-call file failed: %+v\n", closeErr)
				}
				return nil, writeErr
			}
			if closeErr := callFile.Close(); closeErr != nil {
				return nil, closeErr
			}
			time.Sleep(200 * time.Millisecond)
			return g.Map{"id": 1001, "price": 9900, "name": "product"}, nil
		}, time.Minute)
		if err != nil {
			fmt.Fprintf(os.Stderr, "claim worker failed: %+v\n", err)
			return 1
		}
		output, marshalErr := json.Marshal(value.Val())
		if marshalErr != nil {
			fmt.Fprintf(os.Stderr, "marshal worker result failed: %+v\n", marshalErr)
			return 1
		}
		fmt.Printf("RESULT=%s\n", output)
	case fileWorkerModeWrite:
		if err := cache.Set(ctx, "sku:price:1", "new-price", 0); err != nil {
			fmt.Fprintf(os.Stderr, "write worker failed: %+v\n", err)
			return 1
		}
		fmt.Println("WRITTEN=ok")
	default:
		fmt.Fprintf(os.Stderr, "unknown worker mode %q\n", mode)
		return 2
	}
	return 0
}
