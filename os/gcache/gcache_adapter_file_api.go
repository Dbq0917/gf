// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file implements the Adapter interface for AdapterFile, mapping cache
// operations to the append-only frame log and the cross-process key claims.

package gcache

import (
	"context"
	"time"

	"github.com/gogf/gf/v2/container/gvar"
	"github.com/gogf/gf/v2/errors/gerror"
)

// Set sets cache with `key`-`value` pair, which is expired after `duration`.
//
// It does not expire if `duration` == 0.
// It deletes the key if `duration` < 0 or given `value` is nil.
func (a *AdapterFile) Set(ctx context.Context, key any, value any, duration time.Duration) error {
	if duration < 0 || value == nil {
		return a.appendDeleteFrame(ctx, key)
	}
	expireAt := int64(0)
	if duration > 0 {
		expireAt = time.Now().Add(duration).UnixNano()
	}
	return a.appendSetFrame(ctx, key, value, expireAt)
}

// SetMap batch sets cache with key-value pairs by `data` map, which is expired after `duration`.
//
// It does not expire if `duration` == 0.
// It deletes the keys of `data` if `duration` < 0 or given value is nil.
func (a *AdapterFile) SetMap(ctx context.Context, data map[any]any, duration time.Duration) error {
	for key, value := range data {
		if err := a.Set(ctx, key, value, duration); err != nil {
			return err
		}
	}
	return nil
}

// SetIfNotExist sets cache with `key`-`value` pair which is expired after `duration`
// if `key` does not exist in the cache. It returns true if the key was set.
//
// The check-and-set is protected by the cross-process per-key claim, so among
// competing processes only one caller wins the write.
func (a *AdapterFile) SetIfNotExist(ctx context.Context, key any, value any, duration time.Duration) (bool, error) {
	contained, err := a.Contains(ctx, key)
	if err != nil {
		return false, err
	}
	if contained {
		return false, nil
	}
	claim, _, err := a.claimKey(ctx, key)
	if err != nil {
		return false, err
	}
	defer claim.Release(ctx)

	if err = a.syncFromDisk(ctx); err != nil {
		return false, err
	}
	contained, err = a.Contains(ctx, key)
	if err != nil {
		return false, err
	}
	if contained {
		return false, nil
	}
	if duration < 0 || value == nil {
		if err = a.appendDeleteFrame(ctx, key); err != nil {
			return false, err
		}
		return true, nil
	}
	if err = a.Set(ctx, key, value, duration); err != nil {
		return false, err
	}
	return true, nil
}

// SetIfNotExistFunc sets `key` with the result of function `f` and returns true
// if `key` does not exist in the cache, or else returns false.
//
// Unlike SetIfNotExistFuncLock, `f` is executed without the cross-process claim.
// It does nothing if the result of `f` is nil.
func (a *AdapterFile) SetIfNotExistFunc(ctx context.Context, key any, f Func, duration time.Duration) (bool, error) {
	contained, err := a.Contains(ctx, key)
	if err != nil {
		return false, err
	}
	if contained {
		return false, nil
	}
	value, err := f(ctx)
	if err != nil {
		return false, err
	}
	if value == nil {
		return false, nil
	}
	if err = a.Set(ctx, key, value, duration); err != nil {
		return false, err
	}
	return true, nil
}

// SetIfNotExistFuncLock sets `key` with the result of function `f` and returns
// true if `key` does not exist in the cache, or else returns false.
//
// The cross-process per-key claim guarantees that only one process or goroutine
// executes `f`; waiters re-check the log and use the committed value. It does
// nothing if the result of `f` is nil.
func (a *AdapterFile) SetIfNotExistFuncLock(ctx context.Context, key any, f Func, duration time.Duration) (bool, error) {
	contained, err := a.Contains(ctx, key)
	if err != nil {
		return false, err
	}
	if contained {
		return false, nil
	}
	claim, _, err := a.claimKey(ctx, key)
	if err != nil {
		return false, err
	}
	defer claim.Release(ctx)

	if err = a.syncFromDisk(ctx); err != nil {
		return false, err
	}
	contained, err = a.Contains(ctx, key)
	if err != nil {
		return false, err
	}
	if contained {
		return false, nil
	}
	value, err := f(ctx)
	if err != nil {
		return false, err
	}
	if value == nil {
		return false, nil
	}
	if err = a.Set(ctx, key, value, duration); err != nil {
		return false, err
	}
	return true, nil
}

// Get retrieves and returns the associated value of given `key`.
// It returns nil if the key does not exist, its value is nil, or it is expired.
func (a *AdapterFile) Get(ctx context.Context, key any) (*gvar.Var, error) {
	if err := a.syncFromDisk(ctx); err != nil {
		return nil, err
	}
	canonical, _, err := encodeCacheKey(key)
	if err != nil {
		return nil, gerror.Wrap(err, `encode cache key failed`)
	}
	entry := a.lookupActiveEntry(canonical)
	if entry == nil {
		return nil, nil
	}
	return gvar.New(entry.value), nil
}

// GetOrSet retrieves and returns the value of `key`, or sets `key`-`value`
// pair and returns `value` if `key` does not exist in the cache.
func (a *AdapterFile) GetOrSet(ctx context.Context, key any, value any, duration time.Duration) (*gvar.Var, error) {
	result, err := a.Get(ctx, key)
	if err != nil || result != nil {
		return result, err
	}
	resolved, err := evalCacheValue(ctx, value)
	if err != nil {
		return nil, err
	}
	if resolved == nil {
		return nil, nil
	}
	if err = a.Set(ctx, key, resolved, duration); err != nil {
		return nil, err
	}
	return gvar.New(resolved), nil
}

// GetOrSetFunc retrieves and returns the value of `key`, or sets `key` with
// the result of function `f` and returns its result if `key` does not exist.
//
// Unlike GetOrSetFuncLock, `f` is executed without the cross-process claim.
func (a *AdapterFile) GetOrSetFunc(ctx context.Context, key any, f Func, duration time.Duration) (*gvar.Var, error) {
	result, err := a.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if result != nil {
		return result, nil
	}
	value, err := f(ctx)
	if err != nil {
		return nil, err
	}
	if value == nil {
		return nil, nil
	}
	if err = a.Set(ctx, key, value, duration); err != nil {
		return nil, err
	}
	return gvar.New(value), nil
}

// GetOrSetFuncLock retrieves and returns the value of `key`, or sets `key` with
// the result of function `f` and returns its result if `key` does not exist.
//
// The cross-process per-key claim ensures only one process or goroutine claims
// the miss and executes `f` (the source fetch); every other caller waits for
// the claim and returns the committed value. This prevents duplicate source
// requests and duplicate side effects such as repeated order creation.
func (a *AdapterFile) GetOrSetFuncLock(ctx context.Context, key any, f Func, duration time.Duration) (*gvar.Var, error) {
	result, err := a.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if result != nil {
		return result, nil
	}
	claim, _, err := a.claimKey(ctx, key)
	if err != nil {
		return nil, err
	}
	defer claim.Release(ctx)

	if err = a.syncFromDisk(ctx); err != nil {
		return nil, err
	}
	result, err = a.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if result != nil {
		return result, nil
	}
	value, err := f(ctx)
	if err != nil {
		return nil, err
	}
	if value == nil {
		return nil, nil
	}
	if err = a.Set(ctx, key, value, duration); err != nil {
		return nil, err
	}
	return gvar.New(value), nil
}

// Contains checks and returns true if `key` exists and is not expired.
func (a *AdapterFile) Contains(ctx context.Context, key any) (bool, error) {
	value, err := a.Get(ctx, key)
	if err != nil {
		return false, err
	}
	return value != nil, nil
}

// Size returns the number of non-expired items in the cache.
func (a *AdapterFile) Size(ctx context.Context) (int, error) {
	if err := a.syncFromDisk(ctx); err != nil {
		return 0, err
	}
	return len(a.validSnapshot()), nil
}

// Data returns a copy of all non-expired key-value pairs as map type.
func (a *AdapterFile) Data(ctx context.Context) (map[any]any, error) {
	if err := a.syncFromDisk(ctx); err != nil {
		return nil, err
	}
	snapshot := a.validSnapshot()
	data := make(map[any]any, len(snapshot))
	for _, entry := range snapshot {
		data[entry.key] = entry.value
	}
	return data, nil
}

// Keys returns all non-expired keys in the cache as slice.
func (a *AdapterFile) Keys(ctx context.Context) ([]any, error) {
	if err := a.syncFromDisk(ctx); err != nil {
		return nil, err
	}
	snapshot := a.validSnapshot()
	keys := make([]any, 0, len(snapshot))
	for _, entry := range snapshot {
		keys = append(keys, entry.key)
	}
	return keys, nil
}

// Values returns all non-expired values in the cache as slice.
func (a *AdapterFile) Values(ctx context.Context) ([]any, error) {
	if err := a.syncFromDisk(ctx); err != nil {
		return nil, err
	}
	snapshot := a.validSnapshot()
	values := make([]any, 0, len(snapshot))
	for _, entry := range snapshot {
		values = append(values, entry.value)
	}
	return values, nil
}

// Update updates the value of `key` without changing its absolute expiration
// and returns the old value. The returned `exist` is false if the key does not
// exist. It deletes the key if the given value is nil.
func (a *AdapterFile) Update(ctx context.Context, key any, value any) (oldValue *gvar.Var, exist bool, err error) {
	if err = a.syncFromDisk(ctx); err != nil {
		return nil, false, err
	}
	canonical, _, err := encodeCacheKey(key)
	if err != nil {
		return nil, false, gerror.Wrap(err, `encode cache key failed`)
	}
	entry := a.lookupActiveEntry(canonical)
	if entry == nil {
		return nil, false, nil
	}
	oldValue = gvar.New(entry.value)
	if value == nil {
		if err = a.appendDeleteFrame(ctx, key); err != nil {
			return nil, false, err
		}
		return oldValue, true, nil
	}
	if err = a.appendSetFrame(ctx, key, value, entry.expireAt); err != nil {
		return nil, false, err
	}
	return oldValue, true, nil
}

// UpdateExpire updates the expiration of `key` and returns the old remaining
// duration. It returns -1 and does nothing if the key does not exist. It deletes
// the key if `duration` < 0; duration == 0 makes the key never expire.
func (a *AdapterFile) UpdateExpire(ctx context.Context, key any, duration time.Duration) (oldDuration time.Duration, err error) {
	if err = a.syncFromDisk(ctx); err != nil {
		return 0, err
	}
	canonical, _, err := encodeCacheKey(key)
	if err != nil {
		return 0, gerror.Wrap(err, `encode cache key failed`)
	}
	entry := a.lookupActiveEntry(canonical)
	if entry == nil {
		return -1, nil
	}
	oldDuration = expireRemaining(entry.expireAt, time.Now())
	if duration < 0 {
		if err = a.appendDeleteFrame(ctx, key); err != nil {
			return 0, err
		}
		return oldDuration, nil
	}
	newExpireAt := int64(0)
	if duration > 0 {
		newExpireAt = time.Now().Add(duration).UnixNano()
	}
	if err = a.appendSetFrame(ctx, key, entry.value, newExpireAt); err != nil {
		return 0, err
	}
	return oldDuration, nil
}

// GetExpire retrieves the remaining expiration duration of `key`.
// It returns 0 if the key never expires and -1 if the key does not exist.
func (a *AdapterFile) GetExpire(ctx context.Context, key any) (time.Duration, error) {
	if err := a.syncFromDisk(ctx); err != nil {
		return 0, err
	}
	canonical, _, err := encodeCacheKey(key)
	if err != nil {
		return 0, gerror.Wrap(err, `encode cache key failed`)
	}
	entry := a.lookupActiveEntry(canonical)
	if entry == nil {
		return -1, nil
	}
	return expireRemaining(entry.expireAt, time.Now()), nil
}

// Remove deletes one or more keys from cache and returns the value of the last
// deleted item.
func (a *AdapterFile) Remove(ctx context.Context, keys ...any) (lastValue *gvar.Var, err error) {
	if err = a.syncFromDisk(ctx); err != nil {
		return nil, err
	}
	var removedValue any
	for _, key := range keys {
		canonical, _, encodeErr := encodeCacheKey(key)
		if encodeErr != nil {
			return nil, gerror.Wrap(encodeErr, `encode cache key failed`)
		}
		entry := a.lookupActiveEntry(canonical)
		if entry == nil {
			continue
		}
		removedValue = entry.value
		if err = a.appendDeleteFrame(ctx, key); err != nil {
			return nil, err
		}
	}
	return gvar.New(removedValue), nil
}

// Clear clears all data of the cache by appending a Clear frame.
func (a *AdapterFile) Clear(ctx context.Context) error {
	return a.appendClearFrame(ctx)
}

// evalCacheValue evaluates a function-typed value, matching the memory adapter's
// defensive support for Func-like values passed to GetOrSet.
func evalCacheValue(ctx context.Context, value any) (any, error) {
	if function, ok := value.(Func); ok {
		return function(ctx)
	}
	if function, ok := value.(func(context.Context) (any, error)); ok {
		return function(ctx)
	}
	return value, nil
}
