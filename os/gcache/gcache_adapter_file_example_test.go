// Copyright GoFrame Author(https://goframe.org). All Rights Reserved.
//
// This Source Code Form is subject to the terms of the MIT License.
// If a copy of the MIT was not distributed with this file,
// You can obtain one at https://github.com/gogf/gf.

// This file provides a runnable usage example for the cross-process file cache adapter.

package gcache_test

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/os/gcache"
)

// ExampleAdapterFile shows how to share one cache directory between multiple
// processes and use the cross-process single-flight GetOrSetFuncLock for a
// cache-aside product detail query.
func ExampleAdapterFile() {
	dir, err := os.MkdirTemp("", "gcache-file-example-")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	cache := gcache.NewWithAdapter(gcache.NewAdapterFile(dir))
	defer func() {
		if closeErr := cache.Close(context.Background()); closeErr != nil {
			panic(closeErr)
		}
	}()

	ctx := context.Background()
	product, err := cache.GetOrSetFuncLock(ctx, "product:1", func(ctx context.Context) (any, error) {
		// The source fetch (for example the product detail API) runs in only
		// one process at a time for the shared key.
		return g.Map{"id": 1, "name": "GoFrame", "price": 9900}, nil
	}, 10*time.Minute)
	if err != nil {
		panic(err)
	}

	fmt.Println(product.Map()["name"])

	// Output:
	// GoFrame
}
