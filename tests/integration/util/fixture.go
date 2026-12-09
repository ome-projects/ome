package util

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Fixtures retries transient API errors while preparing objects for a test.
type Fixtures struct {
	Client client.Client
}

// Create retries a fixed name. It calls the client once when the server chooses the name.
// A duplicate name is an error because the name alone cannot identify who created the object.
func (f Fixtures) Create(ctx context.Context, obj client.Object) error {
	if obj.GetName() == "" {
		return f.Client.Create(ctx, obj)
	}
	return retryFixtureRequest(ctx, func(ctx context.Context) error {
		return f.Client.Create(ctx, obj)
	})
}

// Get reads an object needed to set up a test.
func (f Fixtures) Get(ctx context.Context, key client.ObjectKey, obj client.Object) error {
	return retryFixtureRequest(ctx, func(ctx context.Context) error {
		return f.Client.Get(ctx, key, obj)
	})
}

func retryFixtureRequest(ctx context.Context, request func(context.Context) error) error {
	var last error
	attempts := 0
	err := wait.PollUntilContextTimeout(ctx, PollInterval, MediumTimeout, true, func(ctx context.Context) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		attempts++
		err := request(ctx)
		// Keep the last server reply if the retry ends while waiting for a response.
		if last != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return false, ctx.Err()
		}
		last = err
		if IsTransientAPIError(last) {
			return false, nil
		}
		return last == nil, last
	})
	if err != nil && IsTransientAPIError(last) {
		return fmt.Errorf("test setup failed on client call %d: %w", attempts, last)
	}
	return err
}
