package leaving_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio/internal/leaving"
)

type key struct{}

func TestUntil(t *testing.T) {
	why := errors.New("the door is open")

	t.Run("it ends with whoever asked, as long as nothing has left", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			asker, end := context.WithCancelCause(context.WithValue(t.Context(), key{}, "a value"))
			ctx, release := leaving.Until(asker)
			defer release()
			x.NoError(ctx.Err())
			x.NoError(context.Cause(ctx))
			x.Equal("a value", ctx.Value(key{}))

			end(why)
			<-ctx.Done()
			x.Equal(context.Canceled, ctx.Err())
			x.Equal(why, context.Cause(ctx))
			x.Equal(context.Canceled, leaving.Now(ctx))
		})
	})
	t.Run("so it does if their time is up, which it does not foretell", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			asker, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			ctx, release := leaving.Until(asker)
			defer release()
			_, has := ctx.Deadline()
			x.False(has)
			began := time.Now()
			<-ctx.Done()
			x.Equal(time.Second, time.Since(began))
			x.Equal(context.DeadlineExceeded, ctx.Err())
		})
	})
	t.Run("it does not once it has left", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			asker, end := context.WithCancelCause(t.Context())
			ctx, release := leaving.Until(asker)
			defer release()
			node, close := context.WithCancel(ctx) // as a node and a client's timeout make one of it
			x.NoError(leaving.Now(node))
			end(why)
			synctest.Wait()
			x.NoError(ctx.Err())
			x.NoError(context.Cause(ctx))
			x.NoError(node.Err())
			close()
			x.Equal(context.Canceled, node.Err())
		})
	})
	t.Run("nothing leaves for somebody who has just gone", func(t *testing.T) {
		// The context ends on a goroutine of its own, so there is a moment at which only whoever asked has.
		for range 1000 {
			asker, end := context.WithCancel(t.Context())
			ctx, release := leaving.Until(asker)
			node, close := context.WithCancel(ctx)
			end()
			require.Equal(t, context.Canceled, leaving.Now(node))
			require.Equal(t, context.Canceled, ctx.Err(), "and whoever waits for it hears that")
			release()
			close()
		}
	})
	t.Run("what leaves again does so only if they are still there", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			asker, end := context.WithCancel(t.Context())
			ctx, release := leaving.Until(asker)
			defer release()
			x.NoError(leaving.Now(ctx))
			x.NoError(leaving.Now(ctx))
			end()
			x.Equal(context.Canceled, leaving.Now(ctx))
			synctest.Wait()
			x.NoError(ctx.Err(), "the first may still be answered")
		})
	})
	t.Run("the closer one counts as well", func(t *testing.T) {
		x := require.New(t)
		ctx, release := leaving.Until(t.Context())
		defer release()
		node, close := context.WithCancel(ctx)
		close()
		x.Equal(context.Canceled, leaving.Now(node))
	})
	t.Run("one that has been released stays as it is", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			asker, end := context.WithCancel(t.Context())
			ctx, release := leaving.Until(asker)
			release()
			end()
			synctest.Wait()
			require.NoError(t, ctx.Err())
		})
	})
}

func TestNow(t *testing.T) {
	t.Run("for any other context it is its error", func(t *testing.T) {
		x := require.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		x.NoError(leaving.Now(ctx))
		cancel()
		x.Equal(context.Canceled, leaving.Now(ctx))
	})
}
