package threepio_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/internal/faulty"
)

func TestClient_Call(t *testing.T) {
	// never answers, but for its context.
	never := func(ctx context.Context, _ *valveRequest) (*valveResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}

	t.Run("it returns the answer", func(t *testing.T) {
		x := require.New(t)
		a, b := newPair(t)
		c := threepio.NewClient(a, setValve, time.Second)
		threepio.Handle(b, setValve, set)
		open(t, a, b)
		res, err := c.Call(t.Context(), &valveRequest{30})
		x.NoError(err)
		x.Equal(&valveResponse{30}, res)
	})
	t.Run("it does not wait for ever, even if the caller would", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			c := threepio.NewClient(a, setValve, 3*time.Second)
			threepio.Handle(b, setValve, never)
			open(t, a, b)

			began := time.Now()
			_, err := c.Call(context.Background(), &valveRequest{30})
			x.Equal(3*time.Second, time.Since(began))
			x.ErrorIs(err, threepio.ErrNoAnswer)
			x.ErrorIs(err, context.DeadlineExceeded)
			x.NotErrorIs(err, threepio.ErrNotSent, "the other side has it")
			x.EqualError(err, `threepio: call "greenhouse/valve/set": no answer: context deadline exceeded`)
		})
	})
	t.Run("the caller can give up sooner, and hears its own reason", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			c := threepio.NewClient(a, setValve, time.Hour)
			threepio.Handle(b, setValve, never)
			open(t, a, b)
			why := errors.New("the button was let go")
			ctx, cancel := context.WithCancelCause(t.Context())
			time.AfterFunc(time.Second, func() { cancel(why) })

			_, err := c.Call(ctx, &valveRequest{30})
			x.ErrorIs(err, threepio.ErrNoAnswer)
			x.ErrorIs(err, why)
		})
	})
	t.Run("what became of another request says nothing about this one", func(t *testing.T) {
		// Whoever asks for several things at once gives up on the rest when one fails.
		for _, became := range []error{threepio.ErrNotSent, threepio.ErrRefused} {
			t.Run(became.Error(), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					x := require.New(t)
					a, b := newPair(t)
					c := threepio.NewClient(a, setValve, time.Hour)
					threepio.Handle(b, setValve, never)
					open(t, a, b)
					ctx, cancel := context.WithCancelCause(t.Context())
					time.AfterFunc(time.Second, func() { cancel(&fs.PathError{Op: "open", Path: "the door", Err: became}) })

					_, err := c.Call(ctx, &valveRequest{30})
					x.ErrorIs(err, threepio.ErrNoAnswer, "the other side has it")
					x.NotErrorIs(err, became)
					x.EqualError(err, `threepio: call "greenhouse/valve/set": no answer: open the door: `+became.Error())
					var why *fs.PathError
					x.ErrorAs(err, &why, "all else the reason says is there")
				})
			})
		}
	})
	t.Run("the node closing ends it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			c := threepio.NewClient(a, setValve, time.Hour)
			threepio.Handle(b, setValve, never)
			open(t, a, b)
			ended := make(chan error, 1)
			go func() {
				_, err := c.Call(t.Context(), &valveRequest{30})
				ended <- err
			}()
			synctest.Wait()

			x.NoError(a.Close())
			err := <-ended
			x.ErrorIs(err, threepio.ErrNoAnswer, "the other side may be at it")
			x.ErrorIs(err, threepio.ErrClosed)
		})
	})
	t.Run("a procedure nobody serves is not one that was asked", func(t *testing.T) {
		x := require.New(t)
		n, _ := newPair(t)
		c := threepio.NewClient(n, setValve, time.Second)
		open(t, n)
		_, err := c.Call(t.Context(), &valveRequest{30})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.NotErrorIs(err, threepio.ErrNoAnswer)
	})
	t.Run("a refusal is an answer", func(t *testing.T) {
		x := require.New(t)
		a, b := newPair(t)
		c := threepio.NewClient(a, setValve, time.Second)
		threepio.Handle(b, setValve, func(context.Context, *valveRequest) (*valveResponse, error) {
			return nil, errors.New("the valve is stuck")
		})
		open(t, a, b)
		_, err := c.Call(t.Context(), &valveRequest{30})
		x.ErrorIs(err, threepio.ErrRefused)
		x.NotErrorIs(err, threepio.ErrNoAnswer)
		x.EqualError(err, `threepio: call "greenhouse/valve/set": refused: the valve is stuck`)
	})
	t.Run("nothing is not a request", func(t *testing.T) {
		n, _ := newPair(t)
		c := threepio.NewClient(n, setValve, time.Second)
		open(t, n)
		_, err := c.Call(t.Context(), nil)
		require.ErrorIs(t, err, threepio.ErrNotSent)
	})

	// failing returns a client whose transport fails each call with err, after
	// the deadline of the call.
	failing := func(t *testing.T, err error) *threepio.Client[valveRequest, valveResponse] {
		t.Helper()
		n := newFaulty(t, faulty.Driver{OnCall: func(driver.Call) driver.Call {
			return func(ctx context.Context, _, _ any) error {
				<-ctx.Done()
				return err
			}
		}})
		c := threepio.NewClient(n, setValve, time.Second)
		open(t, n)
		return c
	}
	t.Run("a transport that knows it was not sent is believed, however late", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			c := failing(t, fmt.Errorf("%w: no connection: %w", threepio.ErrNotSent, context.DeadlineExceeded))
			_, err := c.Call(t.Context(), &valveRequest{30})
			x.ErrorIs(err, threepio.ErrNotSent)
			x.NotErrorIs(err, threepio.ErrNoAnswer)
		})
	})
	t.Run("one that was not sent because the node closed says both", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			n := newFaulty(t, faulty.Driver{OnCall: func(driver.Call) driver.Call {
				return func(ctx context.Context, _, _ any) error {
					<-ctx.Done()
					return fmt.Errorf("%w: %w", threepio.ErrNotSent, ctx.Err())
				}
			}})
			c := threepio.NewClient(n, setValve, time.Hour)
			open(t, n)
			ended := make(chan error, 1)
			go func() {
				_, err := c.Call(t.Context(), &valveRequest{30})
				ended <- err
			}()
			synctest.Wait()

			x.NoError(n.Close())
			err := <-ended
			x.ErrorIs(err, threepio.ErrNotSent)
			x.ErrorIs(err, threepio.ErrClosed, "the caller's own context has not ended")
			x.NotErrorIs(err, threepio.ErrNoAnswer)
		})
	})
	t.Run("a transport that failed is not a missing answer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			c := failing(t, errFault)
			_, err := c.Call(t.Context(), &valveRequest{30})
			x.ErrorIs(err, errFault)
			x.NotErrorIs(err, threepio.ErrNotSent)
			x.NotErrorIs(err, threepio.ErrNoAnswer)
		})
	})
}
