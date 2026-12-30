package threepio_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/internal/faulty"
	"github.com/heojeongbo/threepio/memory"
)

// decodes is a message with something done to what it is decoded into, just before.
type decodes struct {
	driver.Message
	before func(v any)
}

func (d decodes) Decode(v any) error {
	d.before(v)
	return d.Message.Decode(v)
}

// patient is a context that does not end, and counts who begins to wait for that, and who gives up.
type patient struct {
	context.Context
	done          chan struct{}
	waited, gives atomic.Int32
}

func (p *patient) Done() <-chan struct{} { return p.done }

func (p *patient) AfterFunc(func()) (stop func() bool) {
	p.waited.Add(1)
	return func() bool {
		p.gives.Add(1)
		return true
	}
}

// outcomes returns what err says of a request, which has to be one thing at most.
func outcomes(err error) (says []error) {
	for _, outcome := range []error{threepio.ErrNotSent, threepio.ErrNoAnswer, threepio.ErrRefused} {
		if errors.Is(err, outcome) {
			says = append(says, outcome)
		}
	}
	return says
}

// unreadable is a response whose decoder needs something else first, and fails with that.
type unreadable struct{ why error }

func (u *unreadable) UnmarshalJSON([]byte) error {
	return &fs.PathError{Op: "open", Path: "the door", Err: u.why}
}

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
		x.ErrorIs(err, threepio.ErrUnserved)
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
			return func(ctx context.Context, _ any) (driver.Message, error) {
				<-ctx.Done()
				return nil, err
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
				return func(ctx context.Context, _ any) (driver.Message, error) {
					<-ctx.Done()
					return nil, fmt.Errorf("%w: %w", threepio.ErrNotSent, ctx.Err())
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
	t.Run("an answer that cannot be decoded says nothing of another request", func(t *testing.T) {
		for _, became := range []error{threepio.ErrNotSent, threepio.ErrNoAnswer, threepio.ErrRefused} {
			t.Run(became.Error(), func(t *testing.T) {
				x := require.New(t)
				reads := faulty.Driver{OnCall: func(next driver.Call) driver.Call {
					return func(ctx context.Context, req any) (driver.Message, error) {
						m, err := next(ctx, req)
						return decodes{m, func(v any) { v.(*unreadable).why = became }}, err
					}
				}}
				net := memory.NewNetwork(driver.JSON)
				a, b := newNode(t, reads.On(net.Driver())), newNode(t, net.Driver())
				c := threepio.NewClient(a, threepio.Procedure[valveRequest, unreadable](setValve), time.Second)
				handled := 0
				threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
					handled++
					return set(ctx, req)
				})
				open(t, a, b)

				_, err := c.Call(t.Context(), &valveRequest{30})
				x.Equal(1, handled)
				x.Empty(outcomes(err), "it is not one to ask again for")
				x.EqualError(err, `threepio: call "greenhouse/valve/set": decode the answer: open the door: `+became.Error())
				var why *fs.PathError
				x.ErrorAs(err, &why, "all else the decoder says is there")
			})
		}
	})
	t.Run("it never says two things at once", func(t *testing.T) {
		for _, c := range []struct {
			name string
			err  error
			says []error
		}{
			{
				"a refusal that passes on what the handler came to",
				fmt.Errorf("%w: ask the pump: %w", threepio.ErrRefused, threepio.ErrNotSent),
				[]error{threepio.ErrRefused},
			},
			{
				"a request that could not be encoded for want of an answer to another",
				fmt.Errorf("%w: encode the request: %w", threepio.ErrNotSent, threepio.ErrNoAnswer),
				[]error{threepio.ErrNotSent},
			},
			{
				"a request that could not be encoded because another one was refused",
				driver.NotSent(fmt.Errorf("encode the request: %w", threepio.ErrRefused)),
				[]error{threepio.ErrNotSent},
			},
			{
				"a layer that gave up on it",
				fmt.Errorf("it takes too long: %w", threepio.ErrNoAnswer),
				[]error{threepio.ErrNoAnswer},
			},
		} {
			t.Run(c.name, func(t *testing.T) {
				x := require.New(t)
				n := newFaulty(t, faulty.Driver{OnCall: func(driver.Call) driver.Call {
					return func(context.Context, any) (driver.Message, error) { return nil, c.err }
				}})
				valve := threepio.NewClient(n, setValve, time.Second)
				open(t, n)
				_, err := valve.Call(t.Context(), &valveRequest{30})
				x.Equal(c.says, outcomes(err))
				x.EqualError(err, `threepio: call "greenhouse/valve/set": `+c.err.Error())
			})
		}
		t.Run("a procedure the transport could not declare", func(t *testing.T) {
			x := require.New(t)
			refused := fmt.Errorf("ask the broker for it: %w", threepio.ErrRefused)
			n := newFaulty(t, faulty.Driver{OnDeclare: func(*driver.Endpoint) error { return refused }})
			valve := threepio.NewClient(n, setValve, time.Second, threepio.Optional())
			open(t, n)
			_, err := valve.Call(t.Context(), &valveRequest{30})
			x.Equal([]error{threepio.ErrNotSent}, outcomes(err))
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

func TestClient_CallThrough(t *testing.T) {
	// begun answers a request a minute after it has come.
	begun := func(_ context.Context, req *valveRequest) (*valveResponse, error) {
		time.Sleep(time.Minute)
		return (*valveResponse)(req), nil
	}
	// takenBack returns the driver of a program that gives up a request while it is on its way out.
	takenBack := func(asker context.CancelFunc) faulty.Driver {
		return faulty.Driver{OnCall: func(next driver.Call) driver.Call {
			return func(ctx context.Context, req any) (driver.Message, error) {
				asker()
				return next(ctx, req)
			}
		}}
	}

	t.Run("whoever asked may go once it has left, and still hears what became of it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			c := threepio.NewClient(a, setValve, time.Hour)
			threepio.Handle(b, setValve, begun)
			open(t, a, b)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			began := time.Now()
			res, err := c.CallThrough(ctx, &valveRequest{30})
			x.NoError(err)
			x.Equal(&valveResponse{30}, res)
			x.Equal(time.Minute, time.Since(began))
		})
	})
	t.Run("but they can give it up until then", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		ctx, cancel := context.WithCancel(t.Context())
		a, b := newNode(t, takenBack(cancel).On(net.Driver())), newNode(t, net.Driver())
		c := threepio.NewClient(a, setValve, time.Hour)
		handled := false
		threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
			handled = true
			return set(ctx, req)
		})
		open(t, a, b)

		_, err := c.CallThrough(ctx, &valveRequest{30})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorIs(err, context.Canceled)
		x.NoError(b.Close()) // which waits for a handler
		x.False(handled)
	})
	t.Run("its timeout ends it all the same", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			c := threepio.NewClient(a, setValve, 3*time.Second)
			threepio.Handle(b, setValve, begun)
			open(t, a, b)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			began := time.Now()
			_, err := c.CallThrough(ctx, &valveRequest{30})
			x.Equal(3*time.Second, time.Since(began))
			x.ErrorIs(err, threepio.ErrNoAnswer)
			x.ErrorIs(err, context.DeadlineExceeded)
		})
	})
	t.Run("so does the node as it closes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			c := threepio.NewClient(a, setValve, time.Hour)
			threepio.Handle(b, setValve, begun)
			open(t, a, b)
			ended := make(chan error, 1)
			go func() {
				_, err := c.CallThrough(t.Context(), &valveRequest{30})
				ended <- err
			}()
			synctest.Wait()

			x.NoError(a.Close())
			err := <-ended
			x.ErrorIs(err, threepio.ErrNoAnswer)
			x.ErrorIs(err, threepio.ErrClosed)
		})
	})
	t.Run("nothing of it stays with whoever asked, who may ask for more for years", func(t *testing.T) {
		x := require.New(t)
		a, b := newPair(t)
		c := threepio.NewClient(a, setValve, time.Hour)
		threepio.Handle(b, setValve, set)
		open(t, a, b)
		for _, call := range []func(context.Context, *valveRequest) (*valveResponse, error){c.Call, c.CallThrough} {
			ctx := &patient{Context: t.Context(), done: make(chan struct{})}
			_, err := call(ctx, &valveRequest{30})
			x.NoError(err)
			x.Positive(ctx.waited.Load())
			x.GreaterOrEqual(ctx.gives.Load(), ctx.waited.Load())
		}
		x.NoError(a.Close())
		ctx := &patient{Context: t.Context(), done: make(chan struct{})}
		_, err := c.CallThrough(ctx, &valveRequest{30})
		x.ErrorIs(err, threepio.ErrClosed, "so it has not even left")
		x.GreaterOrEqual(ctx.gives.Load(), ctx.waited.Load())
	})
	t.Run("whoever has gone before asks for nothing", func(t *testing.T) {
		x := require.New(t)
		a, b := newPair(t)
		c := threepio.NewClient(a, setValve, time.Hour)
		threepio.Handle(b, setValve, set)
		open(t, a, b)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := c.CallThrough(ctx, &valveRequest{30})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorIs(err, context.Canceled)
	})
}
