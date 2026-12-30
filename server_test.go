package threepio_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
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

const (
	// firstWord is how long a request waits for the node to be open.
	firstWord = time.Second
	// lastWord is how long a node that closes waits for its answers to leave.
	lastWord = time.Second
)

func TestHandle(t *testing.T) {
	t.Run("the program hears that it did not answer, and that it does again", func(t *testing.T) {
		x := require.New(t)
		var said log
		a, b := newPair(t)
		b.Hooks = said.trouble()
		c := threepio.NewClient(a, setValve, time.Second)
		wrong := threepio.NewClient(a, threepio.Procedure[[]string, valveResponse]{Name: setValve.Name}, time.Second)
		threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
			switch {
			case req.Percent < 0:
				return nil, errors.New("it is a valve, not a pump")
			case req.Percent > 100:
				return nil, nil
			}
			return set(ctx, req)
		})
		open(t, a, b)

		for range 2 {
			_, err := c.Call(t.Context(), &valveRequest{-1})
			x.ErrorIs(err, threepio.ErrRefused)
		}
		const (
			refused = `threepio: serve "greenhouse/valve/set": it is a valve, not a pump`
			again   = "greenhouse/valve/set works again"
		)
		x.Equal([]string{refused}, said.all(), "once")

		_, err := c.Call(t.Context(), &valveRequest{1})
		x.NoError(err)
		x.Equal([]string{refused, again}, said.all(), "before the caller has its answer")
		_, err = c.Call(t.Context(), &valveRequest{101})
		x.ErrorIs(err, threepio.ErrRefused)
		x.ErrorContains(err, "the handler returned neither a response nor an error")

		_, err = c.Call(t.Context(), &valveRequest{1})
		x.NoError(err)
		_, err = wrong.Call(t.Context(), &[]string{"open"})
		x.ErrorIs(err, threepio.ErrRefused)
		x.ErrorContains(err, "decode the request")
		x.Len(said.all(), 5)
	})
	t.Run("it hears both in the order in which they happened", func(t *testing.T) {
		x := require.New(t)
		var said log
		a, b := newPair(t)
		hearing, heard := make(chan struct{}), make(chan struct{})
		b.Hooks.Failing = said.add
		b.Hooks.Recovered = func(ep threepio.Endpoint) {
			close(hearing)
			<-heard
			said.recovered(ep)
		}
		c := threepio.NewClient(a, setValve, time.Minute)
		threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
			if req.Percent < 0 {
				return nil, errFault
			}
			return set(ctx, req)
		})
		open(t, a, b)
		call := func(percent int) { _, _ = c.Call(t.Context(), &valveRequest{percent}) }

		call(-1)
		var calling sync.WaitGroup
		calling.Go(func() { call(1) })
		<-hearing
		calling.Go(func() { call(-1) })
		time.Sleep(10 * time.Millisecond) // for it to fail while the program still hears of the one before
		close(heard)
		calling.Wait()
		const refused = `threepio: serve "greenhouse/valve/set": fault`
		x.Equal([]string{refused, "greenhouse/valve/set works again", refused}, said.all())
	})
	t.Run("a request that arrives while the node opens waits for that", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			net := memory.NewNetwork(driver.JSON)
			a := newNode(t, net.Driver())
			c := threepio.NewClient(a, setValve, time.Hour)
			open(t, a)
			answered := make(chan error, 1)

			// The transport is open a while before the node is.
			waits := false
			b := newNode(t, faulty.Driver{OnOpen: func(ctx context.Context, next func(context.Context) error) error {
				err := next(ctx)
				go func() {
					_, err := c.Call(t.Context(), &valveRequest{30})
					answered <- err
				}()
				synctest.Wait()
				waits = len(answered) == 0
				return err
			}}.On(net.Driver()))
			p := threepio.NewPublisher(b, temperature)
			threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
				// It uses the node, which it could not have before.
				if err := p.Send(ctx, &reading{}); err != nil {
					return nil, err
				}
				return set(ctx, req)
			})
			start := time.Now()
			open(t, b)
			x.True(waits)
			x.NoError(<-answered)
			x.Zero(time.Since(start), "and no longer")
		})
	})
	t.Run("but not for long", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			net := memory.NewNetwork(driver.JSON)
			a := newNode(t, net.Driver())
			c := threepio.NewClient(a, setValve, time.Hour)
			open(t, a)

			// Two transports, one of which takes its time.
			slow := faulty.Driver{OnOpen: func(ctx context.Context, next func(context.Context) error) error {
				time.Sleep(time.Minute)
				return next(ctx)
			}}
			b := newNode(t, threepio.Mux(net.Driver(), threepio.Route{
				Match:  func(ep threepio.Endpoint) bool { return !isValve(ep) },
				Driver: slow.On(memory.NewNetwork(driver.JSON).Driver()),
			}))
			var opened atomic.Int64
			threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
				opened.Add(1)
				return set(ctx, req)
			})
			go func() { _ = b.Open(t.Context()) }()
			synctest.Wait()

			start := time.Now()
			_, err := c.Call(t.Context(), &valveRequest{100})
			x.ErrorIs(err, threepio.ErrRefused)
			x.ErrorContains(err, "the node is not open")
			x.Equal(firstWord, time.Since(start))
			time.Sleep(time.Hour)
			x.Zero(opened.Load(), "whoever has asked for that is gone")
			_, err = c.Call(t.Context(), &valveRequest{100})
			x.NoError(err)
		})
	})
	t.Run("a request that arrives while the node fails to open is not served", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			net := memory.NewNetwork(driver.JSON)
			a := newNode(t, net.Driver())
			c := threepio.NewClient(a, setValve, time.Hour)
			open(t, a)
			answered := make(chan error, 1)

			b := newNode(t, faulty.Driver{OnOpen: func(ctx context.Context, next func(context.Context) error) error {
				err := next(ctx)
				go func() {
					_, err := c.Call(t.Context(), &valveRequest{30})
					answered <- err
				}()
				synctest.Wait()
				return errors.Join(err, errFault)
			}}.On(net.Driver()))
			threepio.Handle(b, setValve, func(context.Context, *valveRequest) (*valveResponse, error) {
				t.Error("it is served by a node that is not open")
				return nil, nil
			})

			start := time.Now()
			x.ErrorIs(b.Open(t.Context()), errFault)
			err := <-answered
			x.ErrorIs(err, threepio.ErrRefused)
			x.ErrorContains(err, "the node is closed")
			x.Zero(time.Since(start), "it does not wait any longer")
		})
	})
	t.Run("the node closing ends the handler's context, and waits for it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			var failing log
			a, b := newPair(t)
			b.Hooks.Failing = failing.add
			c := threepio.NewClient(a, setValve, time.Hour)
			var left error
			threepio.Handle(b, setValve, func(ctx context.Context, _ *valveRequest) (*valveResponse, error) {
				<-ctx.Done()
				time.Sleep(time.Second) // it puts things in order
				left = ctx.Err()
				return nil, left
			})
			open(t, a, b)
			go func() { _, _ = c.Call(t.Context(), &valveRequest{30}) }()
			synctest.Wait()

			x.NoError(b.Close())
			x.ErrorIs(left, context.Canceled)
			x.Empty(failing.all(), "it was told to end")
		})
	})
	t.Run("it ends when the handler returns as well", func(t *testing.T) {
		x := require.New(t)
		a, b := newPair(t)
		c := threepio.NewClient(a, setValve, time.Second)
		var its context.Context
		threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
			its = ctx // for something that is still at it, say
			return set(ctx, req)
		})
		open(t, a, b)
		_, err := c.Call(t.Context(), &valveRequest{30})
		x.NoError(err)
		x.ErrorIs(its.Err(), context.Canceled)
	})
	t.Run("another node it uses is not the one that closed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			other := newFaulty(t, faulty.Driver{
				OnSend: func(driver.Send) driver.Send {
					return func(ctx context.Context, _ any) error {
						<-ctx.Done()
						return ctx.Err()
					}
				},
				OnCall: func(driver.Call) driver.Call {
					return func(ctx context.Context, _ any) (driver.Message, error) {
						<-ctx.Done()
						return nil, ctx.Err()
					}
				},
			})
			p := threepio.NewPublisher(other, temperature)
			further := threepio.NewClient(other, setValve, time.Hour)
			c := threepio.NewClient(a, setValve, time.Hour)
			var sent, called error
			threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
				var both sync.WaitGroup
				both.Go(func() { sent = p.Send(ctx, &reading{}) })
				both.Go(func() { _, called = further.Call(ctx, req) })
				both.Wait()
				return nil, sent
			})
			open(t, a, b, other)
			go func() { _, _ = c.Call(t.Context(), &valveRequest{30}) }()
			synctest.Wait()

			x.NoError(b.Close())
			for _, err := range []error{sent, called} {
				x.ErrorIs(err, context.Canceled)
				x.NotErrorIs(err, threepio.ErrClosed, "it is open")
			}
		})
	})
	t.Run("an optional one that cannot be served leaves the program running", func(t *testing.T) {
		x := require.New(t)
		var unavailable log
		n := newFaulty(t, faulty.Driver{OnDeclare: func(*driver.Endpoint) error { return errFault }})
		n.Hooks.Unavailable = unavailable.add
		for range 2 {
			threepio.Handle(n, setValve, set, threepio.Optional())
		}
		open(t, n)
		const why = `threepio: serve "greenhouse/valve/set": fault`
		x.Equal([]string{why, why}, unavailable.all(), "it has no handler yet that would be in the way")
	})
}

// What a driver may do with a request, and what it has to be spared.
func TestHandle_Answer(t *testing.T) {
	// serving returns a client, and the node that serves it on a driver with the
	// fault.
	serving := func(t *testing.T, fault faulty.Driver) (c *threepio.Client[valveRequest, valveResponse], b *threepio.Node) {
		net := memory.NewNetwork(driver.JSON)
		a := newNode(t, net.Driver())
		c = threepio.NewClient(a, setValve, time.Hour)
		open(t, a)
		return c, newNode(t, fault.On(net.Driver()))
	}
	// answering has the driver answer with f.
	answering := func(f func(ctx context.Context, answer func(ctx context.Context) error) error) faulty.Driver {
		return faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, req driver.Message, answer driver.Answer) {
			h.Handle(ctx, req, func(ctx context.Context, res any, err error) error {
				return f(ctx, func(ctx context.Context) error { return answer(ctx, res, err) })
			})
		})}
	}

	t.Run("the last answers are out before the transport closes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			var order log
			slow := answering(func(ctx context.Context, answer func(ctx context.Context) error) error {
				time.Sleep(lastWord / 2)
				order.add(threepio.Endpoint{}, fmt.Errorf("answered, %v", ctx.Err()))
				return answer(ctx)
			})
			slow.OnClose = func(next func() error) error {
				order.add(threepio.Endpoint{}, errors.New("closed"))
				return next()
			}
			c, b := serving(t, slow)
			threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
				<-ctx.Done()
				return set(ctx, req)
			})
			open(t, b)
			answered := make(chan error, 1)
			go func() {
				_, err := c.Call(t.Context(), &valveRequest{30})
				answered <- err
			}()
			synctest.Wait()

			x.NoError(b.Close())
			x.NoError(<-answered)
			x.Equal([]string{"answered, <nil>", "closed"}, order.all())
		})
	})
	t.Run("a transport that does not take them holds up the program for a moment", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			var failing log
			var gaveUp error
			c, b := serving(t, answering(func(ctx context.Context, answer func(ctx context.Context) error) error {
				<-ctx.Done()
				gaveUp = ctx.Err()
				_ = answer(ctx) // for the caller to end
				return gaveUp
			}))
			b.Hooks.Failing = failing.add
			threepio.Handle(b, setValve, set)
			open(t, b)
			go func() { _, _ = c.Call(t.Context(), &valveRequest{30}) }()
			time.Sleep(time.Hour) // which is no reason to give up

			start := time.Now()
			err := b.Close()
			x.Equal(lastWord, time.Since(start))
			x.ErrorIs(gaveUp, context.Canceled)
			x.ErrorIs(err, threepio.ErrClosed)
			x.ErrorContains(err, `serve "greenhouse/valve/set": answer: the node is closed`, "whoever asked hears nothing")
			x.Empty(failing.all(), "it was told to end")
		})
	})
	t.Run("a request that comes too late is nobody's loss", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			var h driver.Handler
			c, b := serving(t, faulty.Driver{OnHandle: func(next driver.Handler) driver.Handler {
				h = next
				return next
			}})
			threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
				time.Sleep(time.Minute)
				return set(ctx, req)
			})
			open(t, b)
			go func() { _, _ = c.Call(t.Context(), &valveRequest{30}) }()
			synctest.Wait()
			closed := make(chan error, 1)
			go func() { closed <- b.Close() }()
			synctest.Wait()

			var refusal error
			h.Handle(t.Context(), driver.Encoded{Data: []byte(`{}`), Codec: driver.JSON}, func(_ context.Context, _ any, err error) error {
				refusal = err
				return errFault // which does not get out either
			})
			x.ErrorIs(refusal, threepio.ErrClosed)
			x.NoError(<-closed)
		})
	})
	t.Run("a connection that is lost meanwhile may have taken more with it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			var said log
			var h driver.Handler
			c, b := serving(t, faulty.Driver{OnHandle: func(next driver.Handler) driver.Handler {
				h = next
				return next
			}})
			b.Hooks = said.trouble()
			threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
				time.Sleep(time.Minute)
				return set(ctx, req)
			})
			open(t, b)
			go func() { _, _ = c.Call(t.Context(), &valveRequest{30}) }()
			synctest.Wait()
			closed := make(chan error, 1)
			go func() { closed <- b.Close() }()
			synctest.Wait()

			for range 3 { // which is said once
				h.Fail(errFault)
				h.Recover()
			}
			x.EqualError(<-closed, `threepio: serve "greenhouse/valve/set": fault`)
			x.Empty(said.all())
		})
	})
	t.Run("but not if it is only said once more that no request arrives", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			var h driver.Handler
			c, b := serving(t, faulty.Driver{OnHandle: func(next driver.Handler) driver.Handler {
				h = next
				return next
			}})
			threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
				time.Sleep(time.Minute)
				return set(ctx, req)
			})
			open(t, b)
			go func() { _, _ = c.Call(t.Context(), &valveRequest{30}) }()
			synctest.Wait()
			h.Fail(errFault)
			closed := make(chan error, 1)
			go func() { closed <- b.Close() }()
			synctest.Wait()
			h.Fail(errFault)
			x.NoError(<-closed)
		})
	})
	t.Run("even if none arrived before, for another reason", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var h driver.Handler
			c, b := serving(t, faulty.Driver{OnHandle: func(next driver.Handler) driver.Handler {
				h = next
				return next
			}})
			threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
				time.Sleep(time.Minute)
				return set(ctx, req)
			})
			open(t, b)
			go func() { _, _ = c.Call(t.Context(), &valveRequest{30}) }()
			synctest.Wait()
			h.Fail(errors.New("the broker refuses it"))
			closed := make(chan error, 1)
			go func() { closed <- b.Close() }()
			synctest.Wait()
			h.Fail(errFault)
			require.EqualError(t, <-closed, `threepio: serve "greenhouse/valve/set": fault`)
		})
	})
	t.Run("the program hears of one that does not get out", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			var failing log
			c, b := serving(t, answering(func(ctx context.Context, answer func(ctx context.Context) error) error {
				return errors.Join(errFault, answer(ctx))
			}))
			b.Hooks.Failing = failing.add
			threepio.Handle(b, setValve, set)
			open(t, b)

			_, err := c.Call(t.Context(), &valveRequest{30})
			x.NoError(err)
			synctest.Wait() // the caller has its answer before the driver says what is wrong
			x.Equal([]string{`threepio: serve "greenhouse/valve/set": answer: fault`}, failing.all())
		})
	})
	t.Run("the driver's context brings something along and ends nothing", func(t *testing.T) {
		type trace struct{}
		x := require.New(t)
		over, end := context.WithCancel(context.WithValue(t.Context(), trace{}, "7f3a"))
		end()
		c, b := serving(t, faulty.Driver{OnHandle: faulty.Handle(func(_ context.Context, h driver.Handler, req driver.Message, answer driver.Answer) {
			h.Handle(over, req, func(ctx context.Context, res any, err error) error {
				return errors.Join(ctx.Err(), answer(ctx, res, err))
			})
		})})
		b.Hooks.Failing = func(_ threepio.Endpoint, err error) { t.Error(err) }
		threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
			if id := ctx.Value(trace{}); id != "7f3a" {
				return nil, fmt.Errorf("the trace is %v", id)
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return set(ctx, req)
		})
		open(t, b)

		_, err := c.Call(t.Context(), &valveRequest{30})
		x.NoError(err)
		x.NoError(b.Close())
	})
}

// What the program hears of requests that do not arrive, and answers that do not
// get out.
func TestHandle_Hooks(t *testing.T) {
	const (
		failing = `threepio: serve "greenhouse/valve/set": fault`
		again   = "greenhouse/valve/set works again"
	)
	// serving returns a client of a handler, what the driver has to tell the handler's
	// node, and what the program hears of it.
	serving := func(t *testing.T, fn func(context.Context, *valveRequest) (*valveResponse, error)) (*threepio.Client[valveRequest, valveResponse], driver.Handler, *log) {
		var h driver.Handler
		net := memory.NewNetwork(driver.JSON)
		a := newNode(t, net.Driver())
		b := newNode(t, faulty.Driver{OnHandle: func(next driver.Handler) driver.Handler {
			h = next
			return next
		}}.On(net.Driver()))
		said := &log{}
		b.Hooks = said.trouble()
		c := threepio.NewClient(a, setValve, time.Hour)
		threepio.Handle(b, setValve, fn)
		open(t, a, b)
		return c, h, said
	}

	t.Run("each is said once", func(t *testing.T) {
		x := require.New(t)
		_, h, said := serving(t, set)
		h.Recover()
		x.Empty(said.all(), "nothing was wrong")
		for range 2 {
			h.Fail(errFault)
			h.Fail(errFault)
			h.Recover()
			h.Recover()
		}
		x.Equal([]string{failing, again, failing, again}, said.all())
	})
	t.Run("a request that comes and is answered says it as well", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			c, h, said := serving(t, set)
			h.Fail(errFault)
			_, err := c.Call(t.Context(), &valveRequest{30})
			x.NoError(err)
			synctest.Wait()
			x.Equal([]string{failing, again}, said.all())
		})
	})
	t.Run("a response that cannot be sent is not mended by a refusal that can", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			type share struct{ Of float64 }
			of := threepio.Procedure[valveRequest, share]{Name: "share"}
			var said log
			a, b := newPair(t)
			b.Hooks = said.trouble()
			c := threepio.NewClient(a, of, time.Hour)
			threepio.Handle(b, of, func(_ context.Context, req *valveRequest) (*share, error) {
				if req.Percent < 0 {
					return nil, errFault
				}
				return &share{1 / float64(req.Percent)}, nil // which JSON has no word for if it is 0
			})
			open(t, a, b)
			for range 3 {
				for _, percent := range []int{0, -1} {
					_, err := c.Call(t.Context(), &valveRequest{percent})
					x.ErrorIs(err, threepio.ErrRefused)
					synctest.Wait()
				}
			}
			const unsaid = `threepio: serve "share": answer: encode the response: json: unsupported value: +Inf`
			x.Equal([]string{unsaid}, said.all())
			_, err := c.Call(t.Context(), &valveRequest{50})
			x.NoError(err)
			synctest.Wait()
			x.Equal([]string{unsaid, "share works again"}, said.all())
		})
	})
	// asked returns what the program hears of a handler, and how the driver asks that
	// something: it says then what became of the answer.
	asked := func(t *testing.T) (*log, driver.Handler, func(sent func() error)) {
		_, h, said := serving(t, set)
		return said, h, func(sent func() error) {
			req := driver.Encoded{Data: []byte(`{}`), Codec: driver.JSON}
			go h.Handle(t.Context(), req, func(context.Context, any, error) error { return sent() })
			synctest.Wait()
		}
	}
	const unsaid = `threepio: serve "greenhouse/valve/set": answer: fault`
	t.Run("one that is on its way says nothing of another that is lost meanwhile", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			said, _, ask := asked(t)
			slow := make(chan error)
			ask(func() error { return <-slow })
			ask(func() error { return errFault })
			slow <- nil
			synctest.Wait()
			require.Equal(t, []string{unsaid}, said.all())
		})
	})
	t.Run("answers that are lost with a connection are no trouble once there is another", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			said, h, ask := asked(t)
			back := make(chan struct{})
			for range 10 { // the driver says so of some at once, and of the others only then
				ask(func() error { return errFault })
				ask(func() error { <-back; return errFault })
			}
			x.Equal([]string{unsaid}, said.all())
			h.Fail(errFault)
			h.Recover()
			x.Equal([]string{unsaid, again}, said.all())

			close(back)
			synctest.Wait()
			heard := said.all()
			x.Contains(heard[2:], unsaid)
			x.Equal(again, heard[len(heard)-1])
		})
	})
	t.Run("several at once say it once", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, h, said := serving(t, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
				time.Sleep(time.Second) // by then all of them have come
				return set(ctx, req)
			})
			h.Fail(errFault)
			for range 10 {
				go func() { _, _ = c.Call(t.Context(), &valveRequest{30}) }()
			}
			time.Sleep(time.Minute)
			require.Equal(t, []string{failing, again}, said.all())
		})
	})
	t.Run("one from before does not", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			c, h, said := serving(t, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
				time.Sleep(time.Minute)
				return set(ctx, req)
			})
			time.AfterFunc(time.Second, func() { h.Fail(errFault) })
			_, err := c.Call(t.Context(), &valveRequest{30})
			x.NoError(err)
			synctest.Wait()
			x.Equal([]string{failing}, said.all(), "nobody knows yet whether another one would come")
			h.Recover()
			x.Equal([]string{failing, again}, said.all())
		})
	})
	t.Run("it works again when nothing is wrong any more", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			c, h, said := serving(t, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
				if req.Percent > 100 {
					return nil, errFault
				}
				return set(ctx, req)
			})
			ask := func(percent int) {
				_, _ = c.Call(t.Context(), &valveRequest{percent})
				synctest.Wait()
			}
			ask(101)
			h.Fail(errFault)
			h.Recover()
			x.Equal([]string{failing}, said.all(), "the handler still fails")
			h.Fail(errFault)
			ask(101)
			x.Equal([]string{failing}, said.all(), "requests come again, and it fails them")
			ask(1)
			x.Equal([]string{failing, again}, said.all())
		})
	})
	t.Run("they are heard in turn, whoever says them", func(t *testing.T) {
		x := require.New(t)
		_, h, said := serving(t, set)
		var several sync.WaitGroup
		for range 4 {
			several.Go(func() {
				for range 100 {
					h.Fail(errFault)
					h.Recover()
				}
			})
		}
		several.Wait()
		x.Zero(len(said.all()) % 2)
		for i, what := range said.all() {
			x.Equal([]string{failing, again}[i%2], what)
		}
	})
}
