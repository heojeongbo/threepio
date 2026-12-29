package threepio_test

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/internal/faulty"
	"github.com/heojeongbo/threepio/memory"
)

var errFault = errors.New("fault")

func TestNode_Phases(t *testing.T) {
	// use has every kind of declaration used, and returns what each said.
	use := func(t *testing.T, n *threepio.Node) func() map[string]error {
		p := threepio.NewPublisher(n, temperature)
		state := threepio.NewState(n, door, threepio.NeverStale)
		stream := threepio.NewStream(n, temperature)
		client := threepio.NewClient(n, setValve, time.Second)
		return func() map[string]error {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
			defer cancel()
			said := map[string]error{}
			said["Publisher.Send"] = p.Send(ctx, &reading{})
			_, said["Client.Call"] = client.Call(ctx, &valveRequest{})
			_, said["Stream.Subscribe"] = stream.Subscribe(1)
			_, said["State.Subscribe"] = state.Subscribe(1)
			_, said["State.Wait"] = state.Wait(ctx, time.Time{})
			return said
		}
	}

	t.Run("nothing can be used before Open", func(t *testing.T) {
		x := require.New(t)
		n, _ := newPair(t)
		for op, err := range use(t, n)() {
			x.ErrorIs(err, threepio.ErrNotOpen, op)
		}
	})
	t.Run("nothing can be used after Close", func(t *testing.T) {
		x := require.New(t)
		n, _ := newPair(t)
		used := use(t, n)
		open(t, n)
		x.NoError(n.Close())
		for op, err := range used() {
			x.ErrorIs(err, threepio.ErrClosed, op)
		}
	})
	t.Run("what could not be sent was not sent", func(t *testing.T) {
		x := require.New(t)
		n, _ := newPair(t)
		said := use(t, n)()
		x.ErrorIs(said["Publisher.Send"], threepio.ErrNotSent)
		x.ErrorIs(said["Client.Call"], threepio.ErrNotSent)
	})
	t.Run("nothing can be declared after Open", func(t *testing.T) {
		x := require.New(t)
		var unavailable log
		n, _ := newPair(t)
		n.Hooks.Unavailable = unavailable.add
		open(t, n)

		s := threepio.NewState(n, temperature, time.Second)
		x.ErrorIs(s.Err(), threepio.ErrOpened)
		_, ok := s.Get()
		x.False(ok)
		_, err := s.Subscribe(1)
		x.ErrorIs(err, threepio.ErrOpened)
		_, err = s.Wait(t.Context(), time.Time{})
		x.ErrorIs(err, threepio.ErrOpened)
		x.Equal([]string{`threepio: subscribe "greenhouse/temperature": the node has already been opened`}, unavailable.all())

		// It returns nothing that could say so.
		x.PanicsWithError(`threepio: serve "greenhouse/valve/set": the node has already been opened`,
			func() { threepio.Handle(n, setValve, set) })
	})
	t.Run("while it opens nothing can be used yet, and it is too late to declare", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			n := newFaulty(t, faulty.Driver{OnOpen: func(ctx context.Context, next func(context.Context) error) error {
				time.Sleep(time.Second)
				return next(ctx)
			}})
			used := use(t, n)
			go func() { _ = n.Open(t.Context()) }()
			synctest.Wait()
			for op, err := range used() {
				x.ErrorIs(err, threepio.ErrNotOpen, op)
			}
			x.ErrorIs(threepio.NewPublisher(n, door).Err(), threepio.ErrOpened)
			x.ErrorIs(n.Open(t.Context()), threepio.ErrOpened)
		})
	})
	t.Run("nothing can be declared after Close", func(t *testing.T) {
		x := require.New(t)
		n, _ := newPair(t)
		x.NoError(n.Close())
		x.ErrorIs(threepio.NewPublisher(n, temperature).Err(), threepio.ErrClosed)
		x.NotPanics(func() { threepio.Handle(n, setValve, set) }, "whoever closed it knows")
	})
	t.Run("a node opens once", func(t *testing.T) {
		x := require.New(t)
		n, _ := newPair(t)
		open(t, n)
		x.ErrorIs(n.Open(t.Context()), threepio.ErrOpened)
		x.NoError(n.Close())
		x.ErrorIs(n.Open(t.Context()), threepio.ErrClosed)
	})
}

func TestNode_Open(t *testing.T) {
	t.Run("it names every endpoint that cannot be used, and closes", func(t *testing.T) {
		x := require.New(t)
		closed := 0
		n := newFaulty(t, faulty.Driver{
			OnDeclare: func(ep *driver.Endpoint) error {
				if ep.Name == door.Name {
					return errFault
				}
				return nil
			},
			OnOpen: func(context.Context, func(context.Context) error) error {
				t.Error("there is no point in opening the transport")
				return nil
			},
			OnClose: func(next func() error) error {
				closed++
				return next()
			},
		})
		threepio.NewState(n, door, threepio.NeverStale)
		threepio.NewState(n, temperature, 0)
		threepio.NewState(n, threepio.Topic[position]{Name: "greenhouse/window", Retained: true}, time.Second)
		threepio.NewState(n, threepio.Topic[reading]{Name: "{where}/temperature"}, time.Second)
		threepio.NewPublisher(n, threepio.Topic[reading]{Name: "{where}/temperature"})
		threepio.NewPublisher(n, threepio.Topic[reading]{})
		threepio.NewPublisher(n, temperature, threepio.Every(time.Second))
		told := threepio.Topic[reading]{Name: "greenhouse/valve/set", Procedure: true} // as a hook is
		threepio.NewPublisher(n, told)
		threepio.NewState(n, told, time.Second)
		threepio.NewStream(n, told)
		retained := setValve
		retained.Retained = true
		threepio.NewClient(n, setValve, 0)
		threepio.NewClient(n, retained, time.Second)
		threepio.NewClient(n, setValve.Under("{house}"), time.Second)
		threepio.Handle(n, retained, set)
		threepio.Handle(n, setValve.Under("{house}"), set)
		threepio.Handle[valveRequest, valveResponse](n, setValve, nil)
		threepio.Handle(n, setValve, set)
		threepio.Handle(n, setValve, set)
		fine := threepio.NewPublisher(n, temperature)

		err := n.Open(t.Context())
		x.ErrorIs(err, errFault)
		x.EqualError(err, `threepio: subscribe "greenhouse/door": fault
threepio: subscribe "greenhouse/temperature": staleAfter has to be more than nothing
threepio: subscribe "greenhouse/window": the last message of a retained topic may be of any age when it arrives, so only NeverStale is true of it
threepio: subscribe "{where}/temperature": a pattern stands for several names, and can only be read as a stream
threepio: publish "{where}/temperature": a pattern stands for several names, and can only be read as a stream
threepio: publish "": it has no name
threepio: publish "greenhouse/temperature": only a topic that is read has a use for Every
threepio: publish "greenhouse/valve/set": it says that it is a procedure, and is declared as a topic
threepio: subscribe "greenhouse/valve/set": it says that it is a procedure, and is declared as a topic
threepio: subscribe "greenhouse/valve/set": it says that it is a procedure, and is declared as a topic
threepio: call "greenhouse/valve/set": a call needs a timeout
threepio: call "greenhouse/valve/set": a procedure has no last message to keep, so it cannot be Retained
threepio: call "{house}/greenhouse/valve/set": a pattern stands for several names, and can only be read as a stream
threepio: serve "greenhouse/valve/set": a procedure has no last message to keep, so it cannot be Retained
threepio: serve "{house}/greenhouse/valve/set": a pattern stands for several names, and can only be read as a stream
threepio: serve "greenhouse/valve/set": there is no handler
threepio: serve "greenhouse/valve/set": the node already has a handler for it`)

		x.NoError(fine.Err())
		x.ErrorIs(fine.Send(t.Context(), &reading{}), threepio.ErrClosed)
		x.Equal(1, closed)
		x.NoError(n.Close())
		x.Equal(1, closed, "closing again closes nothing")
	})
	t.Run("an endpoint the program can do without does not stop it", func(t *testing.T) {
		x := require.New(t)
		var unavailable log
		n := newFaulty(t, faulty.Driver{OnDeclare: func(*driver.Endpoint) error { return errFault }})
		n.Hooks.Unavailable = func(ep threepio.Endpoint, err error) {
			unavailable.add(ep, err)
			x.Equal(ep.Name == setValve.Name, ep.Procedure)
		}

		s := threepio.NewState(n, temperature, time.Second, threepio.Optional())
		p := threepio.NewPublisher(n, temperature, threepio.Optional())
		c := threepio.NewClient(n, setValve, time.Second, threepio.Optional())
		open(t, n)

		x.ErrorIs(s.Err(), errFault)
		x.ErrorIs(p.Send(t.Context(), &reading{}), errFault)
		_, err := c.Call(t.Context(), &valveRequest{})
		x.ErrorIs(err, errFault)
		x.Equal([]string{
			`threepio: subscribe "greenhouse/temperature": fault`,
			`threepio: publish "greenhouse/temperature": fault`,
			`threepio: call "greenhouse/valve/set": fault`,
		}, unavailable.all())
	})
	t.Run("the program cannot do without what it declares wrongly", func(t *testing.T) {
		x := require.New(t)
		var unavailable log
		n := newFaulty(t, faulty.Driver{})
		n.Hooks.Unavailable = unavailable.add
		threepio.NewStream(n, threepio.Topic[reading]{Name: "greenhouse/{where"}, threepio.Optional())
		threepio.NewState(n, temperature, 0, threepio.Optional())
		threepio.NewPublisher(n, temperature.Under("{house}"), threepio.Optional())
		threepio.NewClient(n, setValve, 0, threepio.Optional())
		threepio.Handle[valveRequest, valveResponse](n, setValve, nil, threepio.Optional())

		x.EqualError(n.Open(t.Context()), `threepio: subscribe "greenhouse/{where": "{where" in it is neither a text nor a {word}
threepio: subscribe "greenhouse/temperature": staleAfter has to be more than nothing
threepio: publish "{house}/greenhouse/temperature": a pattern stands for several names, and can only be read as a stream
threepio: call "greenhouse/valve/set": a call needs a timeout
threepio: serve "greenhouse/valve/set": there is no handler`)
		x.Empty(unavailable.all(), "it is not the transport that lacks something")
	})
	t.Run("a hook set after the declarations hears of them, whatever Open comes to", func(t *testing.T) {
		for name, opens := range map[string]error{"it opens": nil, "it does not": errFault} {
			t.Run(name, func(t *testing.T) {
				x := require.New(t)
				var unavailable log
				n := newFaulty(t, faulty.Driver{
					OnDeclare: func(*driver.Endpoint) error { return errFault },
					OnOpen:    func(context.Context, func(context.Context) error) error { return opens },
				})
				threepio.NewState(n, temperature, time.Second, threepio.Optional())
				n.Hooks.Unavailable = unavailable.add // as a main does that gets the program from a constructor
				x.ErrorIs(n.Open(t.Context()), opens)
				x.Equal([]string{`threepio: subscribe "greenhouse/temperature": fault`}, unavailable.all())
			})
		}
	})
	t.Run("nobody has to listen to a hook", func(t *testing.T) {
		n := newFaulty(t, faulty.Driver{OnDeclare: func(*driver.Endpoint) error { return errFault }})
		threepio.NewState(n, temperature, time.Second, threepio.Optional())
		open(t, n)
	})
	t.Run("a transport that does not open is the error", func(t *testing.T) {
		x := require.New(t)
		n := newFaulty(t, faulty.Driver{OnOpen: func(context.Context, func(context.Context) error) error { return errFault }})
		err := n.Open(t.Context())
		x.ErrorIs(err, errFault)
		x.EqualError(err, "threepio: open the transport: fault")
		x.ErrorIs(threepio.NewPublisher(n, temperature).Err(), threepio.ErrClosed)
	})
	t.Run("a state that cannot be received is found as late as that", func(t *testing.T) {
		x := require.New(t)
		var unavailable log
		cannot := faulty.Driver{OnReceive: func(driver.Receive) driver.Receive {
			return func(driver.Sink) (func() error, error) { return nil, errFault }
		}}

		n := newFaulty(t, cannot)
		threepio.NewState(n, temperature, time.Second)
		x.ErrorIs(n.Open(t.Context()), errFault)

		n = newFaulty(t, cannot)
		n.Hooks.Unavailable = unavailable.add
		s := threepio.NewState(n, temperature, time.Second, threepio.Optional())
		open(t, n)
		x.ErrorIs(s.Err(), errFault)
		x.Equal([]string{`threepio: subscribe "greenhouse/temperature": fault`}, unavailable.all())
	})
	t.Run("what is still being declared is waited for, and works", func(t *testing.T) {
		// What the topic has kept arrives while the node opens, and the race detector
		// watches what it finds there.
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a := newNode(t, net.Driver())
		p := threepio.NewPublisher(a, door)
		open(t, a)
		send(t, p, position{Open: true})

		declaring := make(chan struct{})
		b := newNode(t, faulty.Driver{OnDeclare: func(*driver.Endpoint) error {
			close(declaring)
			return nil
		}}.On(net.Driver()))
		declared := make(chan *threepio.State[position])
		go func() { declared <- threepio.NewState(b, door, threepio.NeverStale) }()
		<-declaring
		open(t, b)
		v, ok := (<-declared).Get()
		x.True(ok)
		x.Equal(&position{Open: true}, v)
	})
	t.Run("it does not open once ctx has ended, however far it has come", func(t *testing.T) {
		// ends has the driver end ctx at one step, and say nothing of it.
		type steps struct {
			opened, received, stopped, closed int
		}
		for _, c := range []struct {
			name string
			at   func(at steps) bool
			says string
			want steps
		}{
			{"before it begins", func(at steps) bool { return at == steps{} }, "threepio: open the transport: context canceled", steps{0, 0, 0, 1}},
			{"while the transport opens", func(at steps) bool { return at.opened == 1 && at.received == 0 }, "threepio: open: context canceled", steps{1, 0, 0, 1}},
			{"as the first state starts to receive", func(at steps) bool { return at.received == 1 }, "threepio: open: context canceled", steps{1, 1, 1, 1}},
			{"as the last one does", func(at steps) bool { return at.received == 2 }, "threepio: open: context canceled", steps{1, 2, 2, 1}},
		} {
			t.Run(c.name, func(t *testing.T) {
				x := require.New(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var is steps
				step := func(count *int) {
					if *count++; c.at(is) {
						cancel()
					}
				}
				n := newFaulty(t, faulty.Driver{
					OnOpen: func(_ context.Context, next func(context.Context) error) error {
						step(&is.opened)
						return next(t.Context())
					},
					OnReceive: func(next driver.Receive) driver.Receive {
						return func(s driver.Sink) (func() error, error) {
							step(&is.received)
							stop, err := next(s)
							return func() error {
								is.stopped++
								return stop()
							}, err
						}
					},
					OnClose: func(next func() error) error {
						is.closed++
						return next()
					},
				})
				threepio.NewState(n, temperature, time.Second)
				threepio.NewState(n, door, threepio.NeverStale)
				p := threepio.NewPublisher(n, temperature)
				if c.at(is) {
					cancel()
				}

				err := n.Open(ctx)
				x.ErrorIs(err, context.Canceled)
				x.EqualError(err, c.says)
				x.Equal(c.want, is, "what has begun has ended too")
				x.ErrorIs(p.Send(t.Context(), &reading{}), threepio.ErrClosed)
			})
		}
	})
	t.Run("what cannot be used is in its error all the same", func(t *testing.T) {
		x := require.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		n := newFaulty(t, faulty.Driver{OnReceive: func(driver.Receive) driver.Receive {
			return func(driver.Sink) (func() error, error) {
				cancel()
				return nil, errFault
			}
		}})
		threepio.NewState(n, temperature, time.Second)
		err := n.Open(ctx)
		x.ErrorIs(err, errFault)
		x.ErrorIs(err, context.Canceled)
	})
	t.Run("it has opened once it tells the hooks, whatever becomes of ctx then", func(t *testing.T) {
		x := require.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		n := newFaulty(t, faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error {
			if ep.Name == door.Name {
				return errFault
			}
			return nil
		}})
		n.Hooks.Unavailable = func(threepio.Endpoint, error) { cancel() }
		threepio.NewPublisher(n, door, threepio.Optional())
		p := threepio.NewPublisher(n, temperature)
		x.NoError(n.Open(ctx))
		x.ErrorIs(ctx.Err(), context.Canceled)
		send(t, p, reading{21})
	})
	t.Run("ctx bounds opening and nothing after it", func(t *testing.T) {
		x := require.New(t)
		a, b := newPair(t)
		p := threepio.NewPublisher(a, temperature)
		s := threepio.NewState(b, temperature, time.Second)
		open(t, a)

		ctx, cancel := context.WithCancel(t.Context())
		x.NoError(b.Open(ctx))
		cancel()
		send(t, p, reading{21})
		v, ok := s.Get()
		x.True(ok)
		x.Equal(&reading{21}, v)
	})
}

func TestNode_Close(t *testing.T) {
	t.Run("it gives up an Open in progress", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			n := newFaulty(t, faulty.Driver{OnOpen: func(ctx context.Context, _ func(context.Context) error) error {
				<-ctx.Done()
				return ctx.Err()
			}})
			opened := make(chan error, 1)
			go func() { opened <- n.Open(t.Context()) }()
			synctest.Wait()

			x.NoError(n.Close())
			err := <-opened
			x.ErrorIs(err, threepio.ErrClosed)
			x.EqualError(err, "threepio: open the transport: the node is closed: context canceled")
		})
	})
	t.Run("a transport that opens all the same does not bring the node back", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			n := newFaulty(t, faulty.Driver{OnOpen: func(ctx context.Context, next func(context.Context) error) error {
				<-ctx.Done()
				return next(t.Context())
			}})
			p := threepio.NewPublisher(n, temperature)
			opened := make(chan error, 1)
			go func() { opened <- n.Open(t.Context()) }()
			synctest.Wait()

			x.NoError(n.Close())
			x.ErrorIs(<-opened, threepio.ErrClosed)
			x.ErrorIs(p.Send(t.Context(), &reading{}), threepio.ErrClosed)
		})
	})
	t.Run("it waits until the hooks have heard what Open has to tell them", func(t *testing.T) {
		for name, opens := range map[string]error{"it opens": nil, "it does not": errFault} {
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					x := require.New(t)
					var order log
					n := newFaulty(t, faulty.Driver{
						OnDeclare: func(*driver.Endpoint) error { return errFault },
						OnOpen:    func(context.Context, func(context.Context) error) error { return opens },
					})
					n.Hooks.Unavailable = func(ep threepio.Endpoint, _ error) {
						time.Sleep(time.Second) // a log that takes its time
						order.say(ep.Name)
					}
					threepio.NewPublisher(n, temperature, threepio.Optional())
					threepio.NewPublisher(n, door, threepio.Optional())
					go func() { _ = n.Open(t.Context()) }()
					synctest.Wait()

					x.NoError(n.Close())
					order.say("closed")
					synctest.Wait()
					x.Equal([]string{temperature.Name, door.Name, "closed"}, order.all())
				})
			})
		}
	})
	t.Run("so it does with what is declared too late, unless it has begun by then", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			var order log
			n, _ := newPair(t)
			n.Hooks.Unavailable = func(ep threepio.Endpoint, _ error) {
				time.Sleep(time.Second)
				order.say(ep.Name)
			}
			open(t, n)
			go func() { threepio.NewPublisher(n, temperature) }()
			go func() {
				time.Sleep(time.Second / 2)
				threepio.NewPublisher(n, door)
			}()
			synctest.Wait()

			x.NoError(n.Close())
			order.say("closed")
			time.Sleep(time.Second)
			x.Equal([]string{temperature.Name, "closed", door.Name}, order.all())
		})
	})
	t.Run("whoever closes it as well waits as long, and hears the same", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			n := newFaulty(t, faulty.Driver{OnClose: func(next func() error) error {
				time.Sleep(time.Second)
				return errors.Join(next(), errFault)
			}})
			open(t, n)
			began := time.Now()
			closed := make(chan error)
			for range 3 {
				go func() { closed <- n.Close() }()
			}
			for range 3 {
				x.ErrorIs(<-closed, errFault)
				x.Equal(time.Second, time.Since(began))
			}
		})
	})
	t.Run("it waits for whatever is in progress before it closes the transport", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			var order log
			slowly := func(what string) { // it notices that it is over, and takes a while
				time.Sleep(time.Second)
				order.add(threepio.Endpoint{}, errors.New(what))
			}
			n := newFaulty(t, faulty.Driver{
				OnSend: func(driver.Send) driver.Send {
					return func(context.Context, any) error {
						slowly("sent")
						return nil
					}
				},
				OnClose: func(next func() error) error {
					order.add(threepio.Endpoint{}, errors.New("closed"))
					return next()
				},
			})
			p := threepio.NewPublisher(n, temperature)
			open(t, n)
			go func() { _ = p.Send(t.Context(), &reading{}) }()
			synctest.Wait()

			x.NoError(n.Close())
			x.Equal([]string{"sent", "closed"}, order.all())
		})
	})
	t.Run("it does not wait for a transport that never takes a message", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			n := newFaulty(t, faulty.Driver{OnSend: func(driver.Send) driver.Send {
				return func(ctx context.Context, _ any) error {
					<-ctx.Done()
					return ctx.Err()
				}
			}})
			p := threepio.NewPublisher(n, temperature)
			open(t, n)
			sent := make(chan error, 1)
			go func() { sent <- p.Send(context.Background(), &reading{}) }()
			synctest.Wait()

			x.NoError(n.Close())
			err := <-sent
			x.ErrorIs(err, threepio.ErrClosed)
			x.EqualError(err, `threepio: publish "greenhouse/temperature": the node is closed: context canceled`)
		})
	})
	t.Run("it says what went wrong, every time", func(t *testing.T) {
		x := require.New(t)
		errStop, errClose := errors.New("stop"), errors.New("close")
		n := newFaulty(t, faulty.Driver{
			OnReceive: func(next driver.Receive) driver.Receive {
				return func(s driver.Sink) (func() error, error) {
					stop, err := next(s)
					return func() error { return errors.Join(stop(), errStop) }, err
				}
			},
			OnClose: func(next func() error) error { return errors.Join(next(), errClose) },
		})
		threepio.NewState(n, temperature, time.Second)
		open(t, n)

		err := n.Close()
		x.ErrorIs(err, errStop)
		x.ErrorIs(err, errClose)
		x.ErrorContains(err, `threepio: subscribe "greenhouse/temperature": stop`)
		x.Equal(err, n.Close())
	})
	t.Run("a panic on the way does not keep it from closing", func(t *testing.T) {
		// The program is about to end, and closes the node as it does. What it ends
		// with has to be the panic, and not a Close that never returns.
		boom := func(*driver.Endpoint) error { panic("boom") }
		refuse := func(*driver.Endpoint) error { return errFault }
		for _, c := range []struct {
			name    string
			fault   faulty.Driver
			panicks func(n *threepio.Node)
		}{
			{"a declaration", faulty.Driver{OnDeclare: boom}, func(n *threepio.Node) {
				threepio.NewPublisher(n, temperature)
			}},
			{"opening the transport", faulty.Driver{OnOpen: func(context.Context, func(context.Context) error) error { panic("boom") }}, func(n *threepio.Node) {
				_ = n.Open(t.Context())
			}},
			{"a hook", faulty.Driver{OnDeclare: refuse}, func(n *threepio.Node) {
				n.Hooks.Unavailable = func(threepio.Endpoint, error) { panic("boom") }
				threepio.NewPublisher(n, temperature, threepio.Optional())
				_ = n.Open(t.Context())
			}},
			{"a hook that hears of what is declared too late", faulty.Driver{}, func(n *threepio.Node) {
				n.Hooks.Unavailable = func(threepio.Endpoint, error) { panic("boom") }
				_ = n.Open(t.Context())
				threepio.NewPublisher(n, temperature)
			}},
			{"closing the transport", faulty.Driver{OnClose: func(func() error) error { panic("boom") }}, func(n *threepio.Node) {
				_ = n.Close()
			}},
		} {
			t.Run(c.name, func(t *testing.T) {
				x := require.New(t)
				n := newFaulty(t, c.fault)
				x.PanicsWithValue("boom", func() { c.panicks(n) })
				x.NoError(n.Close())
			})
		}
	})
	t.Run("a node that was never opened closes", func(t *testing.T) {
		n, _ := newPair(t)
		threepio.NewState(n, temperature, time.Second)
		threepio.Handle(n, setValve, set)
		require.NoError(t, n.Close())
	})
}

// A program can run for months, so nothing may be left of what it does over and over.
func TestNode_LeavesNothingBehind(t *testing.T) {
	type key struct{}
	x := require.New(t)
	var brought []weak.Pointer[[128]int]
	// bringing returns ctx with something in it of which it shows when nobody has it any more.
	bringing := func(ctx context.Context) context.Context {
		v := new([128]int)
		brought = append(brought, weak.Make(v))
		return context.WithValue(ctx, key{}, v)
	}
	net := memory.NewNetwork(driver.JSON)
	a := newNode(t, net.Driver())
	b := newNode(t, faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, req driver.Message, answer driver.Answer) {
		h.Handle(bringing(ctx), req, answer)
	})}.On(net.Driver()))
	p := threepio.NewPublisher(a, temperature)
	c := threepio.NewClient(a, setValve, time.Hour)
	threepio.Handle(b, setValve, set)

	x.NoError(a.Open(bringing(t.Context())))
	open(t, b)
	x.NoError(p.Send(bringing(t.Context()), &reading{21}))
	_, err := c.Call(bringing(t.Context()), &valveRequest{30})
	x.NoError(err)
	x.Len(brought, 4)
	for i, v := range brought {
		x.Eventually(func() bool {
			runtime.GC()
			return v.Value() == nil
		}, 10*time.Second, time.Millisecond, "what was brought for opening, a message, a call or a request: %d", i)
	}
}

func TestNode_OnePerPeer(t *testing.T) {
	// One program deals with many, each over a node of its own.
	houses := []string{"house/1", "house/2", "house/3"}

	t.Run("one that hangs holds up nobody else's, and closes by itself", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			screen := map[string]*threepio.Node{}
			valve := map[string]*threepio.Client[valveRequest, valveResponse]{}
			for i, house := range houses {
				a, b := newPair(t)
				threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
					if i == 1 { // it hangs
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return set(ctx, req)
				})
				screen[house] = a
				valve[house] = threepio.NewClient(a, setValve, time.Hour)
				open(t, a, b)
			}

			hung := make(chan error, 1)
			go func() {
				_, err := valve["house/2"].Call(t.Context(), &valveRequest{1})
				hung <- err
			}()
			synctest.Wait()
			for _, house := range []string{"house/1", "house/3"} {
				res, err := valve[house].Call(t.Context(), &valveRequest{7})
				x.NoError(err)
				x.Equal(&valveResponse{7}, res)
			}

			x.NoError(screen["house/2"].Close())
			x.ErrorIs(<-hung, threepio.ErrClosed)
			_, err := valve["house/1"].Call(t.Context(), &valveRequest{7})
			x.NoError(err, "the others live on")
		})
	})
	t.Run("the same endpoints are named for each where they share a transport", func(t *testing.T) {
		x := require.New(t)
		screen, other := newPair(t)
		var sends []*threepio.Publisher[reading]
		for _, house := range houses {
			sends = append(sends, threepio.NewPublisher(other, temperature.Under(house)))
		}
		of2 := threepio.NewState(screen, temperature.Under("house/2"), time.Second)
		all := threepio.NewStream(screen, temperature.Under("house/{id}"))
		open(t, screen, other)
		s, err := all.Subscribe(len(houses))
		x.NoError(err)

		for i, p := range sends {
			send(t, p, reading{i + 1})
		}
		v, _ := of2.Get()
		x.Equal(&reading{2}, v)
		for i, house := range houses {
			m := <-s.C
			x.Equal(house+"/greenhouse/temperature", m.Name)
			x.Equal(&reading{i + 1}, m.Value)
		}
	})
}
