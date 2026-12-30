package threepio_test

import (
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

func TestStream_Subscribe(t *testing.T) {
	t.Run("the topic is received while somebody reads it", func(t *testing.T) {
		x := require.New(t)
		var life log
		n := newFaulty(t, faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
			return func(s driver.Sink) (func() error, error) {
				life.add(threepio.Endpoint{}, errors.New("start"))
				stop, err := next(s)
				return func() error {
					life.add(threepio.Endpoint{}, errors.New("stop"))
					return stop()
				}, err
			}
		}})
		s := threepio.NewStream(n, temperature)
		open(t, n)
		x.Empty(life.all(), "nobody reads it")

		first, err := s.Subscribe(1)
		x.NoError(err)
		second, err := s.Subscribe(1)
		x.NoError(err)
		x.Equal([]string{"start"}, life.all(), "one is enough for both")

		x.NoError(first.Close())
		x.NoError(first.Close(), "closing again does nothing")
		x.Equal([]string{"start"}, life.all(), "the other one still reads it")
		x.NoError(second.Close())
		x.Equal([]string{"start", "stop"}, life.all())

		_, err = s.Subscribe(1)
		x.NoError(err)
		x.Equal([]string{"start", "stop", "start"}, life.all())
	})
	t.Run("a reader that falls behind loses the oldest, and nobody else does", func(t *testing.T) {
		x := require.New(t)
		a, b := newPair(t)
		p := threepio.NewPublisher(a, temperature)
		s := threepio.NewStream(b, temperature)
		open(t, a, b)
		slow, err := s.Subscribe(0) // one at least
		x.NoError(err)
		fast, err := s.Subscribe(3)
		x.NoError(err)

		for i := range 3 {
			send(t, p, reading{i})
		}
		x.Equal([]reading{{2}}, queued(slow))
		x.EqualValues(2, slow.Dropped())
		x.Equal([]reading{{0}, {1}, {2}}, queued(fast))
		x.Zero(fast.Dropped())
	})
	t.Run("on a retained topic the last message comes first", func(t *testing.T) {
		x := require.New(t)
		a, b := newPair(t)
		of1 := threepio.NewPublisher(a, door.Under("house/1"))
		of2 := threepio.NewPublisher(a, door.Under("house/2"))
		s := threepio.NewStream(b, door.Under("house/{id}"))
		open(t, a, b)
		send(t, of1, position{Open: false})
		send(t, of2, position{Open: false})

		first, err := s.Subscribe(8)
		x.NoError(err)
		x.Len(queued(first), 2, "that of every topic, from the transport")

		send(t, of1, position{Open: true})
		second, err := s.Subscribe(8)
		x.NoError(err)
		m := <-second.C
		x.Equal("house/2/greenhouse/door", m.Name, "the one that has not changed since")
		x.Equal(&position{Open: false}, m.Value)
		m = <-second.C
		x.Equal("house/1/greenhouse/door", m.Name)
		x.Equal(&position{Open: true}, m.Value)
	})
	t.Run("unless it was deleted on the transport", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b := newNode(t, net.Driver()), newNode(t, net.Driver())
		of1 := threepio.NewPublisher(a, door.Under("house/1"))
		of2 := threepio.NewPublisher(a, door.Under("house/2"))
		s := threepio.NewStream(b, door.Under("house/{id}"))
		open(t, a, b)
		send(t, of1, position{Open: true})
		send(t, of2, position{Open: false})
		early, err := s.Subscribe(8)
		x.NoError(err)
		x.Len(queued(early), 2)

		net.Delete("house/1/greenhouse/door")
		x.Empty(queued(early), "there is no message that says so")
		late, err := s.Subscribe(8)
		x.NoError(err)
		x.Equal([]position{{Open: false}}, queued(late), "that of the other topic is still there")

		send(t, of1, position{Open: true})
		x.Equal([]position{{Open: true}}, queued(early))
		x.Equal([]position{{Open: true}}, queued(late))
	})
	t.Run("what was kept is forgotten while nobody reads", func(t *testing.T) {
		x := require.New(t)
		a, b := newPair(t)
		p := threepio.NewPublisher(a, door)
		s := threepio.NewStream(b, door)
		open(t, a, b)
		sub, err := s.Subscribe(1)
		x.NoError(err)
		send(t, p, position{Open: false})
		x.NoError(sub.Close())
		send(t, p, position{Open: true})

		sub, err = s.Subscribe(2)
		x.NoError(err)
		x.Equal([]position{{Open: true}}, queued(sub), "and not the one from before")
	})
	t.Run("a transport that cannot start may the next time", func(t *testing.T) {
		x := require.New(t)
		fault, received := errFault, false
		n := newFaulty(t, faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
			return func(s driver.Sink) (func() error, error) {
				if fault != nil {
					return nil, fault
				}
				stop, err := next(s)
				received = true
				return func() error {
					received = false
					return stop()
				}, err
			}
		}})
		s := threepio.NewStream(n, temperature)
		open(t, n)

		_, err := s.Subscribe(1)
		x.ErrorIs(err, errFault)
		x.EqualError(err, `threepio: subscribe "greenhouse/temperature": fault`)
		x.NoError(s.Err(), "it is not given up")

		fault = nil
		sub, err := s.Subscribe(1)
		x.NoError(err)
		x.True(received)
		x.NoError(sub.Close())
		x.False(received, "whoever could not subscribe is not still reading it")
	})
	for name, fault := range map[string]func() error{
		"what arrived before it could not is not kept for that": func() error { return errFault },
		"nor is it if a decoder has panicked":                   func() error { panic("boom") },
	} {
		t.Run(name, func(t *testing.T) {
			x := require.New(t)
			failing, received := true, false
			n := newFaulty(t, faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
				return func(s driver.Sink) (func() error, error) {
					if failing {
						s.Deliver(driver.Encoded{Topic: door.Name, Data: []byte(`{"Open":true}`), Codec: driver.JSON})
						return nil, fault()
					}
					stop, err := next(s)
					received = true
					return func() error {
						received = false
						return stop()
					}, err
				}
			}})
			s := threepio.NewStream(n, door)
			open(t, n)
			func() {
				defer func() { _ = recover() }()
				_, err := s.Subscribe(1)
				x.ErrorIs(err, errFault)
			}()

			failing = false
			sub, err := s.Subscribe(1)
			x.NoError(err)
			x.Empty(queued(sub), "the door may have closed since")
			x.NoError(sub.Close())
			x.False(received, "whoever could not subscribe is not still reading it")
		})
	}
	t.Run("the last to leave hears that stopping went wrong", func(t *testing.T) {
		x := require.New(t)
		n := newFaulty(t, faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
			return func(s driver.Sink) (func() error, error) {
				stop, err := next(s)
				return func() error { return errors.Join(stop(), errFault) }, err
			}
		}})
		s := threepio.NewStream(n, temperature)
		open(t, n)
		first, err := s.Subscribe(1)
		x.NoError(err)
		second, err := s.Subscribe(1)
		x.NoError(err)

		x.NoError(first.Close())
		x.ErrorIs(second.Close(), errFault)
	})
	t.Run("a subscription ends with the node, after what is queued", func(t *testing.T) {
		x := require.New(t)
		a, b := newPair(t)
		p := threepio.NewPublisher(a, temperature)
		s := threepio.NewStream(b, temperature)
		open(t, a, b)
		sub, err := s.Subscribe(2)
		x.NoError(err)
		send(t, p, reading{21})
		x.NoError(b.Close())

		m, ok := <-sub.C
		x.True(ok)
		x.Equal(&reading{21}, m.Value)
		_, ok = <-sub.C
		x.False(ok)
		x.NoError(sub.Close())
	})
}

func TestEvery(t *testing.T) {
	t.Run("the driver is told", func(t *testing.T) {
		for asked, got := range map[time.Duration]time.Duration{
			0:            0,
			time.Second:  time.Second,
			-time.Second: 0,
		} {
			d := &readings{Driver: memory.NewNetwork(driver.JSON).Driver()}
			threepio.NewStream(newNode(t, d), temperature, threepio.Every(asked))
			require.Equal(t, []driver.Reading{{Every: got}}, d.asked)
		}
	})

	// later is what a subscription holds when d has passed.
	later := func(sub *threepio.Subscription[reading], d time.Duration) []reading {
		time.Sleep(d)
		synctest.Wait()
		return queued(sub)
	}
	t.Run("a reader gets no more than that, whatever the transport delivers", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			p := threepio.NewPublisher(a, temperature)
			s := threepio.NewState(b, temperature, threepio.NeverStale, threepio.Every(time.Second))
			open(t, a, b)
			send(t, p, reading{-1})
			sub, err := s.Subscribe(100)
			x.NoError(err)

			send(t, p, reading{0})
			x.Equal([]reading{{0}}, queued(sub), "nobody has read the one before")
			for i := range 1000 {
				time.Sleep(10 * time.Millisecond)
				send(t, p, reading{i})
			}
			v, _ := s.Get()
			x.Equal(&reading{999}, v, "whoever asks need not wait")
			x.Len(queued(sub), 10, "one a second")
			x.Equal([]reading{{999}}, later(sub, time.Second), "the last one arrives")
			x.Empty(later(sub, time.Minute))
			x.Zero(sub.Dropped(), "what was left out is not lost")
		})
	})
	t.Run("what is sent just that often does not wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			p := threepio.NewPublisher(a, temperature)
			s := threepio.NewStream(b, temperature, threepio.Every(time.Second))
			open(t, a, b)
			sub, err := s.Subscribe(1)
			x.NoError(err)

			for i, tenths := range []int{0, 9, 12, 9, 10, 8, 11} {
				time.Sleep(time.Duration(tenths) * time.Second / 10)
				send(t, p, reading{i})
				x.Equal([]reading{{i}}, queued(sub))
			}
		})
	})
	t.Run("the topics of a pattern do not hold up each other", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			one := threepio.NewPublisher(a, temperature.Under("house/1"))
			other := threepio.NewPublisher(a, temperature.Under("house/2"))
			s := threepio.NewStream(b, temperature.Under("house/{id}"), threepio.Every(time.Second))
			open(t, a, b)
			sub, err := s.Subscribe(10)
			x.NoError(err)

			send(t, one, reading{1})
			send(t, other, reading{2})
			x.Equal([]reading{{1}, {2}}, queued(sub))
		})
	})
	t.Run("whoever subscribes meanwhile hears nothing old", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			p := threepio.NewPublisher(a, temperature)
			s := threepio.NewState(b, temperature, time.Minute, threepio.Every(time.Second))
			open(t, a, b)
			early, err := s.Subscribe(10)
			x.NoError(err)
			send(t, p, reading{1})
			send(t, p, reading{2})

			late, err := s.Subscribe(10)
			x.NoError(err)
			x.Equal([]reading{{1}, {2}}, later(early, time.Second))
			x.Empty(queued(late))
		})
	})
	t.Run("nor the last message of a retained topic twice", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			p := threepio.NewPublisher(a, door)
			s := threepio.NewStream(b, door, threepio.Every(time.Second))
			open(t, a, b)
			_, err := s.Subscribe(10)
			x.NoError(err)
			send(t, p, position{Open: false})
			send(t, p, position{Open: true})

			late, err := s.Subscribe(10)
			x.NoError(err)
			time.Sleep(time.Second)
			synctest.Wait()
			x.Equal([]position{{Open: true}}, queued(late))
		})
	})
	t.Run("even if that of another topic has been deleted since", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			net := memory.NewNetwork(driver.JSON)
			a, b := newNode(t, net.Driver()), newNode(t, net.Driver())
			of1 := threepio.NewPublisher(a, door.Under("house/1"))
			of2 := threepio.NewPublisher(a, door.Under("house/2"))
			s := threepio.NewStream(b, door.Under("house/{id}"), threepio.Every(time.Second))
			open(t, a, b)
			_, err := s.Subscribe(10)
			x.NoError(err)
			send(t, of1, position{Open: true})
			send(t, of1, position{Open: false}) // which waits
			send(t, of2, position{Open: true})
			net.Delete("house/2/greenhouse/door")

			late, err := s.Subscribe(10)
			x.NoError(err)
			time.Sleep(time.Second)
			synctest.Wait()
			x.Equal([]position{{Open: false}}, queued(late))
		})
	})
	t.Run("what waits is not handed out once it has been deleted", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			net := memory.NewNetwork(driver.JSON)
			a, b := newNode(t, net.Driver()), newNode(t, net.Driver())
			p := threepio.NewPublisher(a, door)
			s := threepio.NewStream(b, door, threepio.Every(time.Second))
			open(t, a, b)
			sub, err := s.Subscribe(10)
			x.NoError(err)
			send(t, p, position{Open: true})
			send(t, p, position{Open: false})
			net.Delete(door.Name)
			x.Equal([]position{{Open: true}}, queued(sub))

			// The next one waits for its turn as if there had been none in between.
			after := func(d time.Duration) []position {
				time.Sleep(d)
				synctest.Wait()
				return queued(sub)
			}
			send(t, p, position{Open: true})
			x.Empty(after(499 * time.Millisecond))
			x.Equal([]position{{Open: true}}, after(time.Millisecond))
			send(t, p, position{Open: false})
			net.Delete(door.Name)
			x.Empty(after(time.Minute))
		})
	})
	t.Run("what waits is not lost because somebody else has left", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			p := threepio.NewPublisher(a, temperature)
			s := threepio.NewStream(b, temperature, threepio.Every(time.Second))
			open(t, a, b)
			stays, err := s.Subscribe(10)
			x.NoError(err)
			leaves, err := s.Subscribe(10)
			x.NoError(err)
			send(t, p, reading{1})
			send(t, p, reading{2})
			x.NoError(leaves.Close())
			x.Equal([]reading{{1}, {2}}, later(stays, time.Second))
		})
	})
	t.Run("what waits is forgotten when nobody reads any more", func(t *testing.T) {
		type subscribe = func(buffer int) (*threepio.Subscription[reading], error)
		for name, declare := range map[string]func(n *threepio.Node) subscribe{
			"a stream": func(n *threepio.Node) subscribe {
				return threepio.NewStream(n, temperature, threepio.Every(time.Second)).Subscribe
			},
			"a state, which goes on without": func(n *threepio.Node) subscribe {
				return threepio.NewState(n, temperature, time.Minute, threepio.Every(time.Second)).Subscribe
			},
		} {
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					x := require.New(t)
					a, b := newPair(t)
					p := threepio.NewPublisher(a, temperature)
					subscribe := declare(b)
					open(t, a, b)
					sub, err := subscribe(10)
					x.NoError(err)
					send(t, p, reading{1})
					send(t, p, reading{2})
					x.NoError(sub.Close())

					sub, err = subscribe(10)
					x.NoError(err)
					send(t, p, reading{3})
					x.Equal([]reading{{3}}, queued(sub), "nobody has read one just now")
					x.Empty(later(sub, time.Minute))
				})
			})
		}
	})
	t.Run("its turn may come just as the node closes", func(t *testing.T) {
		for range 20 { // the race detector watches what the two share
			synctest.Test(t, func(t *testing.T) {
				x := require.New(t)
				a, b := newPair(t)
				p := threepio.NewPublisher(a, temperature)
				s := threepio.NewStream(b, temperature, threepio.Every(time.Second))
				open(t, a, b)
				sub, err := s.Subscribe(10)
				x.NoError(err)
				send(t, p, reading{1})
				send(t, p, reading{2})
				time.Sleep(time.Second / 2) // which is when it comes
				x.NoError(b.Close())
				x.Subset([]reading{{1}, {2}}, queued(sub))
			})
		}
	})
	t.Run("what waits is let go of when the node closes", func(t *testing.T) {
		x := require.New(t)
		waiting := func() weak.Pointer[[128]int] {
			a, b := newPair(t)
			large := threepio.Topic[[128]int]{Name: "greenhouse/image"}
			p := threepio.NewPublisher(a, large)
			s := threepio.NewState(b, large, time.Minute, threepio.Every(time.Hour))
			open(t, a, b)
			sub, err := s.Subscribe(1)
			x.NoError(err)
			send(t, p, [128]int{1})
			send(t, p, [128]int{2})
			x.Len(queued(sub), 1)
			v, ok := s.Get()
			x.True(ok)
			x.NoError(b.Close())
			return weak.Make(v)
		}()
		runtime.GC()
		x.Nil(waiting.Value(), "and not an hour later")
	})
}

// readings is a driver that notes what the program needs of its topics.
type readings struct {
	driver.Driver
	asked []driver.Reading
}

func (d *readings) DeclareSubscriber(ep driver.Endpoint, r driver.Reading) (driver.Receive, error) {
	d.asked = append(d.asked, r)
	return driver.DeclareSubscriber(d.Driver, ep, r)
}

func TestHooks(t *testing.T) {
	const (
		failing = `threepio: subscribe "greenhouse/temperature": fault`
		again   = "greenhouse/temperature works again"
	)
	t.Run("what goes on failing is said once, and that it works again too", func(t *testing.T) {
		x := require.New(t)
		var said log
		a, b := newPair(t)
		b.Hooks = said.trouble()
		// The other side means something else by it.
		wrong := threepio.NewPublisher(a, threepio.Topic[[]string]{Name: temperature.Name})
		right := threepio.NewPublisher(a, temperature)
		s := threepio.NewState(b, temperature, time.Minute)
		open(t, a, b)

		send(t, wrong, []string{"warm"})
		send(t, wrong, []string{"warm"})
		x.Len(said.all(), 1)
		undecoded := said.all()[0]
		x.Contains(undecoded, `threepio: subscribe "greenhouse/temperature": decode the message: json: cannot unmarshal array`)
		_, ok := s.Get()
		x.False(ok, "it is not a message")

		send(t, right, reading{21})
		send(t, right, reading{21})
		send(t, wrong, []string{"warm"})
		x.Equal([]string{undecoded, again, undecoded}, said.all())
		v, _ := s.Get()
		x.Equal(&reading{21}, v, "the last one that made sense")
	})

	// receiving returns publishers of messages that make sense and of ones that do not,
	// and what the driver has to tell the node that receives them.
	type words = []string
	receiving := func(t *testing.T, hooks threepio.Hooks) (right *threepio.Publisher[reading], wrong *threepio.Publisher[words], s driver.Sink) {
		net := memory.NewNetwork(driver.JSON)
		a := newNode(t, net.Driver())
		b := newNode(t, faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
			return func(sink driver.Sink) (func() error, error) {
				s = sink
				return next(sink)
			}
		}}.On(net.Driver()))
		b.Hooks = hooks
		right = threepio.NewPublisher(a, temperature)
		wrong = threepio.NewPublisher(a, threepio.Topic[words]{Name: temperature.Name})
		threepio.NewState(b, temperature, time.Minute)
		open(t, a, b)
		return right, wrong, s
	}
	t.Run("the transport says so too", func(t *testing.T) {
		x := require.New(t)
		var said log
		right, _, s := receiving(t, said.trouble())
		s.Recover()
		x.Empty(said.all(), "nothing was wrong")

		s.Fail(errFault)
		s.Fail(errFault)
		s.Recover()
		s.Recover()
		x.Equal([]string{failing, again}, said.all())

		s.Fail(errFault)
		send(t, right, reading{21})
		x.Equal([]string{failing, again, failing, again}, said.all(), "a message that arrives says as much")
	})
	t.Run("a procedure is told from a topic of the same name", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		n := newNode(t, net.Driver())
		var failing, recovered []threepio.Endpoint
		n.Hooks.Failing = func(ep threepio.Endpoint, _ error) { failing = append(failing, ep) }
		n.Hooks.Recovered = func(ep threepio.Endpoint) { recovered = append(recovered, ep) }
		threepio.NewState(n, threepio.Topic[position]{Name: "valve"}, threepio.NeverStale)
		threepio.Handle(n, threepio.Procedure[valveRequest, valveResponse]{Name: "valve"}, set)
		open(t, n)
		net.Interrupt()()
		both := []threepio.Endpoint{{Name: "valve"}, {Name: "valve", Procedure: true}}
		x.ElementsMatch(both, failing)
		x.ElementsMatch(both, recovered)
	})
	t.Run("it works again when nothing is wrong any more", func(t *testing.T) {
		x := require.New(t)
		var said log
		right, wrong, s := receiving(t, said.trouble())
		send(t, wrong, words{"warm"})
		s.Fail(errFault)
		s.Recover()
		x.Len(said.all(), 1, "what arrives still makes no sense")
		send(t, right, reading{21})
		x.Len(said.all(), 2)
		x.Equal(again, said.all()[1])

		s.Fail(errFault)
		send(t, wrong, words{"warm"})
		x.Equal([]string{failing, again, said.all()[0]}, said.all()[2:], "it arrives, for one thing")
	})
	t.Run("a last message that makes no sense is no trouble any more once it is deleted", func(t *testing.T) {
		x := require.New(t)
		var said log
		net := memory.NewNetwork(driver.JSON)
		a, b := newNode(t, net.Driver()), newNode(t, net.Driver())
		b.Hooks = said.trouble()
		cellar := threepio.NewPublisher(a, threepio.Topic[words]{Name: door.Name, Retained: true})
		north := threepio.NewPublisher(a, threepio.Topic[words]{Name: "house/north/greenhouse/door", Retained: true})
		threepio.NewState(b, door, threepio.NeverStale)
		all := threepio.NewStream(b, door.Under("house/{name}"))
		open(t, a, b)
		_, err := all.Subscribe(1)
		x.NoError(err)

		send(t, cellar, words{"ajar"})
		send(t, north, words{"ajar"})
		x.Len(said.all(), 2)
		net.Delete(door.Name)
		net.Delete("house/north/greenhouse/door")
		x.Equal([]string{"greenhouse/door works again", "house/north/greenhouse/door works again"}, said.all()[2:])
		net.Delete(door.Name)
		x.Len(said.all(), 4, "that something is deleted is no trouble")
	})
	t.Run("a topic that is not retained has no last message to delete", func(t *testing.T) {
		x := require.New(t)
		var said log
		right, _, s := receiving(t, said.trouble())
		s.Deliver(driver.Deleted{Topic: temperature.Name})
		x.Equal([]string{`threepio: subscribe "greenhouse/temperature": decode the message: deleted`}, said.all())
		send(t, right, reading{21})
		x.Equal(again, said.all()[1])
	})
	t.Run("the topics of a pattern do not speak for each other", func(t *testing.T) {
		x := require.New(t)
		var said log
		a, b := newPair(t)
		b.Hooks = said.trouble()
		north := threepio.NewPublisher(a, temperature.Under("house/north"))
		south := threepio.NewPublisher(a, temperature.Under("house/south"))
		southWrong := threepio.NewPublisher(a, threepio.Topic[words](temperature).Under("house/south"))
		all := threepio.NewStream(b, temperature.Under("house/{name}"))
		open(t, a, b)
		_, err := all.Subscribe(1)
		x.NoError(err)

		for range 3 {
			send(t, southWrong, words{"warm"})
			send(t, north, reading{21})
		}
		x.Len(said.all(), 1)
		x.Contains(said.all()[0], `threepio: subscribe "house/south/greenhouse/temperature": decode the message: json: cannot`)

		send(t, south, reading{21})
		send(t, south, reading{21})
		x.Equal([]string{"house/south/greenhouse/temperature works again"}, said.all()[1:])
	})
	t.Run("nor does a topic of one work again because nobody reads it for a while", func(t *testing.T) {
		x := require.New(t)
		var said log
		a, b := newPair(t)
		b.Hooks = said.trouble()
		south := threepio.NewPublisher(a, temperature.Under("house/south"))
		southWrong := threepio.NewPublisher(a, threepio.Topic[words](temperature).Under("house/south"))
		all := threepio.NewStream(b, temperature.Under("house/{name}"))
		open(t, a, b)
		for range 2 {
			sub, err := all.Subscribe(1)
			x.NoError(err)
			send(t, southWrong, words{"warm"})
			x.NoError(sub.Close())
		}
		x.Len(said.all(), 1, "it has been said")
		_, err := all.Subscribe(1)
		x.NoError(err)
		send(t, south, reading{21})
		x.Equal([]string{"house/south/greenhouse/temperature works again"}, said.all()[1:])
	})
	t.Run("a node that closes says neither", func(t *testing.T) {
		x := require.New(t)
		var said log
		n := newFaulty(t, faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
			return func(s driver.Sink) (func() error, error) {
				stop, err := next(s)
				s.Fail(errFault)
				return func() error {
					s.Recover()
					s.Fail(errFault)
					return stop()
				}, err
			}
		}})
		n.Hooks = said.trouble()
		threepio.NewState(n, temperature, time.Minute)
		open(t, n)
		x.NoError(n.Close())
		x.Equal([]string{failing}, said.all())
	})
	t.Run("nobody has to listen", func(t *testing.T) {
		right, wrong, _ := receiving(t, threepio.Hooks{})
		send(t, wrong, words{"warm"})
		send(t, right, reading{21})
	})
}

func TestSubscription_InOrder(t *testing.T) {
	// Messages arrive within one step of the clock, and are told apart.
	synctest.Test(t, func(t *testing.T) {
		x := require.New(t)
		a, b := newPair(t)
		p := threepio.NewPublisher(a, temperature)
		s := threepio.NewStream(b, temperature)
		open(t, a, b)
		sub, err := s.Subscribe(10)
		x.NoError(err)
		for i := range 10 {
			send(t, p, reading{i})
		}

		var last time.Time
		for i := range 10 {
			m := <-sub.C
			x.Equal(i, m.Value.Celsius)
			x.True(m.At.After(last))
			last = m.At
		}
	})
}
