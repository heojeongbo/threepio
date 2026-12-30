package threepio_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/internal/faulty"
	"github.com/heojeongbo/threepio/memory"
)

func TestState_Get(t *testing.T) {
	t.Run("it is the newest message, until that is too old", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			p := threepio.NewPublisher(a, temperature)
			s := threepio.NewState(b, temperature, 2*time.Second)
			open(t, a, b)

			_, ok := s.Get()
			x.False(ok, "nothing has arrived")
			_, ok = s.Last()
			x.False(ok, "nothing has arrived")
			x.NoError(s.Err(), "which is not an error")

			send(t, p, reading{20})
			send(t, p, reading{21})
			v, ok := s.Get()
			x.True(ok)
			x.Equal(&reading{21}, v)

			newest, _ := s.Last()
			time.Sleep(time.Until(newest.At.Add(2 * time.Second)))
			_, ok = s.Get()
			x.True(ok, "it is exactly as old as it may be")

			time.Sleep(time.Millisecond)
			_, ok = s.Get()
			x.False(ok)
			m, ok := s.Last()
			x.True(ok, "somebody else may think otherwise")
			x.Equal(&reading{21}, m.Value)
			x.Equal(temperature.Name, m.Name)

			send(t, p, reading{22})
			v, ok = s.Get()
			x.True(ok, "it is back")
			x.Equal(&reading{22}, v)
		})
	})
	t.Run("what is published on change stands until the next change", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			p := threepio.NewPublisher(a, door)
			s := threepio.NewState(b, door, threepio.NeverStale)
			open(t, a)
			send(t, p, position{Open: true})
			open(t, b)

			time.Sleep(1000 * time.Hour)
			v, ok := s.Get()
			x.True(ok)
			x.Equal(&position{Open: true}, v)
		})
	})
	t.Run("a last message that was deleted on the transport is not its state any more", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			net := memory.NewNetwork(driver.JSON)
			a, b := newNode(t, net.Driver()), newNode(t, net.Driver())
			p := threepio.NewPublisher(a, door)
			s := threepio.NewState(b, door, threepio.NeverStale)
			open(t, a, b)
			send(t, p, position{Open: true})
			before, ok := s.Last()
			x.True(ok)

			net.Delete(door.Name)
			_, ok = s.Get()
			x.False(ok)
			_, ok = s.Last()
			x.False(ok)
			x.NoError(s.Err(), "which is not an error")

			next := make(chan threepio.Message[position])
			go func() {
				m, _ := s.Wait(t.Context(), time.Time{})
				next <- m
			}()
			synctest.Wait() // it waits: there is none to take
			send(t, p, position{Open: false})
			m := <-next
			x.Equal(&position{Open: false}, m.Value)
			x.True(m.At.After(before.At), "whoever has read the one before can tell, although no time has passed")
			v, ok := s.Get()
			x.True(ok)
			x.Equal(&position{Open: false}, v)
		})
	})
	t.Run("what arrived before the topic could not be received is not its state", func(t *testing.T) {
		x := require.New(t)
		n := newFaulty(t, faulty.Driver{OnReceive: func(driver.Receive) driver.Receive {
			return func(s driver.Sink) (func() error, error) {
				s.Deliver(driver.Encoded{Topic: door.Name, Data: []byte(`{"Open":true}`), Codec: driver.JSON})
				return nil, errFault
			}
		}})
		s := threepio.NewState(n, door, threepio.NeverStale, threepio.Optional())
		open(t, n)
		x.ErrorIs(s.Err(), errFault)
		_, ok := s.Get()
		x.False(ok)
		x.NoError(n.Close())
		_, ok = s.Last()
		x.False(ok)
	})
	t.Run("a message has arrived when it did, and not once the program has heard of it", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			var sink driver.Sink
			n := newFaulty(t, faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
				return func(s driver.Sink) (func() error, error) {
					sink = s
					return next(s)
				}
			}})
			n.Hooks.Recovered = func(threepio.Endpoint) { time.Sleep(time.Second) }
			s := threepio.NewState(n, temperature, time.Minute)
			open(t, n)

			sink.Fail(errFault)
			came := time.Now()
			sink.Deliver(driver.Encoded{Topic: temperature.Name, Data: []byte(`{}`), Codec: driver.JSON})
			m, ok := s.Last()
			x.True(ok)
			x.Equal(came, m.At)
		})
	})
	t.Run("a node that is closed has no idea", func(t *testing.T) {
		x := require.New(t)
		a, b := newPair(t)
		p := threepio.NewPublisher(a, temperature)
		s := threepio.NewState(b, temperature, threepio.NeverStale)
		open(t, a, b)
		send(t, p, reading{21})
		x.NoError(b.Close())

		_, ok := s.Get()
		x.False(ok)
	})
}

func TestState_Wait(t *testing.T) {
	t.Run("it reads back a change, not what was there before", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			p := threepio.NewPublisher(a, door)
			s := threepio.NewState(b, door, threepio.NeverStale)
			open(t, a, b)
			send(t, p, position{Open: false})

			before, err := s.Wait(t.Context(), time.Time{})
			x.NoError(err)
			x.Equal(&position{Open: false}, before.Value)

			got := make(chan threepio.Message[position])
			for range 2 {
				go func() {
					m, _ := s.Wait(t.Context(), before.At)
					got <- m
				}()
			}
			synctest.Wait() // both wait: what is there does not do
			// No time has passed, and it is the later one all the same.
			send(t, p, position{Open: true})
			for range 2 {
				after := <-got
				x.Equal(&position{Open: true}, after.Value)
				x.True(after.At.After(before.At))
			}
		})
	})
	t.Run("a zero time waits for the first message", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			a, b := newPair(t)
			p := threepio.NewPublisher(a, temperature)
			s := threepio.NewState(b, temperature, time.Second)
			open(t, a, b)
			go func() {
				time.Sleep(time.Minute)
				_ = p.Send(t.Context(), &reading{21})
			}()

			m, err := s.Wait(t.Context(), time.Time{})
			x.NoError(err)
			x.Equal(&reading{21}, m.Value)
		})
	})
	t.Run("it ends with ctx, and says why", func(t *testing.T) {
		x := require.New(t)
		_, b := newPair(t)
		s := threepio.NewState(b, temperature, time.Second)
		open(t, b)

		why := errors.New("the window was closed")
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(why)
		_, err := s.Wait(ctx, time.Time{})
		x.ErrorIs(err, why)
		x.EqualError(err, `threepio: subscribe "greenhouse/temperature": the window was closed`)
	})
	t.Run("it ends with the node", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			_, b := newPair(t)
			s := threepio.NewState(b, temperature, time.Second)
			open(t, b)
			ended := make(chan error)
			go func() {
				_, err := s.Wait(t.Context(), time.Time{})
				ended <- err
			}()
			synctest.Wait()

			x.NoError(b.Close())
			x.ErrorIs(<-ended, threepio.ErrClosed)
		})
	})
}

func TestState_Subscribe(t *testing.T) {
	// If a message were handed over first, the older one would be there for some
	// nanoseconds more. It takes a reader that does not sleep, and a good many
	// messages, to see that.
	t.Run("whoever has received a message finds nothing older", func(t *testing.T) {
		const last = 20_000
		x := require.New(t)
		a, b := newPair(t)
		p := threepio.NewPublisher(a, temperature)
		s := threepio.NewState(b, temperature, threepio.NeverStale)
		open(t, a, b)
		sub, err := s.Subscribe(1)
		x.NoError(err)
		go func() {
			for i := range last + 1 {
				_ = p.Send(t.Context(), &reading{i})
			}
		}()

		for got := -1; got < last; {
			select {
			case m := <-sub.C:
				got = m.Value.Celsius
			default:
				continue
			}
			if v, ok := s.Get(); !ok || v.Celsius < got {
				t.Fatalf("it has received %d, and finds %v", got, v)
			}
		}
	})
	t.Run("the state goes on when the last reader has left", func(t *testing.T) {
		x := require.New(t)
		a, b := newPair(t)
		p := threepio.NewPublisher(a, temperature)
		s := threepio.NewState(b, temperature, threepio.NeverStale)
		open(t, a, b)
		sub, err := s.Subscribe(1)
		x.NoError(err)
		x.NoError(sub.Close())

		send(t, p, reading{21})
		v, ok := s.Get()
		x.True(ok)
		x.Equal(&reading{21}, v)
	})
}
