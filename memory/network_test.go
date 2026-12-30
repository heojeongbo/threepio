package memory_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/memory"
)

var (
	Temperature = threepio.Topic[reading]{Name: "greenhouse/temperature", Type: "reading"}
	DoorState   = threepio.Topic[door]{Name: "greenhouse/door", Type: "door", Retained: true}
	SetValve    = threepio.Procedure[request, response]{Name: "greenhouse/valve/set", Type: "valve"}
	SetHeater   = threepio.Procedure[request, response]{Name: "greenhouse/heater/set", Type: "heater"}
)

type door struct{ Open bool }

// slow is a codec during which something else happens. Each of the two may be nil.
type slow struct {
	driver.Codec
	encoding, decoding func(v any)
}

func (c slow) Marshal(v any) ([]byte, error) {
	if c.encoding != nil {
		c.encoding(v)
	}
	return c.Codec.Marshal(v)
}

func (c slow) Unmarshal(data []byte, v any) error {
	if c.decoding != nil {
		c.decoding(v)
	}
	return c.Codec.Unmarshal(data, v)
}

// keeps is a codec that holds on to what it decodes, which is not its to keep.
type keeps struct {
	driver.Codec
	data *[][]byte
}

func (k keeps) Unmarshal(data []byte, v any) error {
	*k.data = append(*k.data, data)
	return k.Codec.Unmarshal(data, v)
}

// serves is a handler as a driver knows it, and notes what that tells it.
type serves struct {
	handle func(ctx context.Context, answer driver.Answer)
	told   []string
}

func (s *serves) Handle(ctx context.Context, _ driver.Message, answer driver.Answer) {
	s.handle(ctx, answer)
}
func (s *serves) Fail(error) { s.told = append(s.told, "fails") }
func (s *serves) Recover()   { s.told = append(s.told, "works") }

// both is a context that ends once the answer to a request has come. It has whoever begins to wait for one of
// the two find both.
type both struct {
	context.Context
	came <-chan struct{}
	left bool // it was asked the last time before the request leaves
}

func (b *both) Err() error {
	b.left = true
	select {
	case <-b.came:
		return context.Canceled
	default:
		return nil
	}
}

func (b *both) Done() <-chan struct{} {
	if b.left {
		<-b.came
	}
	return b.came
}

// refused is a message that cannot be encoded, because of what became of another request.
type refused struct{}

func (refused) MarshalJSON() ([]byte, error) { return nil, driver.ErrRefused }

func double(_ context.Context, req *request) (*response, error) {
	return &response{Percent: req.Percent * 2}, nil
}

func TestNetwork_Declare(t *testing.T) {
	t.Run("two programs that mean different things by one name are found out", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer a.Close()
		defer b.Close()

		threepio.NewPublisher(a, Temperature)
		retained := Temperature
		retained.Retained = true
		x.ErrorContains(threepio.NewPublisher(b, retained).Err(), "another program declares it as")
		x.ErrorContains(threepio.NewStream(b, retained).Err(), "another program declares it as")

		threepio.NewClient(a, SetValve, 1)
		other := SetValve
		other.Type = "another"
		x.ErrorContains(threepio.NewClient(b, other, 1).Err(), "another program declares it as")
		threepio.Handle(b, other, double)
		x.ErrorContains(b.Open(t.Context()), `serve "greenhouse/valve/set": another program declares it as`)
	})
	t.Run("a name goes on standing for what it did when whoever declared it has left", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer b.Close()
		threepio.NewPublisher(a, DoorState)
		x.NoError(a.Close())
		plain := DoorState
		plain.Retained = false
		x.ErrorContains(threepio.NewStream(b, plain).Err(), "another program declares it as")
		x.NoError(threepio.NewStream(b, DoorState).Err())
	})
	t.Run("a pattern is no name, so each program may read it as it likes", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer a.Close()
		defer b.Close()
		p := threepio.NewPublisher(a, DoorState)
		doors := threepio.Topic[door]{Name: "greenhouse/{which}"}
		now := threepio.NewStream(a, doors)
		doors.Retained = true
		last := threepio.NewStream(b, doors)
		x.NoError(a.Open(t.Context()))
		x.NoError(b.Open(t.Context()))
		x.NoError(p.Send(t.Context(), &door{Open: true}))

		sub, err := now.Subscribe(1)
		x.NoError(err)
		x.Empty(sub.C, "it did not ask for the last message")
		sub, err = last.Subscribe(1)
		x.NoError(err)
		x.Len(sub.C, 1)
	})
	t.Run("a topic and a procedure may share a name", func(t *testing.T) {
		x := require.New(t)
		a := threepio.New(memory.NewNetwork(driver.JSON).Driver())
		defer a.Close()

		x.NoError(threepio.NewPublisher(a, threepio.Topic[reading]{Name: "valve"}).Err())
		x.NoError(threepio.NewClient(a, threepio.Procedure[request, response]{Name: "valve", Type: "valve"}, 1).Err())
	})
	t.Run("one program serves a procedure at a time", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b, c := threepio.New(net.Driver()), threepio.New(net.Driver()), threepio.New(net.Driver())
		defer c.Close()

		threepio.Handle(a, SetValve, double)
		threepio.Handle(b, SetValve, double)
		x.ErrorContains(b.Open(t.Context()), "another program already serves it")

		x.NoError(a.Close())
		threepio.Handle(c, SetValve, double)
		x.NoError(c.Open(t.Context()), "the first one has left")
	})
	t.Run("a program that leaves takes its own procedures along and nobody else's", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		stays, leaves, asks := threepio.New(net.Driver()), threepio.New(net.Driver()), threepio.New(net.Driver())
		defer stays.Close()
		defer asks.Close()
		threepio.Handle(stays, SetValve, double)
		threepio.Handle(leaves, SetHeater, double)
		valve := threepio.NewClient(asks, SetValve, time.Second)
		heater := threepio.NewClient(asks, SetHeater, time.Second)
		for _, n := range []*threepio.Node{stays, leaves, asks} {
			x.NoError(n.Open(t.Context()))
		}
		x.NoError(leaves.Close())

		res, err := valve.Call(t.Context(), &request{Percent: 1})
		x.NoError(err)
		x.Equal(&response{Percent: 2}, res)
		_, err = heater.Call(t.Context(), &request{Percent: 1})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorIs(err, threepio.ErrUnserved)
	})
}

func TestNetwork_Send(t *testing.T) {
	type unsendable struct{ C chan int }

	t.Run("a message that cannot be encoded was not sent", func(t *testing.T) {
		x := require.New(t)
		n := threepio.New(memory.NewNetwork(driver.JSON).Driver())
		defer n.Close()
		p := threepio.NewPublisher(n, threepio.Topic[unsendable]{Name: "x"})
		c := threepio.NewClient(n, threepio.Procedure[unsendable, response]{Name: "x"}, 1e9)
		x.NoError(n.Open(t.Context()))

		err := p.Send(t.Context(), &unsendable{})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorContains(err, "encode the message")

		_, err = c.Call(t.Context(), &unsendable{})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorContains(err, "encode the request")
	})
	t.Run("nor was one that says of another request that it was refused", func(t *testing.T) {
		x := require.New(t)
		d := memory.NewNetwork(driver.JSON).Driver() // on its own: a node knows better than to believe it
		defer d.Close()
		send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "x"})
		x.NoError(err)
		call, err := driver.DeclareCaller(d, driver.Endpoint{Name: "x"})
		x.NoError(err)
		x.NoError(d.Open(t.Context()))

		_, err = call(t.Context(), &refused{})
		for _, err := range []error{send(t.Context(), &refused{}), err} {
			x.ErrorIs(err, driver.ErrNotSent)
			x.NotErrorIs(err, driver.ErrRefused)
		}
	})
	t.Run("what a message or a request refers to is gone once it has been taken", func(t *testing.T) {
		x := require.New(t)
		var kept [][]byte
		net := memory.NewNetwork(keeps{driver.JSON, &kept})
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer a.Close()
		p := threepio.NewPublisher(a, Temperature)
		c := threepio.NewClient(a, SetValve, time.Second)
		threepio.NewState(b, Temperature, time.Second)
		threepio.Handle(b, SetValve, double)
		x.NoError(a.Open(t.Context()))
		x.NoError(b.Open(t.Context()))

		x.NoError(p.Send(t.Context(), &reading{Celsius: 20}))
		_, err := c.Call(t.Context(), &request{Percent: 1})
		x.NoError(err)
		x.NoError(b.Close()) // by then it has been
		x.Len(kept, 3)
		x.Equal(make([]byte, len(`{"Celsius":20}`)), kept[0])
		x.Equal(make([]byte, len(`{"Percent":1}`)), kept[1])
		x.Equal(`{"Percent":2}`, string(kept[2]), "an answer is for whoever asked to keep")
	})
	t.Run("what is given up while it is encoded reaches nobody", func(t *testing.T) {
		x := require.New(t)
		var giveUp context.CancelFunc
		net := memory.NewNetwork(slow{Codec: driver.JSON, encoding: func(any) { giveUp() }})
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer a.Close()
		defer b.Close()
		p := threepio.NewPublisher(a, DoorState)
		c := threepio.NewClient(a, SetValve, time.Second)
		s := threepio.NewState(b, DoorState, threepio.NeverStale)
		handled := 0
		threepio.Handle(b, SetValve, func(ctx context.Context, req *request) (*response, error) {
			handled++
			return double(ctx, req)
		})
		x.NoError(a.Open(t.Context()))
		x.NoError(b.Open(t.Context()))

		ctx, cancel := context.WithCancel(t.Context())
		giveUp = cancel
		err := p.Send(ctx, &door{Open: true})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorIs(err, context.Canceled)
		_, ok := s.Get()
		x.False(ok)

		ctx, cancel = context.WithCancel(t.Context())
		giveUp = cancel
		_, err = c.Call(ctx, &request{Percent: 1})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorIs(err, context.Canceled)
		x.NotErrorIs(err, threepio.ErrNoAnswer)
		x.NoError(b.Close()) // which waits for a handler
		x.Zero(handled)
	})
	t.Run("nor does an answer that is", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			encoding := make(chan struct{})
			net := memory.NewNetwork(slow{Codec: driver.JSON, encoding: func(v any) {
				if _, ok := v.(*response); ok {
					close(encoding)
					time.Sleep(time.Minute) // which a node that closes does not wait for
				}
			}})
			a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
			defer a.Close()
			c := threepio.NewClient(a, SetValve, time.Hour)
			threepio.Handle(b, SetValve, double)
			x.NoError(a.Open(t.Context()))
			x.NoError(b.Open(t.Context()))
			go func() {
				<-encoding
				_ = b.Close()
			}()

			began := time.Now()
			_, err := c.Call(t.Context(), &request{Percent: 1})
			x.ErrorIs(err, threepio.ErrNoAnswer)
			x.Equal(time.Hour, time.Since(began), "nobody tells the caller")
		})
	})
	t.Run("a response that cannot be encoded is a refusal", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer a.Close()
		defer b.Close()
		s := threepio.Procedure[request, unsendable]{Name: "x"}
		c := threepio.NewClient(a, s, 1e9)
		threepio.Handle(b, s, func(context.Context, *request) (*unsendable, error) { return &unsendable{}, nil })
		x.NoError(a.Open(t.Context()))
		x.NoError(b.Open(t.Context()))

		_, err := c.Call(t.Context(), &request{})
		x.ErrorIs(err, threepio.ErrRefused)
	})
}

// A program's own decoder runs then. It is no place to use the network, but nothing
// stands still for good because one does, or because it takes its time.
func TestNetwork_Call(t *testing.T) {
	t.Run("an answer that came first counts, even if whoever asked has gone just then", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b := net.Driver(), net.Driver()
		var came chan struct{}
		x.NoError(driver.DeclareServer(b, driver.Endpoint(SetValve), &serves{handle: func(ctx context.Context, answer driver.Answer) {
			assert.NoError(t, answer(ctx, &response{Percent: 30}, nil))
			close(came)
		}}))
		call, err := driver.DeclareCaller(a, driver.Endpoint(SetValve))
		x.NoError(err)
		x.NoError(a.Open(t.Context()))
		x.NoError(b.Open(t.Context()))
		for range 100 { // since either of the two may be looked at first
			came = make(chan struct{})
			_, err := call(&both{Context: t.Context(), came: came}, &request{Percent: 30})
			x.NoError(err)
		}
		x.NoError(a.Close())
		x.NoError(b.Close())
	})
}

func TestNetwork_WhileAMessageIsDelivered(t *testing.T) {
	t.Run("a call is answered, even to its decoder", func(t *testing.T) {
		x := require.New(t)
		var c *threepio.Client[request, response]
		var err error
		net := memory.NewNetwork(slow{Codec: driver.JSON, decoding: func(v any) {
			if _, ok := v.(*reading); ok {
				_, err = c.Call(t.Context(), &request{Percent: 1})
			}
		}})
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer a.Close()
		defer b.Close()
		p := threepio.NewPublisher(a, Temperature)
		threepio.Handle(a, SetValve, double)
		s := threepio.NewState(b, Temperature, time.Minute)
		c = threepio.NewClient(b, SetValve, time.Minute)
		x.NoError(a.Open(t.Context()))
		x.NoError(b.Open(t.Context()))

		x.NoError(p.Send(t.Context(), &reading{Celsius: 20}))
		x.NoError(err)
		v, _ := s.Get()
		x.Equal(&reading{Celsius: 20}, v)
	})
	t.Run("whoever has to wait for it can give up", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			net := memory.NewNetwork(slow{Codec: driver.JSON, decoding: func(v any) {
				if _, ok := v.(*reading); ok {
					time.Sleep(time.Hour)
				}
			}})
			a, b, later := threepio.New(net.Driver()), threepio.New(net.Driver()), threepio.New(net.Driver())
			defer a.Close()
			defer b.Close()
			p := threepio.NewPublisher(a, Temperature)
			s := threepio.NewState(b, Temperature, threepio.NeverStale)
			x.NoError(a.Open(t.Context()))
			x.NoError(b.Open(t.Context()))
			delivered := make(chan error, 1)
			go func() { delivered <- p.Send(t.Context(), &reading{Celsius: 20}) }()
			synctest.Wait()

			began := time.Now()
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			err := p.Send(ctx, &reading{Celsius: 21})
			x.ErrorIs(err, threepio.ErrNotSent)
			x.ErrorIs(err, context.DeadlineExceeded)
			x.Equal(time.Second, time.Since(began))

			ctx, cancel = context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			x.ErrorIs(later.Open(ctx), context.DeadlineExceeded)
			x.Equal(2*time.Second, time.Since(began))

			x.NoError(<-delivered)
			v, _ := s.Get()
			x.Equal(&reading{Celsius: 20}, v)
		})
	})
}

func TestNetwork_Open(t *testing.T) {
	t.Run("a procedure declared by a program that is not open yet is served by nobody", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer a.Close()
		defer b.Close()
		c := threepio.NewClient(a, SetValve, 1e9)
		threepio.Handle(b, SetValve, double)
		x.NoError(a.Open(t.Context()))

		_, err := c.Call(t.Context(), &request{Percent: 1})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorIs(err, threepio.ErrUnserved)

		x.NoError(b.Open(t.Context()))
		res, err := c.Call(t.Context(), &request{Percent: 1})
		x.NoError(err)
		x.Equal(&response{Percent: 2}, res)
	})
	t.Run("it does not open with a context that has ended", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		d := memory.NewNetwork(driver.JSON).Driver() // on its own: a node looks at it as well
		require.ErrorIs(t, d.Open(ctx), context.Canceled)
		require.NoError(t, d.Close())
	})
}

func TestNetwork_Close(t *testing.T) {
	// serving returns a program that has h serve something, and how another one asks for it.
	serving := func(t *testing.T, net *memory.Network, h driver.Handler) (d driver.Driver, ask func() error) {
		d, other := net.Driver(), net.Driver()
		require.NoError(t, driver.DeclareServer(d, driver.Endpoint{Name: "x"}, h))
		call, err := driver.DeclareCaller(other, driver.Endpoint{Name: "x"})
		require.NoError(t, err)
		require.NoError(t, d.Open(t.Context()))
		require.NoError(t, other.Open(t.Context()))
		t.Cleanup(func() { require.NoError(t, other.Close()) })
		return d, func() error {
			_, err := call(t.Context(), &request{Percent: 1})
			return err
		}
	}
	t.Run("it waits for a handler that has something left to do", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			done := false
			d, ask := serving(t, memory.NewNetwork(driver.JSON), &serves{handle: func(ctx context.Context, answer driver.Answer) {
				_ = answer(ctx, &response{}, nil)
				time.Sleep(time.Second)
				done = true
			}})
			x.NoError(ask())
			x.NoError(d.Close())
			x.True(done)
		})
	})
	t.Run("whoever has left is told nothing any more", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		h := &serves{}
		d, _ := serving(t, net, h)
		net.Interrupt()()
		x.Equal([]string{"fails", "works"}, h.told)
		x.NoError(d.Close())
		net.Interrupt()()
		x.Equal([]string{"fails", "works"}, h.told)
	})
}

// TestNetwork_AllAtOnce has programs come and go that all use one another. The race detector
// watches what they share.
func TestNetwork_AllAtOnce(t *testing.T) {
	net := memory.NewNetwork(driver.JSON)
	valve := func(i int) threepio.Procedure[request, response] {
		return threepio.Procedure[request, response]{Name: fmt.Sprint("greenhouse/valve/", i), Type: "valve"}
	}
	const programs = 4
	live := func(i int) {
		x := assert.New(t)
		n := threepio.New(net.Driver())
		threepio.Handle(n, valve(i), double)
		c := threepio.NewClient(n, valve((i+1)%programs), time.Minute)
		p := threepio.NewPublisher(n, Temperature)
		s := threepio.NewState(n, Temperature, time.Minute)
		x.NoError(n.Open(t.Context()))
		x.NoError(p.Send(t.Context(), &reading{Celsius: 20}))
		_, ok := s.Get()
		x.True(ok)
		if _, err := c.Call(t.Context(), &request{Percent: 1}); !errors.Is(err, threepio.ErrRefused) {
			x.True(err == nil || errors.Is(err, threepio.ErrNotSent), "%v", err) // it is not there just now
		}
		x.NoError(n.Close())
	}
	var living sync.WaitGroup
	for i := range programs {
		living.Go(func() {
			for range 50 {
				live(i)
			}
		})
	}
	living.Wait()
}

func TestNetwork_Delete(t *testing.T) {
	x := require.New(t)
	net := memory.NewNetwork(driver.JSON)
	a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
	defer a.Close()
	defer b.Close()
	failing := 0
	b.Hooks.Failing = func(threepio.Endpoint, error) { failing++ }
	p := threepio.NewPublisher(a, DoorState)
	s := threepio.NewState(b, DoorState, threepio.NeverStale)
	other := threepio.NewState(b, threepio.Topic[door]{Name: "cellar/door", Retained: true}, threepio.NeverStale)
	moving := threepio.NewStream(b, threepio.Topic[door]{Name: "{where}/door"}) // whatever is kept
	x.NoError(a.Open(t.Context()))
	x.NoError(b.Open(t.Context()))
	sub, err := moving.Subscribe(2)
	x.NoError(err)
	x.NoError(p.Send(t.Context(), &door{Open: true}))
	cellar := threepio.New(net.Driver())
	defer cellar.Close()
	in := threepio.NewPublisher(cellar, threepio.Topic[door]{Name: "cellar/door", Retained: true})
	x.NoError(cellar.Open(t.Context()))
	x.NoError(in.Send(t.Context(), &door{Open: true}))

	net.Delete(DoorState.Name)
	net.Delete("attic/door") // there is none
	_, ok := s.Get()
	x.False(ok)
	_, ok = other.Get()
	x.True(ok, "it is another topic")
	x.Len(sub.C, 2, "whoever does not read it as a retained one hears nothing of that")
	x.Zero(failing)

	late := threepio.New(net.Driver())
	defer late.Close()
	comes := threepio.NewState(late, DoorState, threepio.NeverStale)
	x.NoError(late.Open(t.Context()))
	_, ok = comes.Get()
	x.False(ok)
	x.NoError(p.Send(t.Context(), &door{Open: false}))
	for _, s := range []*threepio.State[door]{s, comes} {
		v, ok := s.Get()
		x.True(ok)
		x.Equal(&door{Open: false}, v)
	}
}

func TestNetwork_Interrupt(t *testing.T) {
	// hear returns what n has said since the last time it was asked, of what goes wrong
	// and what works again.
	hear := func(n *threepio.Node) (said func() []string) {
		var all []string
		n.Hooks = threepio.Hooks{
			Failing:   func(_ threepio.Endpoint, err error) { all = append(all, err.Error()) },
			Recovered: func(ep threepio.Endpoint) { all = append(all, ep.Name+" works again") },
		}
		return func() []string {
			defer func() { all = nil }()
			return all
		}
	}
	const (
		temperatureLost  = `threepio: subscribe "greenhouse/temperature": there is no connection`
		temperatureAgain = "greenhouse/temperature works again"
		valveLost        = `threepio: serve "greenhouse/valve/set": there is no connection`
		valveAgain       = "greenhouse/valve/set works again"
	)

	t.Run("nothing gets through until it is mended", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			net := memory.NewNetwork(driver.JSON)
			a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
			defer a.Close()
			defer b.Close()
			said := hear(b)
			p := threepio.NewPublisher(a, Temperature)
			c := threepio.NewClient(a, SetValve, time.Hour)
			s := threepio.NewState(b, Temperature, time.Minute)
			threepio.Handle(b, SetValve, double)
			x.NoError(a.Open(t.Context()))
			x.NoError(b.Open(t.Context()))
			x.Empty(said())

			mend := net.Interrupt()
			x.ElementsMatch([]string{temperatureLost, valveLost}, said())
			err := p.Send(t.Context(), &reading{Celsius: 20})
			x.ErrorIs(err, threepio.ErrNotSent)
			x.ErrorContains(err, "there is no connection")
			_, err = c.Call(t.Context(), &request{Percent: 1})
			x.ErrorIs(err, threepio.ErrNotSent)
			x.ErrorContains(err, "there is no connection")

			mend()
			x.ElementsMatch([]string{temperatureAgain, valveAgain}, said())
			_, ok := s.Get()
			x.False(ok, "what was not sent does not come later")
			x.NoError(p.Send(t.Context(), &reading{Celsius: 21}))
			v, _ := s.Get()
			x.Equal(&reading{Celsius: 21}, v)
			_, err = c.Call(t.Context(), &request{Percent: 1})
			x.NoError(err)
		})
	})
	t.Run("a retained topic takes its last message and delivers it later", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer a.Close()
		defer b.Close()
		p := threepio.NewPublisher(a, DoorState)
		s := threepio.NewState(b, DoorState, threepio.NeverStale)
		x.NoError(a.Open(t.Context()))
		x.NoError(b.Open(t.Context()))
		x.NoError(p.Send(t.Context(), &door{Open: false}))

		mend := net.Interrupt()
		x.NoError(p.Send(t.Context(), &door{Open: true}))
		v, _ := s.Get()
		x.Equal(&door{Open: false}, v)
		mend()
		v, _ = s.Get()
		x.Equal(&door{Open: true}, v)
	})
	t.Run("nobody hears afterwards what was deleted meanwhile", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
		defer a.Close()
		defer b.Close()
		p := threepio.NewPublisher(a, DoorState)
		s := threepio.NewStream(b, DoorState)
		x.NoError(a.Open(t.Context()))
		x.NoError(b.Open(t.Context()))
		x.NoError(p.Send(t.Context(), &door{Open: true}))
		early, err := s.Subscribe(1)
		x.NoError(err)
		x.Len(early.C, 1)

		mend := net.Interrupt()
		net.Delete(DoorState.Name)
		mend()
		late, err := s.Subscribe(1)
		x.NoError(err)
		x.Len(late.C, 1, "this program goes on with what it has")
		x.NoError(early.Close())
		x.NoError(late.Close())
		late, err = s.Subscribe(1)
		x.NoError(err)
		x.Empty(late.C, "the network has it no more")
	})
	t.Run("an answer gets out only if there is a connection when it is given", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			x := require.New(t)
			net := memory.NewNetwork(driver.JSON)
			a, b := threepio.New(net.Driver()), threepio.New(net.Driver())
			defer a.Close()
			defer b.Close()
			c := threepio.NewClient(a, SetValve, time.Hour)
			handled := 0
			threepio.Handle(b, SetValve, func(ctx context.Context, req *request) (*response, error) {
				time.Sleep(time.Minute)
				handled++
				return double(ctx, req)
			})
			x.NoError(a.Open(t.Context()))
			x.NoError(b.Open(t.Context()))

			// interrupted is for how long there is no connection while one is handled.
			ask := func(interrupted time.Duration) error {
				time.AfterFunc(time.Second, func() {
					mend := net.Interrupt()
					time.AfterFunc(interrupted, mend)
				})
				_, err := c.Call(t.Context(), &request{Percent: 1})
				return err
			}
			x.NoError(ask(time.Second))
			began := time.Now()
			x.ErrorIs(ask(2*time.Minute), threepio.ErrNoAnswer)
			x.Equal(time.Hour, time.Since(began), "nobody tells the caller")
			synctest.Wait()
			x.Equal(2, handled)
		})
	})
	t.Run("whoever gives an answer that does not get out hears of it", func(t *testing.T) {
		for name, no := range map[string]error{"a response": nil, "a refusal": errors.New("no")} {
			t.Run(name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					x := require.New(t)
					net := memory.NewNetwork(driver.JSON)
					a, d := threepio.New(net.Driver()), net.Driver()
					defer a.Close()
					var said error
					x.NoError(driver.DeclareServer(d, driver.Endpoint(SetValve), &serves{handle: func(ctx context.Context, answer driver.Answer) {
						defer net.Interrupt()()
						said = answer(ctx, &response{}, no)
					}}))
					c := threepio.NewClient(a, SetValve, time.Second)
					x.NoError(d.Open(t.Context()))
					x.NoError(a.Open(t.Context()))
					_, err := c.Call(t.Context(), &request{Percent: 1})
					x.ErrorIs(err, threepio.ErrNoAnswer)
					x.NoError(d.Close())
					x.ErrorContains(said, "there is no connection")
				})
			})
		}
	})
	t.Run("programs come and go meanwhile", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		mend := net.Interrupt()
		stays, leaves, later := threepio.New(net.Driver()), threepio.New(net.Driver()), threepio.New(net.Driver())
		defer stays.Close()
		defer later.Close()
		staysSaid, leavesSaid, laterSaid := hear(stays), hear(leaves), hear(later)
		threepio.NewState(stays, Temperature, time.Minute)
		threepio.NewState(leaves, Temperature, time.Minute)
		threepio.Handle(stays, SetValve, double)
		threepio.Handle(later, SetHeater, double)
		x.NoError(stays.Open(t.Context()))
		x.NoError(leaves.Open(t.Context()))
		x.ElementsMatch([]string{temperatureLost, valveLost}, staysSaid())
		x.Equal([]string{temperatureLost}, leavesSaid())

		x.NoError(leaves.Close())
		mend()
		x.ElementsMatch([]string{temperatureAgain, valveAgain}, staysSaid())
		x.Empty(leavesSaid())
		x.Empty(laterSaid(), "it is not open")

		net.Interrupt()()
		x.Empty(laterSaid(), "it still is not")
	})
	t.Run("it takes the last of several to mend it", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		n := threepio.New(net.Driver())
		defer n.Close()
		said := hear(n)
		p := threepio.NewPublisher(n, Temperature)
		threepio.NewState(n, Temperature, time.Minute)
		x.NoError(n.Open(t.Context()))

		first, second := net.Interrupt(), net.Interrupt()
		first()
		first()
		x.Equal([]string{temperatureLost}, said())
		x.ErrorIs(p.Send(t.Context(), &reading{}), threepio.ErrNotSent)
		second()
		x.Equal([]string{temperatureAgain}, said())
		x.NoError(p.Send(t.Context(), &reading{}))
	})
}
