package threepio_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/drivertest"
	"github.com/heojeongbo/threepio/internal/faulty"
	"github.com/heojeongbo/threepio/memory"
)

func isValve(ep threepio.Endpoint) bool { return strings.Contains(ep.Name, "/valve/") }

func TestMux_Conforms(t *testing.T) {
	// Topics on one network, and the procedure on another.
	var topics, procedures *memory.Network
	codec := &drivertest.Codec{Codec: driver.JSON}
	drivertest.Suite[reading, valveRequest, valveResponse]{
		Pair: func(testing.TB) (a, b driver.Driver) {
			topics, procedures = memory.NewNetwork(codec), memory.NewNetwork(codec)
			end := func() driver.Driver {
				return threepio.Mux(topics.Driver(), threepio.Route{Match: isValve, Driver: procedures.Driver()})
			}
			return end(), end()
		},
		Encoding:  codec.Encoding,
		Topic:     driver.Endpoint(temperature),
		Retained:  driver.Endpoint(door),
		Delete:    func(testing.TB, driver.Driver, driver.Driver) { topics.Delete(door.Name) },
		Pattern:   driver.Endpoint{Name: "{where}/temperature"},
		Message:   func(i int) *reading { return &reading{i} },
		Procedure: driver.Endpoint(setValve),
		Request:   func(i int) *valveRequest { return &valveRequest{i} },
		Response:  func(req *valveRequest) *valveResponse { return (*valveResponse)(req) },
		Interrupt: func(testing.TB, driver.Driver, driver.Driver) (mend func()) {
			mendTopics, mendProcedures := topics.Interrupt(), procedures.Interrupt()
			return func() { mendTopics(); mendProcedures() }
		},
		Settle: 5 * time.Millisecond,
	}.Run(t)
}

func TestMux(t *testing.T) {
	// named returns a transport that tells used what is declared on it.
	named := func(used *log, name string) driver.Driver {
		return faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error {
			used.say(name + " " + ep.Name)
			return nil
		}}.On(memory.NewNetwork(driver.JSON).Driver())
	}
	t.Run("an endpoint belongs to the first route that matches it, or to the fallback", func(t *testing.T) {
		x := require.New(t)
		var used log
		n := newNode(t, threepio.Mux(named(&used, "fallback"),
			threepio.Route{Match: isValve, Driver: named(&used, "first")},
			threepio.Route{Match: isValve, Driver: named(&used, "second")},
			threepio.Route{Match: func(ep threepio.Endpoint) bool { return ep.Retained }, Driver: named(&used, "third")},
		))
		threepio.NewPublisher(n, temperature)
		threepio.NewStream(n, door)
		threepio.NewClient(n, setValve, time.Second)
		threepio.Handle(n, setValve, set)
		x.Equal([]string{
			"fallback greenhouse/temperature",
			"third greenhouse/door",
			"first greenhouse/valve/set",
			"first greenhouse/valve/set",
		}, used.all())
	})
	t.Run("a procedure can go another way than a topic of the same name", func(t *testing.T) {
		var used log
		d := threepio.Mux(named(&used, "topics"), threepio.Route{
			Match:  func(ep threepio.Endpoint) bool { return ep.Procedure },
			Driver: named(&used, "procedures"),
		})
		n := newNode(t, d)
		valve := threepio.Topic[position]{Name: "valve"}
		setValve := threepio.Procedure[valveRequest, valveResponse]{Name: "valve"}
		threepio.NewPublisher(n, valve)
		threepio.NewStream(n, valve)
		threepio.NewClient(n, setValve, time.Second)
		threepio.Handle(n, setValve, set)
		require.Equal(t, []string{"topics valve", "topics valve", "procedures valve", "procedures valve"}, used.all())
	})
	t.Run("what the one it belongs to cannot do is refused, as without the other", func(t *testing.T) {
		x := require.New(t)
		able := memory.NewNetwork(driver.JSON).Driver()
		only := struct{ driver.Driver }{memory.NewNetwork(driver.JSON).Driver()} // opens and closes
		d := threepio.Mux(able, threepio.Route{Match: isValve, Driver: only})
		valve := threepio.Topic[position]{Name: "greenhouse/valve/position"}
		n := newNode(t, d)
		x.ErrorIs(threepio.NewPublisher(n, valve).Err(), errors.ErrUnsupported)
		x.ErrorIs(threepio.NewStream(n, valve).Err(), errors.ErrUnsupported)
		x.ErrorIs(threepio.NewClient(n, setValve, time.Second).Err(), errors.ErrUnsupported)
		threepio.Handle(n, setValve, set)
		x.ErrorContains(n.Open(t.Context()), `serve "greenhouse/valve/set": `)
	})
	t.Run("what fails on one transport is not tried on another", func(t *testing.T) {
		x := require.New(t)
		other := memory.NewNetwork(driver.JSON)
		served := 0
		b := newNode(t, other.Driver())
		threepio.Handle(b, setValve, func(ctx context.Context, req *valveRequest) (*valveResponse, error) {
			served++
			return set(ctx, req)
		})
		a := newNode(t, threepio.Mux(other.Driver(),
			threepio.Route{Match: isValve, Driver: memory.NewNetwork(driver.JSON).Driver()}))
		c := threepio.NewClient(a, setValve, time.Second)
		open(t, a, b)

		_, err := c.Call(t.Context(), &valveRequest{30})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.Zero(served)
	})

	// noted returns a transport that notes when it is opened and closed, and what is declared on it.
	noted := func(l *log, name string, err error) driver.Driver {
		return faulty.Driver{
			OnOpen: func(ctx context.Context, next func(context.Context) error) error {
				l.say("open " + name)
				return errors.Join(next(ctx), err)
			},
			OnClose: func(next func() error) error {
				l.say("close " + name)
				return errors.Join(next(), err)
			},
			OnDeclare: func(*driver.Endpoint) error {
				l.say("declare on " + name)
				return nil
			},
		}.On(memory.NewNetwork(driver.JSON).Driver())
	}
	t.Run("the program can use the routes again, for another node", func(t *testing.T) {
		x := require.New(t)
		var l log
		routes := []threepio.Route{{Match: isValve, Driver: noted(&l, "its own", nil)}}
		n := newNode(t, threepio.Mux(noted(&l, "first", nil), routes...))
		routes[0] = threepio.Route{Match: isValve, Driver: noted(&l, "that of another", nil)}
		threepio.NewClient(n, setValve, time.Second)
		open(t, n)
		x.NoError(n.Close())
		x.Equal([]string{"declare on its own", "open first", "open its own", "close its own", "close first"}, l.all())
	})
	t.Run("what no route matches is refused if there is no fallback", func(t *testing.T) {
		x := require.New(t)
		net := memory.NewNetwork(driver.JSON)
		only := threepio.Route{Match: isValve, Driver: net.Driver()}
		n := newNode(t, threepio.Mux(nil, only))
		threepio.NewClient(n, setValve, time.Second)
		open(t, n)
		x.NoError(n.Close())

		n = newNode(t, threepio.Mux(nil, only))
		threepio.NewPublisher(n, temperature)
		x.ErrorIs(n.Open(t.Context()), errors.ErrUnsupported)
	})
	life := func(l *log, first, second error) driver.Driver {
		return threepio.Mux(noted(l, "first", first), threepio.Route{Match: isValve, Driver: noted(l, "second", second)})
	}
	t.Run("they open together and close in reverse", func(t *testing.T) {
		x := require.New(t)
		var l log
		n := newNode(t, life(&l, nil, nil))
		open(t, n)
		x.NoError(n.Close())
		x.Equal([]string{"open first", "open second", "close second", "close first"}, l.all())
	})
	t.Run("none is opened any more once that has been given up", func(t *testing.T) {
		x := require.New(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		opened := 0
		slow := faulty.Driver{OnOpen: func(ctx context.Context, next func(context.Context) error) error {
			opened++
			cancel()
			return next(context.WithoutCancel(ctx))
		}}
		net := memory.NewNetwork(driver.JSON)
		d := threepio.Mux(slow.On(net.Driver()), threepio.Route{Match: isValve, Driver: slow.On(net.Driver())})
		x.ErrorIs(d.Open(ctx), context.Canceled)
		x.Equal(1, opened)
		x.NoError(d.Close())
	})
	t.Run("if one does not open none stays open", func(t *testing.T) {
		x := require.New(t)
		var l log
		errClose := errors.New("close")
		err := newNode(t, life(&l, errFault, errClose)).Open(t.Context())
		x.ErrorIs(err, errFault)
		x.ErrorIs(err, errClose, "what goes wrong then is said too")
		x.Equal([]string{"open first", "close second", "close first"}, l.all())
	})
}
