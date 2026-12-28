package udp_test

import (
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/drivertest"
	"github.com/heojeongbo/threepio/examples/udp"
)

type reading struct{ Celsius float64 }

var temperature = threepio.Topic[reading]{Name: "/greenhouse/temperature"}

func listen(t testing.TB) net.PacketConn {
	t.Helper()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	return conn
}

func TestDriver(t *testing.T) {
	drivertest.Suite[reading, struct{}, struct{}]{
		Pair: func(t testing.TB) (a, b driver.Driver) {
			x, y := listen(t), listen(t)
			return udp.New(x, y.LocalAddr()), udp.New(y, x.LocalAddr())
		},
		Topic:   driver.Endpoint(temperature),
		Pattern: driver.Endpoint{Name: "/{where}/temperature"},
		Message: func(i int) *reading { return &reading{Celsius: float64(i)} },
		Settle:  20 * time.Millisecond,
		// No Retained and no Service: it has neither.
	}.Run(t)
}

func TestDriver_Refuses(t *testing.T) {
	x := require.New(t)
	n := threepio.New(udp.New(listen(t), nil))
	retained := temperature
	retained.Retained = true
	threepio.NewPublisher(n, retained)
	threepio.NewClient(n, threepio.Service[reading, reading]{Name: "/greenhouse/valve/set"}, time.Second)

	err := n.Open(t.Context())
	x.ErrorIs(err, errors.ErrUnsupported)
	x.EqualError(err, `threepio: publish "/greenhouse/temperature": nobody keeps the last message of a topic: unsupported operation
threepio: call "/greenhouse/valve/set": the transport does not call: unsupported operation`)
}

func TestDriver_Send(t *testing.T) {
	x := require.New(t)
	conn := listen(t)
	n := threepio.New(udp.New(conn, conn.LocalAddr()))
	defer n.Close()
	impossible := threepio.NewPublisher(n, threepio.Topic[chan int]{Name: "/x"})
	tooLarge := threepio.NewPublisher(n, threepio.Topic[string]{Name: "/x"})
	x.NoError(n.Open(t.Context()))

	x.ErrorIs(impossible.Send(t.Context(), new(chan int)), threepio.ErrNotSent)
	long := string(make([]byte, 64<<10))
	x.ErrorContains(tooLarge.Send(t.Context(), &long), "message too long")
}

func TestDriver_Receive(t *testing.T) {
	x := require.New(t)
	conn := listen(t)
	n := threepio.New(udp.New(conn, conn.LocalAddr()))
	defer n.Close()

	// The hook runs on the goroutine that reads, and mends the socket.
	var once sync.Once
	failed := make(chan error, 1)
	n.Hooks.Failing = func(_ threepio.Endpoint, err error) {
		once.Do(func() {
			_ = conn.SetReadDeadline(time.Time{})
			failed <- err
		})
	}
	p := threepio.NewPublisher(n, temperature)
	s := threepio.NewState(n, temperature, threepio.NeverStale)
	x.NoError(n.Open(t.Context()))

	x.NoError(conn.SetReadDeadline(time.Now().Add(-time.Second)))
	x.ErrorContains(<-failed, "i/o timeout")

	_, err := conn.WriteTo([]byte("hello?"), conn.LocalAddr()) // from somebody else
	x.NoError(err)
	x.NoError(p.Send(t.Context(), &reading{Celsius: 21}))
	m, err := s.Wait(t.Context(), time.Time{})
	x.NoError(err)
	x.Equal(&reading{Celsius: 21}, m.Value)
}
