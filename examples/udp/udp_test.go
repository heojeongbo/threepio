package udp_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/drivertest"
	"github.com/heojeongbo/threepio/examples/udp"
)

type reading struct{ Celsius float64 }

var temperature = threepio.Topic[reading]{Name: "greenhouse/temperature"}

// sample is a reading for the suite, which is told by codec when one is encoded.
type sample reading

var codec = drivertest.Codec{Codec: driver.JSON}

func (s sample) MarshalJSON() ([]byte, error) { return codec.Marshal(reading(s)) }

func listen(t testing.TB) net.PacketConn {
	t.Helper()
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	return conn
}

// socket is one whose buffer can be full, which that of a real one hardly ever is.
type socket struct {
	net.PacketConn

	mu   sync.Mutex
	room chan struct{} // closed while there is room
	late chan struct{} // closed once the deadline has passed
}

func newSocket(conn net.PacketConn) *socket {
	s := &socket{PacketConn: conn, late: make(chan struct{})}
	s.fill()()
	return s
}

// fill has whoever writes wait until drain is called.
func (s *socket) fill() (drain func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	room := make(chan struct{})
	s.room = room
	return func() { close(room) }
}

func (s *socket) WriteTo(p []byte, to net.Addr) (int, error) {
	s.mu.Lock()
	room, late := s.room, s.late
	s.mu.Unlock()
	select {
	case <-room:
		return s.PacketConn.WriteTo(p, to)
	case <-late:
		return 0, os.ErrDeadlineExceeded
	}
}

// SetWriteDeadline knows no deadline but one that has passed.
func (s *socket) SetWriteDeadline(t time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t.IsZero() {
		s.late = make(chan struct{})
	} else {
		close(s.late)
	}
	return nil
}

func TestDriver(t *testing.T) {
	var x, y *socket // of the check that runs
	drivertest.Suite[sample, struct{}, struct{}]{
		Pair: func(t testing.TB) (a, b driver.Driver) {
			x, y = newSocket(listen(t)), newSocket(listen(t))
			return udp.New(x, y.LocalAddr()), udp.New(y, x.LocalAddr())
		},
		Topic:    driver.Endpoint(temperature),
		Pattern:  driver.Endpoint{Name: "{where}/temperature"},
		Message:  func(i int) *sample { return &sample{Celsius: float64(i)} },
		Encoding: codec.Encoding,
		Interrupt: func(testing.TB, driver.Driver, driver.Driver) (mend func()) {
			drainX, drainY := x.fill(), y.fill()
			return func() { drainX(); drainY() }
		},
		Settle: 20 * time.Millisecond,
		// No Retained and no Procedure: it has neither.
	}.Run(t)
}

func TestDriver_Refuses(t *testing.T) {
	x := require.New(t)
	n := threepio.New(udp.New(listen(t), nil))
	retained := temperature
	retained.Retained = true
	threepio.NewPublisher(n, retained)
	threepio.NewClient(n, threepio.Procedure[reading, reading]{Name: "greenhouse/valve/set"}, time.Second)

	err := n.Open(t.Context())
	x.ErrorIs(err, errors.ErrUnsupported)
	x.EqualError(err, `threepio: publish "greenhouse/temperature": nobody keeps the last message of a topic: unsupported operation
threepio: call "greenhouse/valve/set": the transport does not call: unsupported operation`)
}

// refused is a message that cannot be encoded, because of what became of a request.
type refused struct{}

func (refused) MarshalJSON() ([]byte, error) { return nil, driver.ErrRefused }

func TestDriver_NotSent(t *testing.T) {
	x := require.New(t)
	d := udp.New(listen(t), nil)
	defer d.Close()
	send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "x"})
	x.NoError(err)
	x.NoError(d.Open(t.Context()))

	err = send(t.Context(), &refused{})
	x.ErrorIs(err, driver.ErrNotSent)
	x.NotErrorIs(err, driver.ErrRefused, "the message was not")
}

func TestDriver_Close(t *testing.T) {
	conn := listen(t)
	n := threepio.New(udp.New(conn, nil))
	require.NoError(t, conn.Close()) // which was for the driver to do
	require.ErrorIs(t, n.Close(), net.ErrClosed)
}

func TestDriver_Send(t *testing.T) {
	x := require.New(t)
	conn := listen(t)
	n := threepio.New(udp.New(conn, conn.LocalAddr()))
	defer n.Close()
	impossible := threepio.NewPublisher(n, threepio.Topic[chan int]{Name: "x"})
	tooLarge := threepio.NewPublisher(n, threepio.Topic[string]{Name: "x"})
	x.NoError(n.Open(t.Context()))

	x.ErrorIs(impossible.Send(t.Context(), new(chan int)), threepio.ErrNotSent)
	long := string(make([]byte, 64<<10))
	x.ErrorContains(tooLarge.Send(t.Context(), &long), "message too long")

	// Whoever made the socket can set a deadline too.
	x.NoError(conn.SetWriteDeadline(time.Now().Add(-time.Second)))
	short := "x"
	err := tooLarge.Send(t.Context(), &short)
	x.ErrorIs(err, threepio.ErrNotSent)
	x.ErrorIs(err, os.ErrDeadlineExceeded)
}

// loop is a connection to itself that stays within the process, for a bubble to know
// when everything waits.
type loop struct {
	net.PacketConn // of which only the following is used
	datagrams      chan []byte
	empty          chan struct{} // has room for whoever is to find it so
	closed         chan struct{}
}

func newLoop() loop {
	return loop{datagrams: make(chan []byte), empty: make(chan struct{}, 1), closed: make(chan struct{})}
}

func (l loop) WriteTo(p []byte, _ net.Addr) (int, error) {
	l.datagrams <- bytes.Clone(p)
	return len(p), nil
}

func (l loop) ReadFrom(p []byte) (int, net.Addr, error) {
	select {
	case d := <-l.datagrams:
		return copy(p, d), nil, nil
	case <-l.empty:
		return 0, nil, os.ErrDeadlineExceeded
	case <-l.closed:
		return 0, nil, net.ErrClosed
	}
}

// SetReadDeadline has the next ReadFrom find nothing by then.
func (l loop) SetReadDeadline(t time.Time) error {
	if !t.IsZero() {
		l.empty <- struct{}{}
	}
	return nil
}

func (l loop) Close() error {
	close(l.closed)
	return nil
}

func TestDriver_SendWaits(t *testing.T) {
	// waits runs f with a socket that is full, a function that sends i and returns once
	// that waits, and one that says what has arrived last.
	waits := func(name string, f func(x *require.Assertions, n *threepio.Node, drain func(), send func(ctx context.Context, i float64) <-chan error, last func() float64)) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				x := require.New(t)
				conn := newSocket(newLoop())
				n := threepio.New(udp.New(conn, nil))
				defer n.Close()
				p := threepio.NewPublisher(n, temperature)
				s := threepio.NewState(n, temperature, threepio.NeverStale)
				x.NoError(n.Open(t.Context()))
				send := func(ctx context.Context, i float64) <-chan error {
					sent := make(chan error, 1)
					go func() { sent <- p.Send(ctx, &reading{Celsius: i}) }()
					synctest.Wait()
					x.Empty(sent)
					return sent
				}
				last := func() float64 {
					synctest.Wait()
					m, ok := s.Last()
					x.True(ok)
					return m.Value.Celsius
				}
				f(x, n, conn.fill(), send, last)
			})
		})
	}

	waits("it gives up when its context ends, and the next one goes on", func(x *require.Assertions, _ *threepio.Node, drain func(), send func(context.Context, float64) <-chan error, last func() float64) {
		ctx, cancel := context.WithCancel(context.Background())
		first, second := send(ctx, 1), send(context.Background(), 2)
		cancel()
		err := <-first
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorIs(err, context.Canceled)

		synctest.Wait()
		x.Empty(second, "it has a context of its own")
		drain()
		x.NoError(<-second)
		x.EqualValues(2, last())
	})
	waits("and so does one that waits for its turn", func(x *require.Assertions, _ *threepio.Node, drain func(), send func(context.Context, float64) <-chan error, last func() float64) {
		ctx, cancel := context.WithCancel(context.Background())
		first, second := send(context.Background(), 1), send(ctx, 2)
		cancel()
		err := <-second
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorIs(err, context.Canceled)

		synctest.Wait()
		x.Empty(first)
		drain()
		x.NoError(<-first)
		x.EqualValues(1, last())
	})
	waits("it does not keep the node from closing", func(x *require.Assertions, n *threepio.Node, _ func(), send func(context.Context, float64) <-chan error, _ func() float64) {
		first, second := send(context.Background(), 1), send(context.Background(), 2)
		x.NoError(n.Close())
		for _, sent := range []<-chan error{first, second} {
			err := <-sent
			x.ErrorIs(err, threepio.ErrClosed)
			x.ErrorIs(err, threepio.ErrNotSent)
		}
	})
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
