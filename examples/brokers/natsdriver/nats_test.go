package natsdriver_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio/examples/brokers/natsdriver"
)

type reading struct{ N int }

func TestEndpointsThatAreRefused(t *testing.T) {
	for name, retained := range map[string]bool{
		"$JS/API": false, "green.house": false, "greenhouse/*": false, "greenhouse/>": false,
		"green house": false, "greenhouse//door": false, "greenhouse/door": true,
	} {
		n := threepio.New(natsdriver.New("127.0.0.1:1", driver.JSON))
		topic := threepio.Topic[reading]{Name: name, Retained: retained}
		require.ErrorIs(t, threepio.NewPublisher(n, topic).Err(), errors.ErrUnsupported, name)
		require.ErrorIs(t, threepio.NewState(n, topic, threepio.NeverStale).Err(), errors.ErrUnsupported, name)
		if !retained {
			p := threepio.Procedure[reading, reading]{Name: name}
			require.ErrorIs(t, threepio.NewClient(n, p, time.Second).Err(), errors.ErrUnsupported, name)
			threepio.Handle(n, p, func(_ context.Context, r *reading) (*reading, error) { return r, nil })
		}
		err := n.Open(t.Context())
		require.Contains(t, []int{2, 4}, strings.Count(err.Error(), errors.ErrUnsupported.Error()))
	}

	// Requests and answers travel under such names, so a procedure may have one.
	for _, name := range []string{"requests/valve", "_INBOX/valve", "_INBOX_joe/valve", "requests/{all...}"} {
		n := threepio.New(natsdriver.New("127.0.0.1:1", driver.JSON))
		require.ErrorIs(t, threepio.NewStream(n, threepio.Topic[reading]{Name: name}).Err(), errors.ErrUnsupported, name)
		if !driver.IsPattern(name) {
			require.ErrorIs(t, threepio.NewPublisher(n, threepio.Topic[reading]{Name: name}).Err(), errors.ErrUnsupported, name)
			require.NoError(t, threepio.NewClient(n, threepio.Procedure[reading, reading]{Name: name}, time.Second).Err(), name)
		}
		require.ErrorContains(t, n.Open(t.Context()), "is for requests and answers")
	}
}

// Somebody else on the server can send whatever they like where requests go. It is one only
// if it says where the answer goes.
func TestHandlesOnlyRequests(t *testing.T) {
	const subject, first, second = "requests.greenhouse.valve.set", `{"N":1}`, `{"N":2}`
	s := serve(t, func(c *connection) bool {
		if c.pings == 2 { // it has subscribed by then
			_, _ = fmt.Fprintf(c, "MSG %s 1 %d\r\n%s\r\n", subject, len(first), first)
			_, _ = fmt.Fprintf(c, "MSG %s 1 elsewhere %d\r\n%s\r\n", subject, len(second), second)
		}
		return true
	})
	n := threepio.New(natsdriver.New(s.Addr().String(), driver.JSON))
	defer n.Close()
	handled := make(chan int, 10)
	threepio.Handle(n, threepio.Procedure[reading, reading]{Name: "greenhouse/valve/set"},
		func(_ context.Context, r *reading) (*reading, error) { handled <- r.N; return r, nil })
	require.NoError(t, n.Open(t.Context()))
	require.Equal(t, 2, next(t, handled))
	time.Sleep(50 * time.Millisecond)
	require.Empty(t, handled)
}

func TestOpen(t *testing.T) {
	t.Run("fails for an address that is none", func(t *testing.T) {
		n := threepio.New(natsdriver.New("nats://[", driver.JSON))
		require.Error(t, n.Open(t.Context()))
		require.NoError(t, n.Close())
	})
	t.Run("gives up with its context", func(t *testing.T) {
		silent, err := net.Listen("tcp", "127.0.0.1:0") // it takes the connection, and that is all
		require.NoError(t, err)
		defer silent.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		var ended atomic.Bool
		network := line{write: func() error { return nil }, close: func() { ended.Store(true) }}
		d := natsdriver.New(silent.Addr().String(), driver.JSON, nats.Timeout(100*time.Millisecond), nats.SetCustomDialer(network))
		require.ErrorIs(t, d.Open(ctx), context.DeadlineExceeded)
		require.NoError(t, d.Close())
		require.True(t, ended.Load(), "Close waits for the attempt")
	})
}

// line is a connection on which things take their time, or go wrong. It is what has nats.go
// connect with one as well.
type line struct {
	net.Conn
	write func() error // is called before anything is written
	close func()       // is called before it ends
}

func (l line) Dial(network, address string) (c net.Conn, err error) {
	l.Conn, err = net.Dial(network, address)
	return &l, err
}

func (l *line) Write(data []byte) (int, error) {
	if err := l.write(); err != nil {
		return 0, err
	}
	return l.Conn.Write(data)
}

func (l *line) Close() error {
	l.close()
	return l.Conn.Close()
}

// handler is one for requests, and hears of the connection.
type handler struct{ handle, fail func() }

func (h handler) Handle(context.Context, driver.Message, driver.Answer) { h.handle() }
func (h handler) Fail(error)                                            { h.fail() }
func (handler) Recover()                                                {}

// When Close returns, whoever handles a request or hears of the connection has ended, and
// nobody is called any more. It takes many programs for a request to come in just then.
func TestClose(t *testing.T) {
	const programs, times = 50, 10
	var running sync.WaitGroup
	for range programs {
		s := serve(t, func(c *connection) bool {
			if c.pings == 2 { // it has subscribed by then
				_, _ = io.WriteString(c, strings.Repeat("MSG requests.valve 1 elsewhere 2\r\n{}\r\n", 1000))
			}
			return true
		})
		running.Go(func() {
			for range times {
				var begun, ended atomic.Int32
				slow := func() {
					begun.Add(1)
					time.Sleep(time.Millisecond)
					ended.Add(1)
				}
				d := natsdriver.New(s.Addr().String(), driver.JSON)
				assert.NoError(t, driver.DeclareServer(d, driver.Endpoint{Name: "valve"}, handler{slow, slow}))
				assert.NoError(t, d.Open(t.Context()))
				assert.Eventually(t, func() bool { return begun.Load() > 0 }, 10*time.Second, 10*time.Microsecond)
				assert.NoError(t, d.Close())
				n := begun.Load()
				assert.Equal(t, n, ended.Load())
				time.Sleep(time.Millisecond)
				assert.Equal(t, n, begun.Load())
			}
		})
	}
	running.Wait()
}

// A message can have left when the network fails it, and so it is not said to be unsent.
func TestSendOnABadNetwork(t *testing.T) {
	for name, tc := range map[string]struct {
		write func(mended <-chan struct{}) error
		fails error
	}{
		"that breaks":                 {func(<-chan struct{}) error { return io.ErrClosedPipe }, io.ErrClosedPipe},
		"that takes nothing any more": {func(mended <-chan struct{}) error { <-mended; return nil }, context.DeadlineExceeded},
	} {
		t.Run(name, func(t *testing.T) {
			s := serve(t, func(*connection) bool { return true })
			var bad atomic.Bool
			mended := make(chan struct{})
			network := line{close: func() {}, write: func() error {
				if bad.Load() {
					return tc.write(mended)
				}
				return nil
			}}
			n := threepio.New(natsdriver.New(s.Addr().String(), driver.JSON, nats.SetCustomDialer(network)))
			photo := threepio.NewPublisher(n, threepio.Topic[string]{Name: "photo"})
			require.NoError(t, n.Open(t.Context()))
			defer n.Close()
			defer close(mended)
			bad.Store(true)
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			large := strings.Repeat("x", 100_000) // or nats.go just keeps it for a moment
			err := photo.Send(ctx, &large)
			bad.Store(false)
			require.ErrorIs(t, err, tc.fails)
			require.NotErrorIs(t, err, threepio.ErrNotSent)
		})
	}
}

// To a server, what it says itself and what others ask and answer are messages like any
// other. The tests on a real one see to it that nobody takes them for topics, but not to all.
func TestAPatternOfAllTopicsIsNothingElse(t *testing.T) {
	s := serve(t, func(c *connection) bool {
		if c.subjects[">"] {
			for _, subject := range []string{"$JS.API.INFO", "_INBOX.a.b", "requests.valve", "greenhouse.door"} {
				_, _ = fmt.Fprintf(c, "MSG %s 1 2\r\n{}\r\n", subject)
			}
		}
		return true
	})
	n := threepio.New(natsdriver.New(s.Addr().String(), driver.JSON))
	all := threepio.NewStream(n, threepio.Topic[reading]{Name: "{all...}"})
	require.NoError(t, n.Open(t.Context()))
	defer n.Close()
	require.Equal(t, "greenhouse/door", next(t, read(t, all).C).Name)
}

// Whoever hears that a program is open can call it.
func TestOpenReturnsOnceTheServerKnows(t *testing.T) {
	var answered atomic.Bool
	s := serve(t, func(c *connection) bool {
		if c.pings == 2 {
			time.Sleep(50 * time.Millisecond)
			answered.Store(true)
		}
		return true
	})
	n := threepio.New(natsdriver.New(s.Addr().String(), driver.JSON))
	defer n.Close()
	threepio.Handle(n, threepio.Procedure[reading, reading]{Name: "greenhouse/valve/set"},
		func(_ context.Context, r *reading) (*reading, error) { return r, nil })
	require.NoError(t, n.Open(t.Context()))
	require.True(t, answered.Load())
}

// A node starts nothing once it has closed its driver.
func TestReceiveOnceClosed(t *testing.T) {
	d := natsdriver.New("127.0.0.1:1", driver.JSON)
	receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "greenhouse/temperature"}, driver.Reading{})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	require.NoError(t, d.Close())
	_, err = receive(nil)
	require.ErrorIs(t, err, nats.ErrConnectionClosed)
}

// server knows as much of the protocol as it takes to have a client connected. The tests on
// a real one are in the package above.
type server struct {
	net.Listener
	// ping is called for each PING, before anything that comes after it is read, and says
	// whether to answer it.
	ping func(c *connection) (answer bool)
}

// connection is one to the server, and what it has read of that.
type connection struct {
	net.Conn
	n        int             // it is the first, or the second, ...
	pings    int             // the first is how nats.go connects
	subjects map[string]bool // subscribed to
}

func serve(t *testing.T, ping func(c *connection) bool) *server {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := &server{l, ping}
	var serving sync.WaitGroup
	t.Cleanup(func() {
		s.Close()
		serving.Wait()
	})
	serving.Go(func() {
		for n := 1; ; n++ {
			accepted, err := s.Accept()
			if err != nil {
				return
			}
			// Or a test that fails would wait for a program that goes on.
			context.AfterFunc(t.Context(), func() { accepted.Close() })
			c := &connection{Conn: accepted, n: n, subjects: map[string]bool{}}
			_, _ = fmt.Fprintf(c, "INFO {\"max_payload\":1000000}\r\n")
			lines := bufio.NewReader(c)
			for { // one connection at a time is enough
				line, err := lines.ReadString('\n')
				if err != nil {
					break
				}
				switch words := strings.Fields(line); words[0] {
				case "SUB":
					c.subjects[words[1]] = true
				case "PING":
					c.pings++
					if s.ping(c) {
						_, _ = fmt.Fprintf(c, "PONG\r\n")
					}
				}
			}
			c.Close()
		}
	})
	return s
}

// tell has c, which has room for one, say that it has come to that.
func tell(c chan<- struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// wait waits for c, but not for good: what a test waits for may never happen, and the server
// is not to wait for one that has ended.
func wait(t *testing.T, c <-chan struct{}) {
	select {
	case <-c:
	case <-t.Context().Done():
	case <-time.After(10 * time.Second):
	}
}

// next returns what comes next on c, which does not take long, or the test fails.
func next[T any](t *testing.T, c <-chan T) (v T) {
	t.Helper()
	select {
	case v = <-c:
	case <-time.After(10 * time.Second):
		require.Fail(t, "nothing has come")
	}
	return v
}

// node is a program that reads two topics and sends on one, and keeps what its hooks are told.
type node struct {
	*threepio.Publisher[reading]
	temperature, humidity *threepio.Stream[reading]
	said                  chan string
}

// open opens one on d, which serves valve besides if there is such a procedure.
func open(t *testing.T, d driver.Driver, valve ...string) node {
	t.Helper()
	n := threepio.New(d)
	said := make(chan string, 100)
	n.Hooks.Failing = func(ep threepio.Endpoint, _ error) { said <- ep.Name + " fails" }
	n.Hooks.Recovered = func(ep threepio.Endpoint) { said <- ep.Name + " works" }
	temperature, humidity := threepio.Topic[reading]{Name: "temperature"}, threepio.Topic[reading]{Name: "humidity"}
	p := node{threepio.NewPublisher(n, temperature), threepio.NewStream(n, temperature), threepio.NewStream(n, humidity), said}
	for _, name := range valve {
		threepio.Handle(n, threepio.Procedure[reading, reading]{Name: name},
			func(_ context.Context, r *reading) (*reading, error) { return r, nil })
	}
	require.NoError(t, n.Open(t.Context()))
	t.Cleanup(func() { require.NoError(t, n.Close()) })
	return p
}

// read starts to read a topic.
func read(t *testing.T, s *threepio.Stream[reading]) *threepio.Subscription[reading] {
	t.Helper()
	sub, err := s.Subscribe(1)
	require.NoError(t, err)
	return sub
}

// says fails unless these are what the hooks are told next, in any order, and soon.
func (n node) says(t *testing.T, what ...string) {
	t.Helper()
	var said []string
	for range what {
		select {
		case s := <-n.said:
			said = append(said, s)
		case <-time.After(10 * time.Second):
		}
	}
	require.ElementsMatch(t, what, said)
}

// What a program says of its connection does not change what the driver relies on.
func TestOptionsOfTheProgram(t *testing.T) {
	options := []nats.Option{
		nats.NoReconnect(), nats.MaxReconnects(1), nats.NoCallbacksAfterClientClose(), nats.ReconnectBufSize(1 << 20),
		nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {}), // or it prints them
	}

	t.Run("nobody is there", func(t *testing.T) {
		n := open(t, natsdriver.New("127.0.0.1:1", driver.JSON, append(options, nats.ReconnectWait(time.Hour))...))
		require.ErrorIs(t, n.Send(t.Context(), &reading{}), threepio.ErrNotSent, "it is not kept")
		time.Sleep(20 * time.Millisecond) // by now nats.go has said what it has to say of the first attempt
		read(t, n.temperature)
		n.says(t, "temperature fails")
	})
	t.Run("the connection is lost", func(t *testing.T) {
		lose := make(chan struct{})
		s := serve(t, func(c *connection) bool {
			switch {
			case c.n == 1 && c.pings == 1:
				go func() { wait(t, lose); c.Close() }()
			case 1 < c.n && c.n < 5: // it has yet to read who may come in
				_, _ = fmt.Fprintf(c, "-ERR 'Authorization Violation'\r\n")
				c.Close()
				return false
			}
			return true
		})
		n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, append(options, nats.ReconnectWait(time.Millisecond))...))
		read(t, n.temperature)
		close(lose)
		n.says(t, "temperature fails")
		n.says(t, "temperature works")
	})
}

// Whoever starts to read when there is no connection hears why there is none.
func TestSaysWhyThereIsNoConnection(t *testing.T) {
	const nobody = "127.0.0.1:1"
	d := natsdriver.New(nobody, driver.JSON, nats.ReconnectWait(time.Millisecond))
	receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "temperature"}, driver.Reading{})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	require.Eventually(t, func() bool { // nats.go says it of its second attempt first
		told := make(sink, 1)
		stop, err := receive(told)
		return err == nil && stop() == nil && strings.Contains((<-told).Error(), nobody)
	}, 10*time.Second, time.Millisecond)
}

// sink keeps the first things that it is told of the connection.
type sink chan error

func (s sink) Deliver(driver.Message) {}
func (s sink) Recover()               { s.Fail(nil) }
func (s sink) Fail(err error) {
	select {
	case s <- err:
	default:
	}
}

// Being connected is not enough: what somebody sends before the server has read the
// subscription is lost. What it says of those who came before is no answer for one who has
// come since, and one who starts again later has nobody else to say that it works.
func TestRecoversOnceTheServerKnows(t *testing.T) {
	var (
		lose          = make(chan struct{})
		asked, answer = make(chan struct{}, 1), make(chan struct{}) // for those who were there when it came back
		again, know   = make(chan struct{}, 1), make(chan struct{}) // for who came after that
	)
	s := serve(t, func(c *connection) bool {
		switch {
		case c.n == 1 && c.pings == 1:
			go func() { wait(t, lose); c.Close() }()
		case c.n == 1:
		case c.pings == 2:
			return false // nats.go asks as well when it is connected again, and either can be first
		case c.pings == 3:
			tell(asked)
			wait(t, answer)
			_, _ = fmt.Fprintf(c, "PONG\r\n")
		case c.subjects["humidity"] && c.pings == 4:
			tell(again)
			wait(t, know)
		}
		return true
	})
	n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.ReconnectWait(time.Millisecond)))
	read(t, n.temperature)
	humidity := read(t, n.humidity)
	time.Sleep(20 * time.Millisecond) // the server knows of both
	quiet := func() {
		t.Helper()
		time.Sleep(50 * time.Millisecond)
		require.Empty(t, n.said)
	}

	close(lose)
	n.says(t, "temperature fails", "humidity fails")
	require.NoError(t, humidity.Close())
	wait(t, asked)
	quiet()
	read(t, n.humidity)
	close(answer)
	n.says(t, "temperature works")
	wait(t, again)
	quiet()
	close(know)
	n.says(t, "humidity works")
}

// A connection can be lost before the server has said that it knows of a subscription, or
// just as it says so. The driver then has nothing to say but that.
func TestLostBeforeTheServerKnows(t *testing.T) {
	t.Run("it has not answered", func(t *testing.T) {
		const times = 20 // since either can be first: that it is lost, or that there is no answer
		var asked atomic.Int32
		s := serve(t, func(c *connection) bool {
			if c.subjects["temperature"] && asked.Add(1) < times {
				c.Close()
				return false
			}
			return true
		})
		n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.ReconnectWait(time.Millisecond)))
		read(t, n.temperature)
		n.says(t, "temperature fails")
		n.says(t, "temperature works")
		require.GreaterOrEqual(t, asked.Load(), int32(times))
	})
	t.Run("it has, but the driver hears of that last", func(t *testing.T) {
		asked, answer := make(chan struct{}, 1), make(chan struct{})
		s := serve(t, func(c *connection) bool {
			if c.subjects["temperature"] {
				tell(asked)
				wait(t, answer)
				_, _ = fmt.Fprint(c, "-ERR 'Permissions Violation for Subscription to \"humidity\"'\r\n")
			}
			return true
		})
		var calls *nats.Options // for what nats.go calls when
		heard := make(chan struct{}, 1)
		n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, func(o *nats.Options) error { calls = o; return nil },
			nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) { tell(heard) })))
		read(t, n.humidity)
		read(t, n.temperature)
		wait(t, asked)
		calls.DisconnectedErrCB(nil, nats.ErrStaleConnection)
		n.says(t, "temperature fails", "humidity fails")
		close(answer)
		next(t, heard)
		time.Sleep(50 * time.Millisecond)
		require.Empty(t, n.said)
	})
}

// Whoever has stopped is told nothing more, even if the server was being asked for them.
func TestTellsNobodyWhoHasStopped(t *testing.T) {
	asked, answer := make(chan struct{}, 1), make(chan struct{})
	s := serve(t, func(c *connection) bool {
		if c.subjects["temperature"] {
			tell(asked)
			wait(t, answer)
		}
		return true
	})
	d := natsdriver.New(s.Addr().String(), driver.JSON)
	receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "temperature"}, driver.Reading{})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	told := make(sink, 10)
	stop, err := receive(told)
	require.NoError(t, err)
	wait(t, asked)
	require.NoError(t, stop())
	close(answer)
	time.Sleep(50 * time.Millisecond)
	require.Empty(t, told)
}

// Whoever has stopped is forgotten, however many come and go, and even if the server has yet
// to say that it knew of them.
func TestForgetsWhoHasStopped(t *testing.T) {
	answer := make(chan struct{})
	s := serve(t, func(c *connection) bool {
		if c.subjects["temperature"] {
			wait(t, answer)
		}
		return true
	})
	d := natsdriver.New(s.Addr().String(), driver.JSON)
	receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "temperature"}, driver.Reading{})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer func() { require.NoError(t, d.Close()) }()

	forgets := func(times int) {
		t.Helper()
		var stopped []weak.Pointer[deaf]
		for range times {
			s := new(deaf)
			stop, err := receive(s)
			require.NoError(t, err)
			require.NoError(t, stop())
			stopped = append(stopped, weak.Make(s))
		}
		require.Eventually(t, func() bool {
			runtime.GC()
			return !slices.ContainsFunc(stopped, func(s weak.Pointer[deaf]) bool { return s.Value() != nil })
		}, 5*time.Second, time.Millisecond) // and not just once the server waits no longer
	}
	forgets(100)
	close(answer)
	forgets(100)
}

// deaf is a sink that has memory of its own, so that it shows when nobody has it any more.
type deaf [128]int

func (*deaf) Deliver(driver.Message) {}
func (*deaf) Fail(error)             {}
func (*deaf) Recover()               {}

// A server that is slow to answer is not asked again for each who comes meanwhile, but once
// for all who are still there by then.
func TestAsksOneThingAtATime(t *testing.T) {
	var asked atomic.Int32
	answer := make(chan struct{})
	s := serve(t, func(c *connection) bool {
		if c.subjects["temperature"] && asked.Add(1) == 1 {
			wait(t, answer)
		}
		return true
	})
	n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.PingInterval(time.Hour))) // or nats.go asks as well
	isAsked := func(times int32) {                                                             // and not once more
		t.Helper()
		require.Eventually(t, func() bool { return asked.Load() == times }, 10*time.Second, time.Millisecond)
		time.Sleep(50 * time.Millisecond)
		require.Equal(t, times, asked.Load())
	}
	for range 100 {
		require.NoError(t, read(t, n.temperature).Close())
	}
	read(t, n.temperature)
	read(t, n.humidity)
	isAsked(1)
	close(answer)
	isAsked(2)
	require.NoError(t, read(t, n.temperature).Close()) // who is not the last to read it
	isAsked(2)
}

// A server can refuse a subscription and leave the connection. It says so before it answers,
// but nats.go passes the one on from another goroutine than the other, so what it has said may
// be heard last. Until then nobody is said to work, since it can be about any of them.
func TestSaysWhoIsRefused(t *testing.T) {
	var (
		lose  = make(chan struct{})
		heard = make(chan struct{}, 1) // of the first, by the program
		rest  = make(chan struct{})    // it goes on, and nats.go with it
	)
	s := serve(t, func(c *connection) bool {
		switch {
		case c.pings == 1 && c.n < 3:
			go func() { wait(t, lose); c.Close() }()
		case c.pings == 2 && c.n == 2: // it has read them all by then
			_, _ = fmt.Fprint(c, "-ERR 'Permissions Violation for Subscription to \"humidity\"'\r\n"+
				"-ERR 'Permissions Violation for Subscription to \"requests.valve\" using queue \"servers\"'\r\n")
		}
		return true
	})
	n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.ReconnectWait(time.Millisecond),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if errors.Is(err, nats.ErrPermissionViolation) { // and not that it cannot write
				tell(heard)
				wait(t, rest)
			}
		})), "valve")
	read(t, n.temperature)
	read(t, n.humidity)
	quiet := func() {
		t.Helper()
		time.Sleep(50 * time.Millisecond)
		require.Empty(t, n.said)
	}

	lose <- struct{}{}
	n.says(t, "temperature fails", "humidity fails", "valve fails")
	next(t, heard)
	quiet()
	close(rest)
	n.says(t, "temperature works")
	quiet()

	lose <- struct{}{}
	n.says(t, "temperature fails")
	n.says(t, "temperature works", "humidity works", "valve works")
}

// A server that refuses a subscription because there are too many does not say which. So it
// can be any that it has yet to answer for, and what it answers then says nothing any more.
func TestSaysWhoMayBeRefused(t *testing.T) {
	lose, asked := make(chan struct{}), make(chan struct{}, 1)
	refused := 0 // on so many connections, once each
	s := serve(t, func(c *connection) bool {
		switch {
		case c.pings == 1 && c.n < 3:
			go func() { wait(t, lose); c.Close() }()
		case c.subjects["humidity"] && c.n < 3 && refused < c.n:
			refused++
			_, _ = fmt.Fprint(c, "-ERR 'maximum subscriptions exceeded'\r\n")
		case c.n == 2 && c.pings == 3: // by nats.go and by the driver
			tell(asked)
		}
		return true
	})
	n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.ReconnectWait(time.Millisecond),
		nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {}))) // or it prints them
	quiet := func() {
		t.Helper()
		time.Sleep(50 * time.Millisecond)
		require.Empty(t, n.said)
	}

	read(t, n.temperature)
	quiet() // the server has answered for it
	humidity := read(t, n.humidity)
	n.says(t, "humidity fails")
	require.NoError(t, humidity.Close())
	read(t, n.humidity)
	quiet()

	lose <- struct{}{}
	n.says(t, "temperature fails")
	next(t, asked)
	quiet()

	lose <- struct{}{}
	n.says(t, "temperature works", "humidity works")
}

// What has gone wrong on a connection does not keep those who subscribe after that from
// working: that nats.go could not write once, that somebody was refused, or both.
func TestSaysWhoWorksAfterSomethingWentWrong(t *testing.T) {
	refused := false
	s := serve(t, func(c *connection) bool {
		if c.subjects["humidity"] && !refused {
			refused = true
			_, _ = fmt.Fprint(c, "-ERR 'Permissions Violation for Subscription to \"humidity\"'\r\n")
		}
		return true
	})
	var bad atomic.Bool
	network := line{close: func() {}, write: func() error {
		if bad.Load() {
			return io.ErrClosedPipe
		}
		return nil
	}}
	failed := make(chan struct{}, 1)
	d := natsdriver.New(s.Addr().String(), driver.JSON, nats.SetCustomDialer(network),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if errors.Is(err, io.ErrClosedPipe) {
				tell(failed)
			}
		}))
	send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "temperature"})
	require.NoError(t, err)
	reads := map[string]driver.Receive{}
	for _, name := range []string{"humidity", "temperature"} {
		reads[name], err = driver.DeclareSubscriber(d, driver.Endpoint{Name: name}, driver.Reading{})
		require.NoError(t, err)
	}
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	cannotWrite := func() {
		t.Helper()
		bad.Store(true)
		require.NoError(t, send(t.Context(), &reading{}))
		next(t, failed)
		bad.Store(false)
	}
	hears := func(name string) error {
		t.Helper()
		told := make(sink, 1)
		_, err := reads[name](told)
		require.NoError(t, err)
		return next(t, told)
	}

	cannotWrite()
	require.NoError(t, hears("temperature"))
	require.ErrorIs(t, hears("humidity"), nats.ErrPermissionViolation)
	require.NoError(t, hears("temperature"))
	cannotWrite()
	require.NoError(t, hears("temperature"))
}

// A program that may read no answer does not ask, since nobody would hear of it. But if there
// are too many subscriptions, it can be another one that the server has refused.
func TestCallsOnceSomethingIsRefused(t *testing.T) {
	for says, ends := range map[string]error{
		`Permissions Violation for Subscription to "%s"`: threepio.ErrNotSent,
		"maximum subscriptions exceeded":                 threepio.ErrNoAnswer,
	} {
		t.Run(ends.Error(), func(t *testing.T) {
			s := serve(t, func(c *connection) bool {
				for inbox := range c.subjects {
					_, _ = fmt.Fprintf(c, "-ERR '%s'\r\n", strings.ReplaceAll(says, "%s", inbox))
				}
				return true
			})
			heard := make(chan struct{}, 1)
			n := threepio.New(natsdriver.New(s.Addr().String(), driver.JSON,
				nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) { tell(heard) })))
			valve := threepio.NewClient(n, threepio.Procedure[reading, reading]{Name: "valve"}, 50*time.Millisecond)
			require.NoError(t, n.Open(t.Context()))
			defer n.Close()
			next(t, heard)
			_, err := valve.Call(t.Context(), &reading{})
			require.ErrorIs(t, err, ends)
		})
	}
}

// A call that nobody answers is forgotten once it is given up.
func TestForgetsWhatIsNotAnswered(t *testing.T) {
	s := serve(t, func(*connection) bool { return true })
	n := threepio.New(natsdriver.New(s.Addr().String(), driver.JSON))
	valve := threepio.NewClient(n, threepio.Procedure[reading, reading]{Name: "valve"}, 50*time.Millisecond)
	require.NoError(t, n.Open(t.Context()))
	defer n.Close()

	require.Eventually(t, func() bool { // or it is about calls that nobody hears of
		_, err := valve.Call(t.Context(), &reading{})
		return errors.Is(err, threepio.ErrNoAnswer)
	}, 10*time.Second, time.Millisecond)
	const calls = 1000
	objects := func() int { // once all of them have been given up
		var calling sync.WaitGroup
		for range calls {
			calling.Go(func() { _, _ = valve.Call(t.Context(), &reading{}) })
		}
		calling.Wait()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int(m.HeapObjects)
	}
	before := objects()
	for range 3 {
		objects()
	}
	require.Less(t, objects(), before+2*calls)
}

// A procedure whose program finds nobody there at first is served once the server knows, and
// not before.
func TestServesOnceTheServerKnows(t *testing.T) {
	asked, answer := make(chan struct{}, 1), make(chan struct{})
	s := serve(t, func(c *connection) bool {
		switch {
		case c.n == 1:
			c.Close()
		case c.subjects["requests.valve"] && c.pings == 3: // the second is of nats.go or of the driver
			tell(asked)
			wait(t, answer)
			_, _ = fmt.Fprintf(c, "PONG\r\n")
		case c.pings == 2:
			return false
		}
		return true
	})
	n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.ReconnectWait(20*time.Millisecond)), "valve")
	n.says(t, "valve fails")
	wait(t, asked)
	time.Sleep(50 * time.Millisecond)
	require.Empty(t, n.said)
	close(answer)
	n.says(t, "valve works")
}
