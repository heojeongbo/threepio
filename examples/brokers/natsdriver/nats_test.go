package natsdriver_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio/examples/brokers/natsdriver"
)

type reading struct {
	N  int
	Of string `json:",omitempty"`
}

func TestEndpointsThatAreRefused(t *testing.T) {
	for name, retained := range map[string]bool{
		"$JS/API": false, "green.house": false, "greenhouse/*": false, "greenhouse/>": false,
		"green house": false, "greenhouse//door": false, strings.Repeat("greenhouse/", 400) + "door": false,
		"greenhouse/door": true,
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
		for _, address := range []string{"nats://[", "127.0.0.1:0", "nats://127.0.0.1:65536", "ws://127.0.0.1:0,ws://127.0.0.1:65536"} {
			n := threepio.New(natsdriver.New(address, driver.JSON))
			require.Error(t, n.Open(t.Context()), address)
			require.NoError(t, n.Close())
		}
	})
	t.Run("fails if the program says twice who it is", func(t *testing.T) {
		info := []nats.Option{nats.UserInfo("joe", "secret"), nats.UserInfoHandler(func() (string, string) { return "joe", "secret" })}
		token := []nats.Option{nats.TokenHandler(func() string { return "secret" })}
		for _, tc := range []struct {
			address string // %s is the one of the server
			options []nats.Option
			fails   error
		}{
			{"%s", info, nats.ErrUserInfoAlreadySet},
			{"nats://%s,%[1]s", info, nats.ErrUserInfoAlreadySet},
			{"joe:secret@%s", info, nil}, // which goes for this one
			{"%s,nats://joe:secret@%[1]s", info, nil},
			{"%s", token, nil},
			{"secret@%s", token, nats.ErrTokenAlreadySet},
			{"nats://secret@%s", token, nats.ErrTokenAlreadySet},
			{"nats://secret@%s,%[1]s", token, nil},
			{"joe:secret@%s", token, nil},
		} {
			s := serve(t, func(*connection) bool { return true })
			d := natsdriver.New(fmt.Sprintf(tc.address, s.Addr()), driver.JSON, tc.options...)
			require.ErrorIs(t, d.Open(t.Context()), tc.fails, tc.address)
			require.NoError(t, d.Close())
		}
	})
	t.Run("but not if there is another", func(t *testing.T) {
		s := serve(t, func(*connection) bool { return true })
		n := open(t, natsdriver.New("127.0.0.1:0,"+s.Addr().String(), driver.JSON, soon))
		require.Eventually(t, func() bool { return n.Send(t.Context(), &reading{}) == nil }, 10*time.Second, time.Millisecond)
	})
	t.Run("fails if no answer could arrive", func(t *testing.T) {
		s := serve(t, func(*connection) bool { return true })
		for prefix, bad := range map[string]bool{"greenhouse": false, "greenhouse..7": true, ".greenhouse": true, "green house": true} {
			for _, calls := range []bool{false, true} { // or it is of no use, and does no harm
				d := natsdriver.New(s.Addr().String(), driver.JSON, nats.CustomInboxPrefix(prefix))
				if calls {
					_, err := driver.DeclareCaller(d, driver.Endpoint{Name: "valve", Procedure: true})
					require.NoError(t, err)
				}
				err := d.Open(t.Context())
				require.NoError(t, d.Close())
				if bad && calls {
					require.ErrorContains(t, err, prefix)
				} else {
					require.NoError(t, err)
				}
			}
		}
	})
	t.Run("leaves the address to a program that connects by itself", func(t *testing.T) {
		s := serve(t, func(*connection) bool { return true })
		for _, option := range []nats.Option{
			nats.SetCustomDialer(elsewhere{s.Addr().String()}),
			nats.InProcessServer(inProcess(func() (net.Conn, error) { return net.Dial("tcp", s.Addr().String()) })),
		} {
			d := natsdriver.New("127.0.0.1:65536", driver.JSON, option)
			send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "door"})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			require.NoError(t, send(t.Context(), &reading{}))
			require.NoError(t, d.Close())
		}
	})
	t.Run("gives up with its context", func(t *testing.T) {
		silent, err := net.Listen("tcp", "127.0.0.1:0") // it takes the connection, and that is all
		require.NoError(t, err)
		defer silent.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		var ended atomic.Bool
		network := line{write: func([]byte) error { return nil }, close: func() { ended.Store(true) }}
		d := natsdriver.New(silent.Addr().String(), driver.JSON, nats.Timeout(time.Hour), nats.SetCustomDialer(network))
		require.ErrorIs(t, d.Open(ctx), context.DeadlineExceeded)
		require.NoError(t, d.Close())
		require.True(t, ended.Load(), "Close ends the attempt")
	})
	t.Run("and does not wait for who connects", func(t *testing.T) {
		s := serve(t, func(*connection) bool { return true })
		for address, comesToSomething := range map[string]bool{s.Addr().String(): true, "127.0.0.1:1": false} {
			connects, ended := make(chan struct{}), make(chan struct{}, 1)
			network := line{write: func([]byte) error { return nil }, close: func() { tell(ended) }}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer cancel()
			d := natsdriver.New(address, driver.JSON, nats.SetCustomDialer(slowly{network, connects}))
			require.ErrorIs(t, d.Open(ctx), context.DeadlineExceeded)
			require.NoError(t, d.Close())
			close(connects)
			if comesToSomething {
				next(t, ended)
			}
			time.Sleep(20 * time.Millisecond)
		}
	})
	t.Run("and leaves nothing open of an attempt that fails", func(t *testing.T) {
		s := serve(t, func(*connection) bool { return true }) // which knows nothing of websockets
		ended := make(chan struct{}, 1)
		network := line{write: func([]byte) error { return nil }, close: func() { tell(ended) }}
		d := natsdriver.New("ws://"+s.Addr().String(), driver.JSON, nats.SetCustomDialer(network), nats.ReconnectWait(time.Hour))
		require.NoError(t, d.Open(t.Context()))
		defer d.Close()
		next(t, ended)
	})
}

// elsewhere is a dialer that knows better than the address where the server is.
type elsewhere struct{ address string }

func (e elsewhere) Dial(network, _ string) (net.Conn, error) { return net.Dial(network, e.address) }

// slowly is a dialer that takes its time, and knows of no context.
type slowly struct {
	line
	ready <-chan struct{}
}

func (s slowly) Dial(network, address string) (net.Conn, error) {
	<-s.ready
	return s.line.Dial(network, address)
}

// line is a connection on which things take their time, or go wrong. It is what a program
// connects with as well. It knows no deadlines, since there are some that do not.
type line struct {
	net.Conn
	write func(data []byte) error // is called before anything is written
	close func()                  // is called before it ends
	over  *atomic.Bool            // nothing is written any more, not even what had to wait until then
}

func (line) SetDeadline(time.Time) error      { return errors.ErrUnsupported }
func (line) SetReadDeadline(time.Time) error  { return errors.ErrUnsupported }
func (line) SetWriteDeadline(time.Time) error { return errors.ErrUnsupported }

// good is one on which nothing does.
var good = line{write: func([]byte) error { return nil }, close: func() {}}

// on returns c as such a connection.
func (l line) on(c net.Conn) net.Conn {
	l.Conn, l.over = c, new(atomic.Bool)
	return l
}

func (l line) Dial(network, address string) (net.Conn, error) {
	c, err := net.Dial(network, address)
	if err != nil {
		return nil, err
	}
	return l.on(c), nil
}

func (l line) Write(data []byte) (int, error) {
	if err := l.write(data); err != nil {
		return 0, err
	}
	if l.over.Load() {
		return 0, net.ErrClosed
	}
	return l.Conn.Write(data)
}

func (l line) Close() error {
	l.over.Store(true)
	l.close()
	return l.Conn.Close()
}

// dialer is what a program connects with, too. It is called before it does, and can take its time
// or fail.
type dialer func() error

func (d dialer) Dial(network, address string) (net.Conn, error) {
	if err := d(); err != nil {
		return nil, err
	}
	return net.Dial(network, address)
}

// soon is an option that has the driver connect again at once, or nearly so.
func soon(o *nats.Options) error {
	o.ReconnectWait, o.ReconnectJitter = time.Millisecond, 0
	return nil
}

// handler is called for each request, and each time that it hears of the connection.
type handler struct{ handle, hear func() }

func (h handler) Handle(context.Context, driver.Message, driver.Answer) { h.handle() }
func (h handler) Fail(error)                                            { h.hear() }
func (h handler) Recover()                                              { h.hear() }

// When Close returns, whoever handles a request or hears of the connection has ended, and nobody is
// called any more. There are many requests for each of many procedures, or none would be about to be
// handled just then.
func TestClose(t *testing.T) {
	const procedures, requests = 100, 50
	s := serve(t, func(c *connection) bool {
		if c.pings == 2 { // it has read of them all by then
			var all strings.Builder
			for i := range procedures * requests {
				_, _ = fmt.Fprintf(&all, "MSG requests.valve %d elsewhere 2\r\n{}\r\n", i%procedures+1)
			}
			go func() { _, _ = io.WriteString(c, all.String()) }()
		}
		return true
	})
	for name, tc := range map[string]struct {
		times                  int
		handles, hears, closes time.Duration
	}{
		"waits for who handles":                 {3, 50 * time.Millisecond, 0, 0},
		"even for longer than for the server":   {1, 5100 * time.Millisecond, 0, 0},
		"waits for who hears of the connection": {3, 0, 50 * time.Millisecond, 0},
		"waits until that has ended":            {3, 0, 0, 50 * time.Millisecond},
		"has nobody called any more":            {20, 0, 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			for range tc.times {
				var begun, ended atomic.Int32
				takes := func(long time.Duration) func() {
					return func() {
						begun.Add(1)
						time.Sleep(long)
						ended.Add(1)
					}
				}
				network := line{write: good.write, close: takes(tc.closes)}
				d := natsdriver.New(s.Addr().String(), driver.JSON, nats.SetCustomDialer(network))
				for i := range procedures {
					h := handler{takes(tc.handles), takes(tc.hears)}
					require.NoError(t, driver.DeclareServer(d, driver.Endpoint{Name: fmt.Sprint("valve/", i)}, h))
				}
				require.NoError(t, d.Open(t.Context()))
				require.Eventually(t, func() bool { return begun.Load() > 0 }, 10*time.Second, 10*time.Microsecond)
				require.NoError(t, d.Close())
				n := begun.Load()
				require.Equal(t, n, ended.Load())
				time.Sleep(time.Millisecond)
				require.Equal(t, n, begun.Load())
			}
		})
	}
}

// What was sent before Close is not lost with the connection. A server that does not read it may never
// do so. When Close has waited for long enough, it does not arrive later either, when another program
// may have sent more. If it has left, nobody but Close can say that it may not have arrived. Otherwise
// whoever has sent it was told.
func TestCloseWaitsForTheServer(t *testing.T) {
	t.Run("to have read what was sent", func(t *testing.T) {
		var knows atomic.Bool
		s := serve(t, func(c *connection) bool {
			if c.published > 0 {
				time.Sleep(50 * time.Millisecond)
				knows.Store(true)
			}
			return true
		})
		n := threepio.New(natsdriver.New(s.Addr().String(), driver.JSON))
		temperature := threepio.NewPublisher(n, threepio.Topic[reading]{Name: "temperature"})
		require.NoError(t, n.Open(t.Context()))
		require.NoError(t, temperature.Send(t.Context(), &reading{}))
		require.NoError(t, n.Close())
		require.True(t, knows.Load())
	})
	for name, stuck := range map[string]bool{"but not for good": false, "nor for a network that takes nothing": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			left, ends := make(chan struct{}), make(chan error, 1)
			s := serve(t, func(c *connection) bool {
				if c.published > 0 {
					wait(t, left)
					_, err := io.Copy(io.Discard, c)
					ends <- err
				}
				return true
			})
			begun, ended := make(chan struct{}), make(chan struct{})
			network := nats.SetCustomDialer(line{close: sync.OnceFunc(func() { close(ended) }), write: func(data []byte) error {
				if strings.HasPrefix(string(data), "PUB") {
					close(begun)
					<-ended
				}
				return nil
			}})
			if !stuck {
				network = nil
			}
			n := threepio.New(natsdriver.New(s.Addr().String(), driver.JSON, network, nats.PingInterval(time.Hour)))
			temperature := threepio.NewPublisher(n, threepio.Topic[reading]{Name: "temperature"})
			require.NoError(t, n.Open(t.Context()))
			ctx, giveUp := context.WithCancel(t.Context())
			defer giveUp()
			sent, closed := make(chan error, 1), make(chan error, 1)
			go func() { sent <- temperature.Send(ctx, &reading{}) }()
			if stuck {
				next(t, begun)
				giveUp()
				err := next(t, sent)
				require.ErrorIs(t, err, context.Canceled)
				require.NotErrorIs(t, err, threepio.ErrNotSent, "as far as anybody knows by then")
			} else {
				require.NoError(t, next(t, sent))
			}
			go func() { closed <- n.Close() }()
			err := next(t, closed)
			close(left)
			if stuck {
				require.NoError(t, err, "whoever has sent it knows that it may not have left")
				return
			}
			require.ErrorContains(t, err, "may not have read what was sent last: the server does not read")
			require.ErrorIs(t, next(t, ends), syscall.ECONNRESET)
		})
	}
}

// A server gives a request to one program. If that closes just then, whoever has sent it would wait for
// nothing. So it is answered, however long that takes the program, and there is none after it.
func TestCloseAnswersWhatHasCome(t *testing.T) {
	const more = 100 // that are on their way as the program closes
	var closing, over atomic.Bool
	s := serve(t, func(c *connection) bool {
		if closing.Load() && !over.Swap(true) {
			_, _ = io.WriteString(c, strings.Repeat("MSG requests.valve 1 elsewhere 2\r\n{}\r\n", more))
		}
		return true
	})
	d := natsdriver.New(s.Addr().String(), driver.JSON)
	answered := make(answers, more)
	require.NoError(t, driver.DeclareServer(d, driver.Endpoint{Name: "valve"}, unhurried{answered}))
	require.NoError(t, d.Open(t.Context()))
	closing.Store(true)
	require.NoError(t, d.Close())
	require.Len(t, answered, more)
	for range more {
		require.NoError(t, <-answered)
		next(t, s.published)
	}
}

// answers says how it went to answer each request.
type answers chan error

func (a answers) Handle(ctx context.Context, _ driver.Message, answer driver.Answer) {
	a <- answer(ctx, &reading{}, nil)
}

// unhurried are answers that take their time.
type unhurried struct{ answers }

func (u unhurried) Handle(ctx context.Context, m driver.Message, answer driver.Answer) {
	time.Sleep(200 * time.Millisecond) // which is longer than nats.go looks away
	u.answers.Handle(ctx, m, answer)
}

// Close returns even if the connection is lost at the same moment, while the driver has yet to tell the server
// who listens. And nobody is called after that.
func TestCloseAsTheConnectionIsLost(t *testing.T) {
	lose := make(chan struct{}, 1)
	s := serve(t, func(c *connection) bool {
		if c.pings == 2 {
			go func() {
				wait(t, lose)
				_, _ = io.WriteString(c, strings.Repeat("MSG requests.valve 1 elsewhere 2\r\n{}\r\n", 100))
				c.Close()
			}()
		}
		return true
	})
	for i := range 300 {
		var called atomic.Int32
		d := natsdriver.New(s.Addr().String(), driver.JSON, silent)
		require.NoError(t, driver.DeclareServer(d, driver.Endpoint{Name: "valve"}, handler{func() { called.Add(1) }, func() {}}))
		receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "temperature"}, driver.Reading{})
		require.NoError(t, err)
		require.NoError(t, d.Open(t.Context()))
		for range 50 {
			_, err := receive(make(sink))
			require.NoError(t, err)
		}
		closed := make(chan error, 1)
		lose <- struct{}{}
		time.Sleep(time.Duration(i%30) * 10 * time.Microsecond)
		go func() { closed <- d.Close() }()
		require.NoError(t, next(t, closed), "since nothing was sent")
		n := called.Load()
		time.Sleep(100 * time.Microsecond)
		require.Equal(t, n, called.Load())
	}
}
func (answers) Fail(error) {}
func (answers) Recover()   {}

// If the connection ends just as the driver closes, what was sent last may not have arrived, and nobody else
// says so. But that is of interest only if something was sent.
func TestCloseSaysWhatMayBeLost(t *testing.T) {
	temperature, valve := driver.Endpoint{Name: "temperature"}, driver.Endpoint{Name: "valve"}
	for name, tc := range map[string]struct {
		uses func(t *testing.T, d driver.Driver) (then func())
		lost bool
	}{
		"a message": {func(t *testing.T, d driver.Driver) func() {
			send, err := driver.DeclarePublisher(d, temperature)
			require.NoError(t, err)
			return func() { require.NoError(t, send(t.Context(), &reading{})) }
		}, true},
		"an answer": {func(t *testing.T, d driver.Driver) func() {
			answered := make(answers, 1)
			require.NoError(t, driver.DeclareServer(d, valve, answered))
			return func() { require.NoError(t, next(t, answered)) }
		}, true},
		"but not a request that nobody waits for any more": {func(t *testing.T, d driver.Driver) func() {
			call, err := driver.DeclareCaller(d, valve)
			require.NoError(t, err)
			return func() {
				ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
				defer cancel()
				_, err := call(ctx, &reading{})
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.NotErrorIs(t, err, driver.ErrNotSent)
			}
		}, false},
		"nor anything if there was nothing": {func(t *testing.T, d driver.Driver) func() {
			receive, err := driver.DeclareSubscriber(d, temperature, driver.Reading{})
			require.NoError(t, err)
			return func() {
				told := make(sink, 1)
				_, err := receive(told)
				require.NoError(t, err)
				require.NoError(t, next(t, told))
			}
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			var closing atomic.Bool
			s := serve(t, func(c *connection) bool {
				switch {
				case closing.Load():
					c.Close()
				case c.subjects["requests.valve"]:
					_, _ = io.WriteString(c, "MSG requests.valve 1 elsewhere 2\r\n{}\r\n")
				}
				return true
			})
			d := natsdriver.New(s.Addr().String(), driver.JSON)
			then := tc.uses(t, d)
			require.NoError(t, d.Open(t.Context()))
			then()
			closing.Store(true)
			err := d.Close()
			if tc.lost {
				require.ErrorContains(t, err, "may not have read what was sent last")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// A message can have left when the network fails it, and so it is not said to be unsent. One that
// is waiting for that has not.
func TestSendOnABadNetwork(t *testing.T) {
	for name, tc := range map[string]struct {
		times int
		write func(mended <-chan struct{}) error
		fails error
	}{
		// The driver may not have noticed by then that there is no connection any more.
		"that breaks":                 {50, func(<-chan struct{}) error { return io.ErrClosedPipe }, io.ErrClosedPipe},
		"that takes nothing any more": {1, func(mended <-chan struct{}) error { <-mended; return nil }, context.DeadlineExceeded},
	} {
		s := serve(t, func(*connection) bool { return true })
		once := func(t *testing.T) {
			mended := make(chan struct{})
			network := line{close: func() {}, write: func(data []byte) error {
				if strings.HasPrefix(string(data), "PUB") {
					return tc.write(mended)
				}
				return nil
			}}
			n := threepio.New(natsdriver.New(s.Addr().String(), driver.JSON, nats.SetCustomDialer(network), nats.ReconnectWait(time.Hour)))
			temperature := threepio.NewPublisher(n, threepio.Topic[reading]{Name: "temperature"})
			require.NoError(t, n.Open(t.Context()))
			defer n.Close()
			defer close(mended)
			send := func() error {
				ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
				defer cancel()
				return temperature.Send(ctx, &reading{})
			}
			err := send()
			require.ErrorIs(t, err, tc.fails)
			require.NotErrorIs(t, err, threepio.ErrNotSent)
			require.ErrorIs(t, send(), threepio.ErrNotSent)
		}
		t.Run(name, func(t *testing.T) {
			for range tc.times {
				once(t)
			}
		})
	}
}

// What is given up does not leave any more, whatever it was that it waited for.
func TestWhatIsGivenUpDoesNotLeave(t *testing.T) {
	// Something of this kind takes its time to be written.
	writes := func(what string, wait func()) nats.Option {
		return nats.SetCustomDialer(line{close: func() {}, write: func(data []byte) error {
			if strings.HasPrefix(string(data), what) {
				wait()
			}
			return nil
		}})
	}
	for name, tc := range map[string]struct {
		lost, reads bool // the connection, and the program begins to
		options     func(wait func()) []nats.Option
	}{
		"while there is no connection": {true, false, func(wait func()) []nats.Option {
			return []nats.Option{soon, nats.SetCustomDialer(dialer(func() error { wait(); return nil }))}
		}},
		"while nats.go asks whether the server is there": {false, false, func(wait func()) []nats.Option {
			return []nats.Option{nats.PingInterval(20 * time.Millisecond), writes("PING", wait)}
		}},
		"while the server is told who listens": {false, true, func(wait func()) []nats.Option {
			return []nats.Option{writes("SUB", wait)}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			lose := make(chan struct{})
			s := serve(t, func(c *connection) bool {
				if c.n == 1 && c.pings == 1 {
					go func() { wait(t, lose); c.Close() }()
				}
				return true
			})
			var bad atomic.Bool
			waits, mended := make(chan struct{}, 1), make(chan struct{})
			mend := sync.OnceFunc(func() { close(mended) })
			n := threepio.New(natsdriver.New(s.Addr().String(), driver.JSON, tc.options(func() {
				if bad.Load() {
					tell(waits)
					<-mended
				}
			})...))
			temperature := threepio.NewPublisher(n, threepio.Topic[reading]{Name: "temperature"})
			humidity := threepio.NewStream(n, threepio.Topic[reading]{Name: "humidity"})
			require.NoError(t, n.Open(t.Context()))
			defer n.Close()
			defer mend()
			bad.Store(true)
			if tc.lost {
				close(lose)
			}
			if tc.reads {
				read(t, humidity)
			}
			next(t, waits)
			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			require.ErrorIs(t, temperature.Send(ctx, &reading{N: 1}), threepio.ErrNotSent)
			<-ctx.Done()
			mend()
			require.Eventually(t, func() bool { return temperature.Send(t.Context(), &reading{N: 2}) == nil }, 10*time.Second, time.Millisecond)
			require.Equal(t, `{"N":2}`, next(t, s.published))
		})
	}
}

// brief is a context that is over as soon as somebody has asked whether it is, which takes so long.
type brief struct {
	context.Context
	over  chan struct{}
	asked atomic.Bool
	takes time.Duration
}

func (b *brief) Done() <-chan struct{} { return b.over }

func (b *brief) Err() error {
	if b.asked.Swap(true) {
		return context.Canceled
	}
	close(b.over)
	time.Sleep(b.takes)
	return nil
}

// Whoever gives up in the last moment is told that nothing has left, or does not know. If it is told
// that, nothing leaves.
func TestGivesUpInTheLastMoment(t *testing.T) {
	const times = 90 // which the server keeps
	s := serve(t, func(*connection) bool { return true })
	d := natsdriver.New(s.Addr().String(), driver.JSON)
	send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "temperature"})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	unsent := map[string]bool{}
	for n := range times {
		takes := time.Duration(n%3) * 100 * time.Microsecond
		err := send(&brief{Context: t.Context(), over: make(chan struct{}), takes: takes}, &reading{N: n})
		if errors.Is(err, driver.ErrNotSent) {
			unsent[fmt.Sprintf(`{"N":%d}`, n)] = true
		} else if err != nil {
			require.ErrorIs(t, err, context.Canceled)
		}
	}
	require.NotEmpty(t, unsent)
	require.NoError(t, send(t.Context(), &reading{N: times}))
	for last := ""; last != fmt.Sprintf(`{"N":%d}`, times); {
		last = next(t, s.published)
		require.NotContains(t, unsent, last)
	}
}

// To a server, what it says itself and what others ask and answer are messages like any
// other. The tests on a real one see to it that nobody takes them for topics, but not to all. And what
// comes by a subject that no topic has would seem to come by another one.
func TestAPatternOfAllTopicsIsNothingElse(t *testing.T) {
	s := serve(t, func(c *connection) bool {
		if c.subjects[">"] {
			for _, subject := range []string{"$JS.API.INFO", "_INBOX.a.b", "requests.valve", "greenhouse/window", "greenhouse.door"} {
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

// server knows as much of the protocol as it takes to have a client connected. The tests on
// a real one are in the package above.
type server struct {
	net.Listener
	// ping is called for each PING, before anything that comes after it is read, and says
	// whether to answer it.
	ping      func(c *connection) (answer bool)
	published chan string // the first messages, in JSON
}

// connection is one to the server, and what it has read of that.
type connection struct {
	net.Conn
	n         int             // it is the first, or the second, ...
	pings     int             // the first is how nats.go connects, and the others are of the driver at first
	subjects  map[string]bool // subscribed to
	published int             // to it, in JSON
}

func serve(t *testing.T, ping func(c *connection) bool, says ...string) *server {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := &server{l, ping, make(chan string, 100)}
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
			_, _ = fmt.Fprintf(c, "INFO {%s\"max_payload\":1000000}\r\n", strings.Join(says, ""))
			lines := bufio.NewReader(c)
			for { // one connection at a time is enough
				line, err := lines.ReadString('\n')
				if err != nil {
					break
				}
				switch words := strings.Fields(line); {
				case len(words) == 0: // which is how HTTP ends what it says first
				case words[0] == "SUB":
					c.subjects[words[1]] = true
				case words[0] == "PING":
					c.pings++
					if s.ping(c) {
						_, _ = fmt.Fprintf(c, "PONG\r\n")
					}
				case words[0][0] == '{': // since a message has a line of its own
					c.published++
					select {
					case s.published <- words[0]:
					default:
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
	why                   chan error // something fails
	close                 func() error
}

// open opens one on d, which serves valve besides if there is such a procedure.
func open(t *testing.T, d driver.Driver, valve ...string) node {
	t.Helper()
	n := threepio.New(d)
	said, why := make(chan string, 100), make(sink, 100)
	n.Hooks.Failing = func(ep threepio.Endpoint, err error) { why.Fail(err); said <- ep.Name + " fails" }
	n.Hooks.Recovered = func(ep threepio.Endpoint) { said <- ep.Name + " works" }
	temperature, humidity := threepio.Topic[reading]{Name: "temperature"}, threepio.Topic[reading]{Name: "humidity"}
	p := node{threepio.NewPublisher(n, temperature), threepio.NewStream(n, temperature), threepio.NewStream(n, humidity), said, why, n.Close}
	for _, name := range valve {
		threepio.Handle(n, threepio.Procedure[reading, reading]{Name: name},
			func(_ context.Context, r *reading) (*reading, error) { return r, nil })
	}
	require.NoError(t, n.Open(t.Context()))
	t.Cleanup(func() { _ = n.Close() }) // which may say that something is lost, since the server has gone by then
	return p
}

// read starts to read a topic.
func read(t *testing.T, s *threepio.Stream[reading]) *threepio.Subscription[reading] {
	t.Helper()
	sub, err := s.Subscribe(1)
	require.NoError(t, err)
	return sub
}

// says fails unless these are what the hooks are told next, and soon. What they are told of one endpoint
// comes in this order, but nobody says when that is told which is of another.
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
	each := func(all []string) map[string][]string {
		of := map[string][]string{}
		for _, s := range all {
			name, how, _ := strings.Cut(s, " ")
			of[name] = append(of[name], how)
		}
		return of
	}
	require.Equal(t, each(what), each(said))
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
			require.Eventually(t, func() bool { // it may take a moment longer to know
				_, err := valve.Call(t.Context(), &reading{})
				return errors.Is(err, ends)
			}, 10*time.Second, time.Millisecond)
		})
	}
}

// Nobody is asked before the server has answered for where answers go. It could refuse that, and a
// request would be handled of which the program hears nothing more.
func TestAsksNobodyWhileNoAnswerCouldArrive(t *testing.T) {
	for name, refuses := range map[string]bool{"and then asks": false, "nor if the server refuses it": true} {
		t.Run(name, func(t *testing.T) {
			lose, asked, answer := make(chan struct{}), make(chan struct{}, 1), make(chan struct{})
			s := serve(t, func(c *connection) bool {
				switch {
				case c.n == 1 && c.pings == 1:
					go func() { wait(t, lose); c.Close() }()
				case c.n > 1 && c.pings == 2:
					tell(asked)
					wait(t, answer)
					for inbox := range c.subjects {
						if refuses {
							_, _ = fmt.Fprintf(c, "-ERR 'Permissions Violation for Subscription to \"%s\"'\r\n", inbox)
						}
					}
				}
				return true
			})
			n := threepio.New(natsdriver.New(s.Addr().String(), driver.JSON, soon, silent))
			valve := threepio.NewClient(n, threepio.Procedure[reading, reading]{Name: "valve"}, 50*time.Millisecond)
			require.NoError(t, n.Open(t.Context()))
			defer n.Close()
			call := func() error { _, err := valve.Call(t.Context(), &reading{}); return err }
			require.ErrorIs(t, call(), threepio.ErrNoAnswer)
			next(t, s.published)

			close(lose)
			wait(t, asked)
			require.ErrorIs(t, call(), threepio.ErrNotSent)
			close(answer)
			if refuses {
				require.Eventually(t, func() bool { return errors.Is(call(), nats.ErrPermissionViolation) }, 10*time.Second, time.Millisecond)
				time.Sleep(50 * time.Millisecond)
			} else {
				require.Eventually(t, func() bool { return errors.Is(call(), threepio.ErrNoAnswer) }, 10*time.Second, time.Millisecond)
				next(t, s.published)
			}
			require.Empty(t, s.published)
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
	// The runtime may still have some of what the last ones had.
	require.Eventually(t, func() bool { return objects() < before+2*calls }, 10*time.Second, time.Millisecond)
}
