package natsdriver_test

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"weak"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio/examples/brokers/natsdriver"
)

// What a program says of its connection does not change what the driver relies on.
func TestOptionsOfTheProgram(t *testing.T) {
	options := []nats.Option{
		nats.NoReconnect(), nats.MaxReconnects(1), nats.RetryOnFailedConnect(true), nats.NoCallbacksAfterClientClose(),
		nats.ReconnectBufSize(1 << 20), nats.WriteBufferSize(1 << 20), nats.ClosedHandler(func(*nats.Conn) {}),
		nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {}), // or it prints them
	}

	t.Run("nobody is there", func(t *testing.T) {
		n := open(t, natsdriver.New("127.0.0.1:1", driver.JSON, append(options, nats.ReconnectWait(time.Hour))...))
		require.ErrorIs(t, n.Send(t.Context(), &reading{}), threepio.ErrNotSent, "it is not kept")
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
		n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, append(options, soon)...))
		read(t, n.temperature)
		close(lose)
		n.says(t, "temperature fails")
		n.says(t, "temperature works")
		require.NoError(t, n.close()) // while there is one
	})
}

// The program can use the options again, for another driver.
func TestOptionsForAnother(t *testing.T) {
	var dialed []string
	by := func(who string) nats.Option {
		return nats.SetCustomDialer(refuses(func(string) { dialed = append(dialed, who) }))
	}
	options := []nats.Option{by("its own")}
	d := natsdriver.New("127.0.0.1:1", driver.JSON, options...)
	options[0] = by("that of another")
	require.NoError(t, d.Open(t.Context()))
	require.NoError(t, d.Close())
	require.Equal(t, []string{"its own"}, dialed)
}

// A handler that the program has nats.go call can take its time, and wait for something that the driver
// does. That does not wait for it.
func TestWaitsForNoHandlerOfTheProgram(t *testing.T) {
	for name, option := range map[string]func(called func()) nats.Option{
		"for a connection":     func(called func()) nats.Option { return nats.ConnectHandler(func(*nats.Conn) { called() }) },
		"for one that is lost": func(called func()) nats.Option { return nats.DisconnectHandler(func(*nats.Conn) { called() }) },
		"for that and why": func(called func()) nats.Option {
			return nats.DisconnectErrHandler(func(*nats.Conn, error) { called() })
		},
		"for a server that is going": func(called func()) nats.Option { return nats.LameDuckModeHandler(func(*nats.Conn) { called() }) },
		"for an error": func(called func()) nats.Option {
			return nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) { called() })
		},
	} {
		t.Run(name, func(t *testing.T) {
			lose := make(chan struct{})
			s := serve(t, func(c *connection) bool {
				if c.pings == 1 {
					go func() { wait(t, lose); c.Close() }()
				} else { // so that the driver has to know what it was
					_, _ = fmt.Fprint(c, "INFO {\"ldm\":true}\r\n-ERR 'Permissions Violation for Publish to \"elsewhere\"'\r\n")
				}
				return true
			})
			called, works := make(chan struct{}, 1), make(chan struct{})
			options := []nats.Option{soon, silent, option(func() { tell(called); wait(t, works) })}
			n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, options...))
			read(t, n.temperature)
			lose <- struct{}{}
			n.says(t, "temperature fails")
			n.says(t, "temperature works")
			next(t, called)
			close(works)
		})
	}
}

// What nats.go tells the program of one connection comes after what it has told of the one before,
// as it would if it had made both.
func TestCallsOneHandlerAfterAnother(t *testing.T) {
	const connections = 10
	s := serve(t, func(c *connection) bool {
		if c.n <= connections {
			time.AfterFunc(5*time.Millisecond, func() { c.Close() })
		}
		return true
	})
	called := make(chan string, 3*connections)
	handles := func(what string) {
		called <- what
		time.Sleep(10 * time.Millisecond) // which is longer than until there is a connection again
		called <- "done"
	}
	open(t, natsdriver.New(s.Addr().String(), driver.JSON, soon,
		nats.ConnectHandler(func(*nats.Conn) { handles("connected") }),
		nats.DisconnectErrHandler(func(*nats.Conn, error) { handles("disconnected") })))
	for range connections {
		for _, what := range []string{"connected", "done", "disconnected", "done"} {
			require.Equal(t, what, next(t, called))
		}
	}
}

// A program that sends what it may not is told so for each message. Close waits for the handler that
// is being called, but not until it has caught up.
func TestCloseWaitsForNoHandlerToCatchUp(t *testing.T) {
	const errs = 200
	for name, last := range map[string]int{"with what there was before": 2, "nor with what comes in meanwhile": 100} {
		t.Run(name, func(t *testing.T) {
			s := serve(t, func(c *connection) bool {
				if c.pings > 1 && c.pings <= last { // the first is to connect, and one that comes later to close
					_, _ = io.WriteString(c, strings.Repeat("-ERR 'Permissions Violation for Publish to \"elsewhere\"'\r\n", errs))
				}
				return true
			})
			var begun, ended atomic.Int32
			n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {
				begun.Add(1)
				time.Sleep(20 * time.Millisecond)
				ended.Add(1)
			})))
			read(t, n.temperature)
			require.Eventually(t, func() bool { return begun.Load() > 0 }, 10*time.Second, time.Millisecond)
			time.Sleep(20 * time.Millisecond) // until the driver has heard of all of them
			require.NoError(t, n.close())
			require.Less(t, begun.Load(), int32(errs/2))
			require.Equal(t, begun.Load(), ended.Load())
		})
	}
}

// A program that closes hears that the connection is over, unless it has said that it does not want to. It
// knows of that, and so nobody says why.
func TestTellsAProgramThatItCloses(t *testing.T) {
	for name, tc := range map[string]struct {
		option nats.Option
		told   int
	}{"as nats.go does": {nil, 1}, "or not": {nats.NoCallbacksAfterClientClose(), 0}} {
		t.Run(name, func(t *testing.T) {
			s := serve(t, func(c *connection) bool {
				if c.pings == 2 { // which is what has gone wrong last
					_, _ = io.WriteString(c, "-ERR 'Permissions Violation for Publish to \"elsewhere\"'\r\n")
				}
				return true
			})
			told := make(chan error, 10)
			n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, silent, tc.option,
				nats.DisconnectErrHandler(func(_ *nats.Conn, err error) { told <- err })))
			read(t, n.temperature)
			time.Sleep(20 * time.Millisecond)
			require.NoError(t, n.close())
			require.Len(t, told, tc.told)
			if tc.told > 0 {
				require.NoError(t, <-told)
			}
		})
	}
}

// A program can take longer to hear of something than it takes until there is more to tell. That does not
// take all the memory there is, since no more than so many wait. The program hears of the first of it, how
// many errors it misses, and what became of the connection in the end.
func TestKeepsNotEverythingForAHandler(t *testing.T) {
	const errs, most, connections = 5000, 1000, 4
	begun, last := make(chan struct{}), make(chan struct{})
	busy := sync.OnceFunc(func() { close(begun) })
	s := serve(t, func(c *connection) bool {
		switch {
		case c.n == 1 && c.pings == 2:
			for i := range errs {
				if i == 1 { // all others have to wait
					select {
					case <-begun:
					case <-t.Context().Done():
					}
				}
				_, _ = fmt.Fprintf(c, "-ERR 'Permissions Violation for Publish to \"elsewhere.%d\"'\r\n", i)
			}
		case c.n == 1 && c.pings == 3, 1 < c.n && c.n < connections && c.pings == 2: // by now it has read all that
			_, _ = io.WriteString(c, "INFO {\"ldm\":true}\r\n")
			c.Close()
		case c.n == connections && c.pings == 2:
			_, _ = fmt.Fprintf(c, "-ERR 'Permissions Violation for Publish to \"elsewhere.%d\"'\r\n", errs)
		case c.n == connections && c.pings == 3: // by now it has read that as well
			close(last)
		}
		return true
	})
	done := make(chan struct{})
	goOn := sync.OnceFunc(func() { close(done) })
	defer goOn()
	told := make(chan any, 2*errs)
	n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, soon,
		nats.ConnectHandler(func(*nats.Conn) { told <- "connected" }),
		nats.DisconnectErrHandler(func(*nats.Conn, error) { told <- "disconnected" }),
		nats.LameDuckModeHandler(func(*nats.Conn) { told <- "going" }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			told <- err
			busy()
			<-done
		})))
	read(t, n.temperature)
	next(t, last)
	time.Sleep(50 * time.Millisecond) // until nats.go has said all that
	goOn()

	require.Equal(t, "connected", next(t, told))
	alone := most - 3 // of which the first did not wait. The last of all did, and so did three that are none.
	for i := range alone {
		err := next(t, told).(error)
		require.ErrorContains(t, err, fmt.Sprintf("elsewhere.%d\"", i))
		require.NotContains(t, err.Error(), "more")
	}
	for _, what := range []string{"going", "disconnected", "connected"} {
		require.Equal(t, what, next(t, told))
	}
	err := next(t, told).(error)
	require.ErrorContains(t, err, fmt.Sprintf("%d more errors, and then: ", errs-alone))
	require.ErrorContains(t, err, fmt.Sprintf("elsewhere.%d\"", errs))
	require.ErrorIs(t, err, nats.ErrPermissionViolation)
	time.Sleep(20 * time.Millisecond)
	require.Empty(t, told)
}

// All that there is to say of a connection comes before anything of the next one, however much it is, and
// however soon there is another.
func TestTellsAllOfOneConnectionBeforeTheNext(t *testing.T) {
	const errs = 20_000
	s := serve(t, func(c *connection) bool {
		if c.n == 1 && c.pings == 2 {
			_, _ = io.WriteString(c, strings.Repeat("-ERR 'Permissions Violation for Publish to \"elsewhere\"'\r\n", errs))
			c.Close()
		}
		return true
	})
	told := make(chan string, 2*errs)
	n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, soon,
		nats.ConnectHandler(func(*nats.Conn) { told <- "connected" }),
		nats.DisconnectErrHandler(func(*nats.Conn, error) { told <- "disconnected" }),
		nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) { told <- "error" })))
	read(t, n.temperature)
	require.Equal(t, "connected", next(t, told))
	var last string
	for what := next(t, told); what != "connected"; what = next(t, told) {
		last = what
	}
	require.Equal(t, "disconnected", last)
	time.Sleep(20 * time.Millisecond)
	require.Empty(t, told)
}

// stuck is a sink whose decoder does not get on.
type stuck struct {
	sink
	goOn <-chan struct{}
}

func (s stuck) Deliver(driver.Message) { <-s.goOn }

// If the program has no handler for what goes wrong, that is printed, as nats.go does, and so is which
// subscription it is about if nats.go says so. It does if somebody falls so far behind that it drops
// something.
func TestPrintsWhatGoesWrongIfNobodyHears(t *testing.T) {
	printed, stderr, err := os.Pipe()
	require.NoError(t, err)
	defer printed.Close()
	defer stderr.Close()
	defer func(was *os.File) { os.Stderr = was }(os.Stderr)
	os.Stderr = stderr
	const large = 1 << 20
	sent := false
	s := serve(t, func(c *connection) bool {
		if c.subjects["temperature"] && !sent {
			sent = true
			_, _ = io.WriteString(c, "-ERR 'Permissions Violation for Publish to \"elsewhere\"'\r\n")
			for range nats.DefaultSubPendingBytesLimit/large + 2 { // the first one is on its way to the sink
				_, _ = fmt.Fprintf(c, "MSG temperature 1 %d\r\n%s\r\n", large, strings.Repeat("x", large))
			}
		}
		return true
	})
	d := natsdriver.New(s.Addr().String(), driver.JSON)
	receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "temperature"}, driver.Reading{})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close() // and so nothing prints any more
	goOn := make(chan struct{})
	defer close(goOn)
	_, err = receive(stuck{make(sink, 10), goOn})
	require.NoError(t, err)

	said := make(chan string, 10)
	go func() {
		for lines := bufio.NewScanner(printed); lines.Scan(); {
			said <- lines.Text()
		}
	}()
	require.Contains(t, next(t, said), `Publish to "elsewhere"`)
	require.Equal(t, nats.ErrSlowConsumer.Error()+` for subscription on "temperature"`, next(t, said))
}

// tunnel is a dialer of the program as many are written. It has all that one of package net has, and a Dial
// of its own, which is the one that nats.go calls.
type tunnel struct {
	*net.Dialer
	dial func(network, address string) (net.Conn, error)
}

func (t tunnel) Dial(network, address string) (net.Conn, error) { return t.dial(network, address) }

// inProcess is a server in the same process.
type inProcess func() (net.Conn, error)

func (s inProcess) InProcessConn() (net.Conn, error) { return s() }

// encrypted is a dialer that says whether its connections are encrypted by the time it returns them.
type encrypted struct {
	nats.CustomDialer
	already bool
}

func (e encrypted) SkipTLSHandshake() bool { return e.already }

// A program can have a way of its own to a server. What nats.go says of a connection is no
// different then, nor what it does.
func TestConnectsAsTheProgramSays(t *testing.T) {
	for name, tc := range map[string]struct {
		option  func(address string, connects func()) nats.Option
		address string // of the server, unless it is where it says
		says    string // the server, when somebody connects
	}{
		"with a dialer": {option: func(_ string, connects func()) nats.Option {
			return nats.SetCustomDialer(line{write: func([]byte) error { connects(); return nil }, close: func() {}})
		}},
		"with one that has another way to dial": {option: func(_ string, connects func()) nats.Option {
			return nats.SetCustomDialer(tunnel{&net.Dialer{}, func(network, address string) (net.Conn, error) {
				connects()
				return net.Dial(network, address)
			}})
		}},
		"with one that sees to TLS": {says: `"tls_required":true,`, option: func(_ string, connects func()) nats.Option {
			return nats.SetCustomDialer(encrypted{dialer(func() error { connects(); return nil }), true})
		}},
		"with one of package net": {option: func(_ string, connects func()) nats.Option {
			return nats.Dialer(&net.Dialer{Control: func(string, string, syscall.RawConn) error { connects(); return nil }})
		}},
		"within the process": {address: "127.0.0.1:1", option: func(address string, connects func()) nats.Option {
			return nats.InProcessServer(inProcess(func() (net.Conn, error) { connects(); return net.Dial("tcp", address) }))
		}},
	} {
		t.Run(name, func(t *testing.T) {
			lose := make(chan struct{})
			s := serve(t, func(c *connection) bool {
				if c.n == 1 && c.pings == 1 {
					go func() { wait(t, lose); c.Close() }()
				}
				return true
			}, tc.says)
			var connected atomic.Bool
			option := tc.option(s.Addr().String(), func() { connected.Store(true) })
			n := open(t, natsdriver.New(cmp.Or(tc.address, s.Addr().String()), driver.JSON, soon, option))
			require.NoError(t, n.Send(t.Context(), &reading{}))
			read(t, n.temperature)
			close(lose)
			n.says(t, "temperature fails")
			n.says(t, "temperature works")
			require.True(t, connected.Load())
		})
	}
}

// If the server wants TLS, and the dialer of the program does not see to that, nothing leaves as it is.
func TestEncryptsUnlessTheDialerDoes(t *testing.T) {
	s := serve(t, func(*connection) bool { return true }, `"tls_required":true,`)
	network := line{close: func() {}, write: func(data []byte) error { return fmt.Errorf("it begins with %.1x", data) }}
	n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.SetCustomDialer(encrypted{network, false})))
	require.ErrorContains(t, n.Send(t.Context(), &reading{}), "it begins with 16") // as TLS does
}

// refuses is a dialer that is told whom to connect to, and does not.
type refuses func(address string)

func (r refuses) Dial(_, address string) (net.Conn, error) {
	r(address)
	return nil, io.EOF
}

// A name can be that of several servers, or of one that is there in one way and not in another. The
// dialer of the program is told of each, or of the name if that is what it wants.
func TestConnectsToAName(t *testing.T) {
	s := serve(t, func(*connection) bool { return true }) // which "localhost" need not be at first
	address := s.Addr().String()
	name := strings.Replace(address, "127.0.0.1", "localhost", 1)
	n := open(t, natsdriver.New(name, driver.JSON))
	require.NoError(t, n.Send(t.Context(), &reading{}))

	n = open(t, natsdriver.New("nobody.invalid", driver.JSON))
	require.ErrorContains(t, n.Send(t.Context(), &reading{}), "nobody.invalid")

	dials := func(options ...nats.Option) (whom []string) {
		option := nats.SetCustomDialer(refuses(func(address string) { whom = append(whom, address) }))
		n := threepio.New(natsdriver.New(name, driver.JSON, append(options, option)...))
		require.NoError(t, n.Open(t.Context()))
		require.NoError(t, n.Close())
		return whom
	}
	require.Equal(t, []string{name}, dials(nats.SkipHostLookup()))
	var each []string
	hosts, err := net.DefaultResolver.LookupHost(t.Context(), "localhost")
	require.NoError(t, err)
	for _, host := range hosts {
		each = append(each, net.JoinHostPort(host, name[strings.LastIndex(name, ":")+1:]))
	}
	require.Contains(t, each, address)
	first := map[string]bool{} // that it dials
	for range 50 {
		require.Equal(t, each, dials(nats.DontRandomize()))
		whom := dials()
		require.ElementsMatch(t, each, whom)
		first[whom[0]] = true
	}
	require.Len(t, first, len(each))
}

// A program that names several servers is connected to another one once the first is gone.
func TestConnectsToAnotherServer(t *testing.T) {
	lose := make(chan struct{})
	first := serve(t, func(c *connection) bool {
		if c.pings == 1 {
			go func() { wait(t, lose); c.Close() }()
		}
		return true
	})
	second := serve(t, func(*connection) bool { return true })
	n := open(t, natsdriver.New(first.Addr().String()+", "+second.Addr().String(), driver.JSON, soon, nats.DontRandomize()))
	require.NoError(t, n.Send(t.Context(), &reading{N: 1}))
	require.Equal(t, `{"N":1}`, next(t, first.published))
	read(t, n.temperature)
	first.Close()
	close(lose)
	n.says(t, "temperature fails")
	n.says(t, "temperature works")
	require.NoError(t, n.Send(t.Context(), &reading{N: 2}))
	require.Equal(t, `{"N":2}`, next(t, second.published))
}

// If one server does not take the program, and the next one does, everything works. nats.go still has what the
// first has said for the last thing that went wrong, and tells nobody.
func TestConnectsToOneThatTakesTheProgram(t *testing.T) {
	refuses := serve(t, func(c *connection) bool {
		_, _ = io.WriteString(c, "-ERR 'Authorization Violation'\r\n")
		c.Close()
		return false
	})
	takes := serve(t, func(*connection) bool { return true })
	d := natsdriver.New(refuses.Addr().String()+","+takes.Addr().String(), driver.JSON, nats.DontRandomize())
	require.NoError(t, driver.DeclareServer(d, driver.Endpoint{Name: "valve"}, make(answers, 1)))
	receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "temperature"}, driver.Reading{})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, d.Open(ctx))
	defer d.Close()
	told := make(sink, 1)
	_, err = receive(told)
	require.NoError(t, err)
	require.NoError(t, next(t, told))
}

// How long it waits for the next attempt is for the program to say.
func TestWaitsBetweenAttempts(t *testing.T) {
	const nobody = "127.0.0.1:1"
	plain := []nats.Option{nats.ReconnectWait(time.Millisecond), nats.ReconnectJitter(time.Millisecond, time.Hour)}
	encrypted := []nats.Option{nats.ReconnectWait(time.Millisecond), nats.ReconnectJitter(time.Hour, time.Millisecond)}
	for name, tc := range map[string]struct {
		address string
		options []nats.Option
	}{
		"that fail":                   {nobody, plain},
		"that fail with TLS":          {nobody, append(encrypted, nats.Secure())},
		"if an address says so":       {nobody + ",tls://" + nobody, encrypted},
		"or that of a websocket does": {"wss://" + nobody, encrypted},
		"as it counts them": {nobody, []nats.Option{nats.ReconnectWait(time.Hour), nats.CustomReconnectDelay(func() func(int) time.Duration {
			last := 0
			return func(n int) time.Duration {
				if last++; last != n {
					return time.Hour
				}
				return time.Millisecond
			}
		}())}},
	} {
		t.Run(name, func(t *testing.T) {
			attempts := make(chan struct{}, 10)
			open(t, natsdriver.New(tc.address, driver.JSON, append(tc.options, nats.SetCustomDialer(dialer(func() error {
				tell(attempts)
				return io.EOF
			})))...))
			for range 5 {
				next(t, attempts)
			}
		})
	}
	t.Run("as it counts them anew once one succeeds", func(t *testing.T) {
		s := serve(t, func(c *connection) bool {
			_, _ = fmt.Fprint(c, "PONG\r\n") // so there is a connection, and that is all
			c.Close()
			return false
		})
		counts, attempts := make(chan int, 100), 0
		open(t, natsdriver.New(s.Addr().String(), driver.JSON,
			nats.SetCustomDialer(dialer(func() error {
				if attempts++; attempts%3 != 0 {
					return io.EOF
				}
				return nil
			})),
			nats.CustomReconnectDelay(func(n int) time.Duration { counts <- n; return time.Millisecond })))
		for _, n := range []int{1, 2, 1, 2, 3, 1} { // since one that is over at once has come to nothing, too
			require.Equal(t, n, next(t, counts))
		}
	})
	t.Run("that succeed, unless the connection has lasted for as long", func(t *testing.T) {
		const pause = 500 * time.Millisecond
		lasts := []time.Duration{0, pause * 5 / 4}
		made := make(chan time.Time, 10)
		s := serve(t, func(c *connection) bool {
			if c.pings == 1 {
				made <- time.Now()
				if c.n <= len(lasts) {
					time.AfterFunc(lasts[c.n-1], func() { c.Close() })
				}
			}
			return true
		})
		open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.ReconnectWait(pause), nats.ReconnectJitter(0, 0)))
		first, second, third := next(t, made), next(t, made), next(t, made)
		require.GreaterOrEqual(t, second.Sub(first), pause)
		require.Less(t, third.Sub(second), 2*pause)
	})
}

// Whoever starts to read when there is no connection hears why there is none.
func TestSaysWhyThereIsNoConnection(t *testing.T) {
	const nobody = "127.0.0.1:1"
	d := natsdriver.New(nobody, driver.JSON, nats.ReconnectWait(time.Hour))
	receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "temperature"}, driver.Reading{})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	told := make(sink, 1)
	_, err = receive(told)
	require.NoError(t, err)
	err = next(t, told)
	require.ErrorIs(t, err, nats.ErrDisconnected)
	require.ErrorContains(t, err, nobody)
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

// A server ends a connection for more reasons than nats.go knows, and says so. It is to be tried
// again whatever it says, and whoever listens hears that, and why. So does the program that has a handler
// for that. If it was the time of the program that was up, nats.go goes on to say how the connection has
// ended.
func TestConnectsAgainWhateverTheServerSays(t *testing.T) {
	for says, why := range map[string]string{
		"":                               io.EOF.Error(),
		"Maximum Payload Violation":      "Maximum Payload Violation",
		"Invalid Subject":                "Invalid Subject",
		"maximum control line exceeded":  "maximum control line exceeded",
		"Unknown Protocol Operation":     "Unknown Protocol Operation",
		"maximum connections exceeded":   nats.ErrMaxConnectionsExceeded.Error(),
		"Stale Connection":               nats.ErrStaleConnection.Error(),
		"Authorization Violation":        nats.ErrAuthorization.Error(),
		"User Authentication Expired":    nats.ErrAuthExpired.Error(),
		"User Authentication Revoked":    nats.ErrAuthRevoked.Error(),
		"Account Authentication Expired": nats.ErrAccountAuthExpired.Error(),
	} {
		t.Run(says, func(t *testing.T) {
			s := serve(t, func(c *connection) bool {
				if c.n == 1 && c.subjects["temperature"] {
					_, _ = io.WriteString(c, "PONG\r\n")
					if says != "" {
						_, _ = fmt.Fprintf(c, "-ERR '%s'\r\n", says)
					}
					c.Close()
					return false
				}
				return true
			})
			lost := make(chan error, 1)
			d := natsdriver.New(s.Addr().String(), driver.JSON, soon, silent,
				nats.DisconnectErrHandler(func(_ *nats.Conn, err error) { lost <- err }))
			receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "temperature"}, driver.Reading{})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			told := make(sink, 10)
			_, err = receive(told)
			require.NoError(t, err)
			err = next(t, told)
			if err == nil { // it did know of the subscription
				err = next(t, told)
			}
			require.ErrorIs(t, err, nats.ErrDisconnected)
			require.ErrorContains(t, err, why)
			require.NoError(t, next(t, told))
			require.ErrorContains(t, next(t, lost), why)
		})
	}
}

// What a server says before it ends the connection is there to be read, even if the program is just sending
// something, which fails then.
func TestSaysWhatTheServerSaidBeforeItEnded(t *testing.T) {
	const says = "Maximum Payload Violation"
	for _, size := range []int{1000, 500_000} { // of which some may have left
		for range 20 {
			s := serve(t, func(c *connection) bool {
				if !c.subjects["humidity"] {
					return true
				}
				_, _ = io.WriteString(c, "PONG\r\n")
				time.Sleep(10 * time.Millisecond) // for so long the program sends
				_, _ = io.WriteString(c, "-ERR '"+says+"'\r\n")
				c.Close()
				return false
			})
			n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.ReconnectWait(time.Hour), silent))
			read(t, n.humidity)
			var sending sync.WaitGroup
			for range 4 {
				sending.Go(func() {
					for n.Send(t.Context(), &reading{Of: strings.Repeat("x", size)}) == nil {
					}
				})
			}
			n.says(t, "humidity fails")
			require.ErrorContains(t, next(t, n.why), says)
			sending.Wait()
		}
	}
}

// If the time of the program is up, that is why the connection is over, however the driver has found that it is.
func TestSaysThatItsTimeWasUp(t *testing.T) {
	said := false
	s := serve(t, func(c *connection) bool {
		if c.subjects["temperature"] && !said {
			said = true
			_, _ = io.WriteString(c, "-ERR 'User Authentication Expired'\r\n")
		}
		return !said // nor does it end it
	})
	n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, silent,
		nats.PingInterval(20*time.Millisecond), nats.ReconnectWait(time.Hour)))
	read(t, n.temperature)
	n.says(t, "temperature fails")
	require.ErrorIs(t, next(t, n.why), nats.ErrAuthExpired)
}

// Once something could not be written, nothing is. Otherwise the server could read what comes next as a part
// of that, and nats.go would write what it has yet to when somebody was told that it has not left.
func TestWritesNothingAfterWhatIsNotWritten(t *testing.T) {
	for name, ends := range map[string]bool{"until it is over": false, "even if the server ends it": true} {
		t.Run(name, func(t *testing.T) {
			fails, lingers := make(chan struct{}), make(chan int, 1)
			s := serve(t, func(c *connection) bool {
				if c.pings == 2 {
					go func() {
						wait(t, fails)
						_, _ = io.WriteString(c, "PING\r\nPING\r\n") // which nats.go answers
						if ends {
							time.Sleep(20 * time.Millisecond)
							_, _ = io.WriteString(c, "-ERR 'Invalid Subject'\r\n")
						}
					}()
				}
				return true
			})
			var since atomic.Int32
			network := lingering{lingers: lingers, line: line{close: func() {}, write: func(data []byte) error {
				if since.Load() > 0 || strings.HasPrefix(string(data), "PUB") {
					if since.Add(1) == 1 {
						return io.ErrShortWrite
					}
				}
				return nil
			}}}
			n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, silent, nats.ReconnectWait(time.Hour), nats.SetCustomDialer(network)))
			read(t, n.temperature)
			require.ErrorIs(t, n.Send(t.Context(), &reading{N: 1}), io.ErrShortWrite)
			close(fails)
			for len(n.said) == 0 {
				require.ErrorIs(t, n.Send(t.Context(), &reading{N: 2}), threepio.ErrNotSent)
			}
			n.says(t, "temperature fails")
			require.Equal(t, int32(1), since.Load())
			require.Zero(t, next(t, lingers), "nor does the system send what it still has")
			require.Empty(t, s.published)
		})
	}
}

// lingering is a line on which the system can be told how long to go on once it is closed.
type lingering struct {
	line
	lingers chan int
}

func (l lingering) Dial(network, address string) (net.Conn, error) {
	c, err := net.Dial(network, address)
	return lingering{l.line.on(c).(line), l.lingers}, err
}

func (l lingering) SetLinger(sec int) error {
	l.lingers <- sec
	return nil
}

// A server, or what is in front of it, can take a connection and say nothing. It is to be tried again
// then as well, however the two would talk to each other.
func TestConnectsAgainIfTheServerSaysNothing(t *testing.T) {
	for _, scheme := range []string{"nats://", "tls://", "ws://", "wss://"} {
		connects := func(t *testing.T, how nats.Option) {
			quiet, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			defer quiet.Close()
			attempts := make(chan net.Conn, 100)
			go func() {
				for c, err := quiet.Accept(); err == nil; c, err = quiet.Accept() {
					attempts <- c // or it would be closed, once nobody has it any more
				}
			}()
			n := open(t, natsdriver.New(scheme+quiet.Addr().String(), driver.JSON, soon, nats.Timeout(20*time.Millisecond), how))
			for range 3 {
				defer next(t, attempts).Close()
			}
			read(t, n.temperature)
			require.ErrorContains(t, next(t, n.why), "timeout")
		}
		t.Run(scheme, func(t *testing.T) { connects(t, nil) })
		t.Run(scheme+", as the program connects", func(t *testing.T) { connects(t, nats.SetCustomDialer(good)) })
	}
}

// silent is an option for a program that does not care what nats.go says, which would print it.
var silent = nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {})

// nats.go drops what it could not write, and goes on. If that was a subscription, or what it takes
// to know of it, nobody hears of that but the driver.
func TestConnectsAgainIfSomethingIsNotWritten(t *testing.T) {
	for _, what := range []string{"SUB", "PING", "PONG", "PUB"} {
		t.Run(what, func(t *testing.T) {
			var knows atomic.Bool
			s := serve(t, func(c *connection) bool {
				knows.Store(c.subjects["temperature"])
				if knows.Load() && c.n == 1 && what == "PONG" {
					_, _ = io.WriteString(c, "PING\r\n") // which is for nats.go to answer
				}
				return true
			})
			var bad atomic.Bool
			network := line{close: func() {}, write: func(data []byte) error {
				if strings.HasPrefix(string(data), what) && bad.CompareAndSwap(true, false) {
					return io.ErrClosedPipe // as if its time was up, and there was no room for a single byte
				}
				return nil
			}}
			n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, soon, silent, nats.SetCustomDialer(network), nats.PingInterval(time.Hour)))
			bad.Store(true)
			read(t, n.temperature)
			if what == "PUB" {
				require.ErrorIs(t, n.Send(t.Context(), &reading{}), io.ErrClosedPipe)
			}
			n.says(t, "temperature fails")
			require.ErrorIs(t, next(t, n.why), io.ErrClosedPipe)
			n.says(t, "temperature works")
			require.True(t, knows.Load())
		})
	}
}

// lame is a connection on which little comes at a time, which is about 400 KB in a second.
type lame struct{ net.Conn }

func (c lame) Read(data []byte) (int, error) {
	time.Sleep(10 * time.Millisecond)
	return c.Conn.Read(data[:min(len(data), 4<<10)])
}

// However long a large message takes on a slow network, the connection is there for as long as
// something moves on it. An answer of the server can have to wait for that, and take as long again if
// it was one that the program sends: some of that is still on its way once it has left.
func TestASlowNetworkIsNoneThatStandsStill(t *testing.T) {
	const patience, size = 300 * time.Millisecond, 400_000 // and either way it takes a second
	large := reading{Of: strings.Repeat("x", size)}
	data, err := json.Marshal(large)
	require.NoError(t, err)
	asked, leaves := make(chan struct{}, 1), make(chan struct{}, 1)
	for name, tc := range map[string]struct {
		network func(c net.Conn) net.Conn
		comes   bool // the message, and does not leave
		answers time.Duration
	}{
		"while a message comes": {func(c net.Conn) net.Conn { return lame{c} }, true, 0},
		"while one leaves": {func(c net.Conn) net.Conn {
			return line{close: func() {}, write: func(data []byte) error {
				if len(data) > 1000 {
					tell(leaves)
					time.Sleep(time.Duration(len(data)) * time.Second / size)
				}
				return nil
			}}.on(c)
		}, false, 2 * patience},
	} {
		t.Run(name, func(t *testing.T) {
			var connections atomic.Int32
			s := serve(t, func(c *connection) bool {
				connections.Store(int32(c.n))
				if tc.comes && c.subjects["temperature"] {
					delete(c.subjects, "temperature")
					_, _ = fmt.Fprintf(c, "MSG temperature 1 %d\r\n%s\r\n", len(data), data)
				}
				if !tc.comes && c.pings == 3 { // nats.go cannot read on then until the message has left
					tell(asked)
					wait(t, leaves)
				}
				if c.published > 0 {
					c.published = 0
					time.Sleep(tc.answers)
				}
				return true
			})
			server := inProcess(func() (net.Conn, error) {
				c, err := net.Dial("tcp", s.Addr().String())
				return tc.network(c), err
			})
			d := natsdriver.New("", driver.JSON, soon, nats.InProcessServer(server), nats.PingInterval(patience/3), nats.MaxPingsOutstanding(2))
			send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "humidity"})
			require.NoError(t, err)
			receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "temperature"}, driver.Reading{})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			come := make(arrivals, 10)
			_, err = receive(come)
			require.NoError(t, err)
			if tc.comes {
				require.Len(t, next(t, come), len(data))
			} else {
				wait(t, asked)
				require.NoError(t, send(t.Context(), &large))
				next(t, s.published)
			}
			time.Sleep(3 * patience)
			require.Equal(t, int32(1), connections.Load())
		})
	}
}

// If nothing comes from the server for as long as the program says, or nothing leaves, there is no
// connection any more. That something does leave says nothing, however much it is, not even if the
// machine is so busy that it takes a while each time.
func TestNoticesThatNothingMoves(t *testing.T) {
	large := reading{Of: strings.Repeat("x", 900_000)}
	for name, tc := range map[string]struct {
		answers      int           // to the first pings
		takes, pause time.Duration // to write a message, and until the next one
	}{
		"since nothing has ever come":  {1, 2 * time.Millisecond, 50 * time.Millisecond},
		"since nothing comes any more": {5, 2 * time.Millisecond, 50 * time.Millisecond},
		"however much leaves":          {5, 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			const patience = 300 * time.Millisecond
			answered := make(chan time.Time, 100)
			s := serve(t, func(c *connection) bool {
				if c.n > 1 || c.pings > tc.answers {
					return false
				}
				answered <- time.Now()
				return true
			})
			network := line{close: func() {}, write: func(data []byte) error {
				if len(data) > 1000 {
					time.Sleep(patience / 10) // which it is not to be given again later
				}
				time.Sleep(tc.takes)
				return nil
			}}
			n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.SetCustomDialer(network),
				nats.PingInterval(patience/2), nats.MaxPingsOutstanding(1), nats.ReconnectWait(time.Hour)))
			read(t, n.temperature)
			if tc.answers > 1 {
				require.NoError(t, n.Send(t.Context(), &large))
			}
			var last time.Time
			for range tc.answers {
				last = next(t, answered)
			}
			time.Sleep(patience / 6) // or a busy machine might not come to read the last of them
			ctx, cancel := context.WithCancel(t.Context())
			var sending sync.WaitGroup
			defer sending.Wait()
			defer cancel()
			sending.Go(func() {
				for n.Send(ctx, &reading{}) == nil {
					time.Sleep(tc.pause)
				}
			})
			n.says(t, "temperature fails")
			noticed := time.Now()
			require.ErrorIs(t, next(t, n.why), nats.ErrStaleConnection)
			require.GreaterOrEqual(t, noticed.Sub(last), patience)
			require.Less(t, noticed.Sub(last), 3*patience) // later on a busy machine, where each takes longer to write
		})
	}
	t.Run("on any connection", func(t *testing.T) {
		made := make(chan struct{}, 1000)
		s := serve(t, func(c *connection) bool {
			made <- struct{}{}
			return c.pings == 1
		})
		open(t, natsdriver.New(s.Addr().String(), driver.JSON, soon, nats.PingInterval(5*time.Millisecond), nats.MaxPingsOutstanding(1)))
		for range 200 {
			next(t, made)
		}
	})
	t.Run("since nothing leaves, although something comes", func(t *testing.T) {
		s := serve(t, func(c *connection) bool {
			for c.pings > 1 && t.Context().Err() == nil { // and reads nothing
				_, _ = io.WriteString(c, "+OK\r\n")
				time.Sleep(10 * time.Millisecond)
			}
			return true
		})
		n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.SetCustomDialer(good),
			nats.FlusherTimeout(100*time.Millisecond), nats.PingInterval(500*time.Millisecond), nats.ReconnectWait(time.Hour)))
		read(t, n.temperature)
		var err error
		for begun := time.Now(); err == nil && time.Since(begun) < 10*time.Second; { // since the system keeps some of it
			err = n.Send(t.Context(), &large)
		}
		require.ErrorContains(t, err, "takes nothing")
		n.says(t, "temperature fails")
		require.ErrorContains(t, next(t, n.why), "takes nothing")
	})
	t.Run("unless the program does not want to know", func(t *testing.T) {
		s := serve(t, func(c *connection) bool { return c.n == 1 })
		n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.FlusherTimeout(0), nats.PingInterval(0), nats.Timeout(time.Second)))
		read(t, n.temperature)
		time.Sleep(1100 * time.Millisecond) // which is long enough to connect
		for range 1000 {
			require.NoError(t, n.Send(t.Context(), &reading{}))
		}
		require.Empty(t, n.said)
	})
	t.Run("or there is nothing to move", func(t *testing.T) {
		s := serve(t, func(c *connection) bool { return c.n == 1 })
		n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.FlusherTimeout(200*time.Millisecond), nats.PingInterval(time.Hour)))
		read(t, n.temperature)
		time.Sleep(300 * time.Millisecond)
		require.NoError(t, n.Send(t.Context(), &reading{}))
		require.Empty(t, n.said)
	})
}

// If the network was slow to take something, some of that is still on its way once it has left, but for so
// long and no longer. And once the server has said something, it does not matter any more how long the
// network had held something up until then.
func TestNoticesSoonThatNothingComes(t *testing.T) {
	t.Parallel()
	const patience, slow = time.Second, 500 * time.Millisecond
	for name, tc := range map[string]struct {
		pieces int           // of a message, each of which the network holds up
		comes  bool          // something does, as the last one is on its way
		still  time.Duration // how long that may be on its way once it has left
	}{
		"however long something was held up":   {2, true, 0},
		"however long something took to leave": {14, false, 5 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			there := make(chan *connection, 100)
			var silent atomic.Bool
			s := serve(t, func(c *connection) bool {
				there <- c
				return !silent.Load()
			})
			network := line{close: func() {}, write: func(data []byte) error {
				if len(data) > 1000 {
					time.Sleep(slow)
				}
				return nil
			}}
			n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.SetCustomDialer(network),
				nats.PingInterval(patience/2), nats.MaxPingsOutstanding(1), nats.ReconnectWait(time.Hour)))
			read(t, n.temperature)
			c := next(t, there)
			silent.Store(true)
			sent := make(chan error, 1)
			go func() { sent <- n.Send(t.Context(), &reading{Of: strings.Repeat("x", tc.pieces*(64<<10)-1000)}) }()
			if tc.comes {
				time.Sleep(time.Duration(tc.pieces)*slow - 50*time.Millisecond)
				_, err := fmt.Fprint(c, "+OK\r\n")
				require.NoError(t, err)
			}
			require.NoError(t, next(t, sent))
			last := time.Now()
			n.says(t, "temperature fails")
			require.InDelta(t, (patience + tc.still).Seconds(), time.Since(last).Seconds(), 0.4)
		})
	}
}

// wrapped is a connection that goes by way of another one, as each does that is encrypted.
type wrapped struct{ net.Conn }

func (w wrapped) NetConn() net.Conn { return w.Conn }

// wraps is a dialer for those.
type wraps struct{}

func (wraps) Dial(network, address string) (net.Conn, error) {
	c, err := net.Dial(network, address)
	return wrapped{c}, err
}

// The system goes on trying to send what was written on a connection that is closed. Once nothing moves
// any more it is not to, or that could arrive after what is sent on the next one.
func TestLeavesNothingToTheSystem(t *testing.T) {
	for name, how := range map[string]nats.Option{"as the driver connects": nil, "as the program does": nats.SetCustomDialer(wraps{})} {
		t.Run(name, func(t *testing.T) {
			lost, ended := make(chan struct{}), make(chan error, 1)
			s := serve(t, func(c *connection) bool {
				if c.pings == 3 {
					wait(t, lost)
					_, err := io.Copy(io.Discard, c)
					ended <- err
				}
				return true
			})
			n := open(t, natsdriver.New(s.Addr().String(), driver.JSON,
				nats.PingInterval(20*time.Millisecond), nats.MaxPingsOutstanding(1), nats.ReconnectWait(time.Hour), how))
			read(t, n.temperature)
			n.says(t, "temperature fails")
			close(lost)
			require.ErrorIs(t, next(t, ended), syscall.ECONNRESET)
		})
	}
}

// arrivals are the messages that come, as they travel.
type arrivals chan []byte

func (a arrivals) Deliver(m driver.Message) { a <- m.(driver.Encoded).Data }
func (a arrivals) Fail(error)               {}
func (a arrivals) Recover()                 {}

// What waits until the server has been told of everybody does not leave if the network breaks before
// that. It is not to try, either: whatever nats.go says then, somebody could have got it.
func TestSendsNothingOnceTheNetworkIsBroken(t *testing.T) {
	lose := make(chan struct{})
	s := serve(t, func(c *connection) bool {
		if c.n == 1 && c.pings == 1 {
			go func() { wait(t, lose); c.Close() }()
		}
		return true
	})
	var again atomic.Bool
	telling, breaks := make(chan struct{}, 1), make(chan struct{})
	network := line{close: func() {}, write: func(data []byte) error { // which writes one thing at a time
		if !again.Load() || !strings.HasPrefix(string(data), "SUB") {
			return nil
		}
		select {
		case <-breaks:
			time.Sleep(5 * time.Millisecond) // for each who comes after the first
			return nil
		default:
		}
		tell(telling)
		<-breaks
		return io.ErrClosedPipe
	}}
	n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, soon, silent, nats.SetCustomDialer(network)),
		"valve/1", "valve/2", "valve/3", "valve/4", "valve/5", "valve/6", "valve/7", "valve/8")
	again.Store(true)
	close(lose)
	next(t, telling)
	sent := make(chan error, 1)
	go func() { sent <- n.Send(t.Context(), &reading{}) }()
	time.Sleep(20 * time.Millisecond)
	close(breaks)
	require.ErrorIs(t, next(t, sent), threepio.ErrNotSent)
}

// slow is a reading that takes a while to decode.
type slow struct{ N int }

func (*slow) UnmarshalJSON([]byte) error {
	time.Sleep(time.Millisecond)
	return nil
}

// What has arrived before the connection was lost, or the server refused the subscription, can still
// be waiting to be decoded. It is no sign that anything works.
func TestNothingWorksOnceItFails(t *testing.T) {
	for name, fails := range map[string]func(c *connection){
		"without a connection": func(c *connection) { time.Sleep(20 * time.Millisecond); c.Close() },
		"if the server refuses it": func(c *connection) {
			_, _ = fmt.Fprint(c, "-ERR 'Permissions Violation for Subscription to \"temperature\"'\r\n")
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := serve(t, func(c *connection) bool {
				if c.subjects["temperature"] {
					_, _ = io.WriteString(c, "PONG\r\n"+strings.Repeat("MSG temperature 1 2\r\n{}\r\n", 200))
					fails(c)
				}
				return true
			})
			n := threepio.New(natsdriver.New(s.Addr().String(), driver.JSON, nats.ReconnectWait(time.Hour), silent))
			said := make(chan string, 1000)
			n.Hooks.Failing = func(threepio.Endpoint, error) { said <- "fails" }
			n.Hooks.Recovered = func(threepio.Endpoint) { said <- "works" }
			temperature := threepio.NewStream(n, threepio.Topic[slow]{Name: "temperature"})
			require.NoError(t, n.Open(t.Context()))
			defer n.Close()
			_, err := temperature.Subscribe(1)
			require.NoError(t, err)
			require.Equal(t, "fails", next(t, said))
			time.Sleep(300 * time.Millisecond) // which is longer than it takes to decode them all
			require.Empty(t, said)
		})
	}
}

// So can requests, just before the server refuses the procedure. Whoever has sent them waits for an answer, and
// gets it.
func TestAnswersWhatHasComeThoughItFails(t *testing.T) {
	const many = 50
	s := serve(t, func(c *connection) bool {
		if c.pings == 2 {
			_, _ = io.WriteString(c, "PONG\r\n"+strings.Repeat("MSG requests.valve 1 elsewhere 2\r\n{}\r\n", many)+
				"-ERR 'Permissions Violation for Subscription to \"requests.valve\" using queue \"servers\"'\r\n")
		}
		return true
	})
	for range 20 {
		answered := make(answers, many)
		d := natsdriver.New(s.Addr().String(), driver.JSON, silent)
		require.NoError(t, driver.DeclareServer(d, driver.Endpoint{Name: "valve"}, answered))
		require.NoError(t, d.Open(t.Context()))
		for range many {
			require.NoError(t, next(t, answered))
		}
		require.NoError(t, d.Close())
	}
}

// If the server refuses a procedure just as the program begins with a request, that is said to be a sign that
// the procedure works, as package driver has it. So it is said once more that it does not, but only if that is
// still so.
func TestSaysAgainThatAProcedureFails(t *testing.T) {
	const refuses = "-ERR 'Permissions Violation for Subscription to \"requests.valve\" using queue \"servers\"'\r\n"
	for name, tc := range map[string]struct {
		says        string // the server, once the program has a request, and it ends the connection if that is nothing
		first, then []error
	}{
		"it is refused":            {refuses, []error{nats.ErrPermissionViolation}, []error{nats.ErrPermissionViolation}},
		"it works":                 {"PONG\r\n", []error{nil}, nil},
		"it does so since, anyhow": {"", []error{nats.ErrDisconnected, nil}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			l := late{make(chan struct{}), make(chan struct{}), make(sink, 10)}
			s := serve(t, func(c *connection) bool {
				if c.n > 1 || c.pings != 2 {
					return true
				}
				_, _ = io.WriteString(c, "MSG requests.valve 1 elsewhere 2\r\n{}\r\n")
				wait(t, l.called)
				if tc.says == "" {
					c.Close()
				}
				_, _ = io.WriteString(c, tc.says)
				return tc.says == refuses
			})
			d := natsdriver.New(s.Addr().String(), driver.JSON, silent, soon)
			require.NoError(t, driver.DeclareServer(d, driver.Endpoint{Name: "valve"}, l))
			require.NoError(t, d.Open(t.Context()))
			for _, why := range tc.first {
				require.ErrorIs(t, next(t, l.sink), why)
			}
			require.Empty(t, l.sink)
			close(l.begins)
			for _, why := range tc.then {
				require.ErrorIs(t, next(t, l.sink), why)
			}
			require.NoError(t, d.Close())
			require.Empty(t, l.sink)
		})
	}
}

// late is a [driver.Handler] that is called, and begins only once it is to.
type late struct {
	called, begins chan struct{}
	sink
}

func (l late) Handle(ctx context.Context, _ driver.Message, answer driver.Answer) {
	close(l.called)
	<-l.begins
	_ = answer(ctx, &reading{}, nil)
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
			tell(asked)
			wait(t, answer)
		case c.pings == 3:
			tell(again)
			wait(t, know)
		}
		return true
	})
	n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, soon, nats.PingInterval(time.Hour)))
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

// It takes a while until the server has read of everybody who listens. A request that comes by then
// is answered. But none leaves, since the answer could come before anybody hears it.
func TestWhileTheServerLearnsWhoListens(t *testing.T) {
	const connections, procedures = 20, 50
	made, answered := make(chan *connection, 1), make(chan struct{}, 1)
	s := serve(t, func(c *connection) bool {
		switch c.pings {
		case 1:
			made <- c
		case 2:
			go func() { wait(t, answered); c.Close() }()
		}
		return true
	})
	var answers, tooEarly, tooLate atomic.Int32
	hears, others := false, false                                      // where answers go, and somebody else, on this connection
	network := line{close: func() {}, write: func(data []byte) error { // which writes one thing at a time
		switch what := strings.Fields(string(data)); {
		case len(what) == 0: // which nats.go does as well
		case what[0] == "CONNECT":
			hears, others = false, false
		case what[0] == "SUB":
			time.Sleep(100 * time.Microsecond)
			if strings.HasPrefix(what[1], "_INBOX.") {
				if hears = true; others {
					tooLate.Add(1)
				}
			} else {
				others = true
			}
			if what[1] == "requests.valve" {
				_, _ = fmt.Fprintf(<-made, "MSG requests.valve %s elsewhere 2\r\n{}\r\n", what[3])
			}
		case what[0] == "PUB" && what[1] == "elsewhere":
			answers.Add(1)
			tell(answered)
		case what[0] == "PUB" && !hears:
			tooEarly.Add(1)
		}
		return nil
	}}
	n := threepio.New(natsdriver.New(s.Addr().String(), driver.JSON, soon, nats.SetCustomDialer(network)))
	echo := func(_ context.Context, r *reading) (*reading, error) { return r, nil }
	threepio.Handle(n, threepio.Procedure[reading, reading]{Name: "valve"}, echo)
	for i := range procedures {
		threepio.Handle(n, threepio.Procedure[reading, reading]{Name: fmt.Sprint("valve/", i)}, echo)
	}
	roof := threepio.NewClient(n, threepio.Procedure[reading, reading]{Name: "roof"}, 10*time.Millisecond)
	require.NoError(t, n.Open(t.Context()))
	var calling sync.WaitGroup
	defer calling.Wait()
	defer n.Close()
	for range 10 {
		calling.Go(func() {
			for err := error(nil); !errors.Is(err, threepio.ErrClosed); {
				_, err = roof.Call(t.Context(), &reading{})
			}
		})
	}
	require.Eventually(t, func() bool { return answers.Load() >= connections }, 10*time.Second, time.Millisecond)
	require.Zero(t, tooEarly.Load())
	require.Zero(t, tooLate.Load(), "a server may not allow all of them, and then there would be no answers at all")
}

// A connection can be lost before the server has said that it knows of a subscription, or just as
// it says so. The driver then has nothing to say but that.
func TestLostBeforeTheServerKnows(t *testing.T) {
	const times = 50 // since either can be first: that it is lost, or that there is no answer
	for name, answers := range map[string]int{"which has yet to answer": 0, "or just as it does": 2} {
		t.Run(name, func(t *testing.T) {
			var lost atomic.Int32
			s := serve(t, func(c *connection) bool {
				if !c.subjects["temperature"] || lost.Load() >= times {
					return true
				}
				if c.published++; c.published < answers { // so it is asked once more
					_, _ = fmt.Fprint(c, "-ERR 'Permissions Violation for Publish to \"elsewhere\"'\r\n")
					return true
				}
				if answers > 0 {
					_, _ = fmt.Fprint(c, "PONG\r\n")
				}
				lost.Add(1)
				c.Close()
				return false
			})
			n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, soon, silent))
			read(t, n.temperature)
			n.says(t, "temperature fails")
			require.Eventually(t, func() bool { return lost.Load() >= times }, 10*time.Second, time.Millisecond)
			require.NoError(t, n.close())
		})
	}
}

// hesitant is a sink that takes its time to hear that the connection is lost.
type hesitant struct {
	sink
	ready <-chan struct{}
}

func (h hesitant) Fail(err error) {
	h.sink.Fail(err)
	<-h.ready
}

// Whoever takes a while to hear of one thing hears of the next after that, but not of what is over by
// then. Nobody else has to wait for it.
func TestTellsOneThingAfterAnother(t *testing.T) {
	lose := make(chan struct{})
	s := serve(t, func(c *connection) bool {
		if c.pings == 1 {
			go func() { wait(t, lose); c.Close() }()
		}
		return true
	})
	d := natsdriver.New(s.Addr().String(), driver.JSON, soon)
	receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "temperature"}, driver.Reading{})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	ready := make(chan struct{})
	slow, other := hesitant{make(sink, 10), ready}, make(sink, 10)
	for _, s := range []driver.Sink{slow, other} {
		_, err := receive(s)
		require.NoError(t, err)
	}
	require.NoError(t, next(t, slow.sink))
	require.NoError(t, next(t, other))
	for range 3 {
		lose <- struct{}{}
		require.Error(t, next(t, other))
		require.NoError(t, next(t, other))
	}
	require.Error(t, next(t, slow.sink))
	require.Empty(t, slow.sink)
	close(ready)
	require.Error(t, next(t, slow.sink))
	require.NoError(t, next(t, slow.sink))
	time.Sleep(20 * time.Millisecond)
	require.Empty(t, slow.sink)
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

// busy is a sink whose decoder subscribes to something itself, once the connection is lost.
type busy struct {
	sink
	decoding chan struct{}
	lost     <-chan struct{}
	receive  func()
}

func (b busy) Deliver(driver.Message) {
	tell(b.decoding)
	<-b.lost
	b.receive()
}

// A decoder has no business to use the transport. If it does, that is no reason for anybody else to
// wait.
func TestADecoderThatSubscribes(t *testing.T) {
	lose := make(chan struct{})
	s := serve(t, func(c *connection) bool {
		switch {
		case c.n == 1 && c.pings == 1:
			go func() { wait(t, lose); c.Close() }()
		case c.n == 1 && c.subjects["temperature"]:
			_, _ = fmt.Fprint(c, "MSG temperature 1 2\r\n{}\r\n")
		}
		return true
	})
	d := natsdriver.New(s.Addr().String(), driver.JSON, nats.ReconnectWait(time.Hour))
	receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "temperature"}, driver.Reading{})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()

	lost, subscribed, others := make(chan struct{}), make(chan error, 1), make(sink, 1)
	b := busy{make(sink, 10), make(chan struct{}, 1), lost, func() { _, err := receive(others); subscribed <- err }}
	_, err = receive(b)
	require.NoError(t, err)
	next(t, b.decoding)
	close(lose)
	time.Sleep(50 * time.Millisecond) // the driver knows
	close(lost)
	require.NoError(t, next(t, subscribed))
	require.ErrorIs(t, next(t, others), nats.ErrDisconnected)
}

// Neither whoever begins to read nor whoever ends that has to wait for the network, nor does Close
// if there is no connection.
func TestWaitsForNobody(t *testing.T) {
	soon := func(t *testing.T, f func()) {
		t.Helper()
		begun := time.Now()
		f()
		require.Less(t, time.Since(begun), 500*time.Millisecond)
	}
	t.Run("who is to connect", func(t *testing.T) {
		lose, dialing := make(chan struct{}), make(chan struct{}, 1)
		s := serve(t, func(c *connection) bool {
			if c.pings == 1 {
				go func() { wait(t, lose); c.Close() }()
			}
			return true
		})
		var again atomic.Bool
		d := natsdriver.New(s.Addr().String(), driver.JSON, nats.ReconnectWait(0), nats.SetCustomDialer(dialer(func() error {
			if again.Swap(true) {
				tell(dialing)
				<-t.Context().Done()
			}
			return t.Context().Err()
		})))
		receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "temperature"}, driver.Reading{})
		require.NoError(t, err)
		require.NoError(t, d.Open(t.Context()))
		first, err := receive(make(sink))
		require.NoError(t, err)
		close(lose)
		next(t, dialing)
		soon(t, func() { require.NoError(t, first()) })
		told := make(sink, 1)
		soon(t, func() { _, err = receive(told) })
		require.NoError(t, err)
		require.ErrorIs(t, next(t, told), nats.ErrDisconnected)
		soon(t, func() { require.NoError(t, d.Close()) })
	})
	t.Run("who is to write", func(t *testing.T) {
		s := serve(t, func(*connection) bool { return true })
		writing, mended := make(chan struct{}, 1), make(chan struct{})
		network := line{close: func() {}, write: func(data []byte) error {
			if strings.HasPrefix(string(data), "PUB") {
				tell(writing)
				<-mended
			}
			return nil
		}}
		n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.SetCustomDialer(network)))
		defer close(mended)
		temperature := read(t, n.temperature)
		go func() { _ = n.Send(t.Context(), &reading{}) }()
		next(t, writing)
		soon(t, func() { require.NoError(t, temperature.Close()) })
		soon(t, func() { read(t, n.humidity) })
	})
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

// What a program sends does not overtake that it has subscribed before, or it would miss what comes
// of it. It does not wait until the server has answered for that, though, nor for whoever subscribes
// later.
func TestNothingOvertakesASubscription(t *testing.T) {
	answer := make(chan struct{})
	s := serve(t, func(c *connection) bool {
		if c.subjects["temperature"] {
			wait(t, answer)
		}
		return true
	})
	var overtaken atomic.Int32
	hears := false                                                     // the program
	network := line{close: func() {}, write: func(data []byte) error { // which writes one thing at a time
		switch what := strings.Fields(string(data)); {
		case len(what) == 0: // which nats.go does as well
		case what[0] == "SUB":
			time.Sleep(100 * time.Microsecond)
			hears = hears || what[1] == "temperature"
		case what[0] == "UNSUB":
			hears = false
		case what[0] == "PUB" && !hears:
			overtaken.Add(1)
		}
		return nil
	}}
	n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.SetCustomDialer(network)))
	for range 200 {
		sub, sent := read(t, n.temperature), make(chan error, 1)
		go func() { sent <- n.Send(t.Context(), &reading{}) }()
		runtime.Gosched()
		later := read(t, n.humidity)
		require.NoError(t, next(t, sent))
		require.NoError(t, sub.Close())
		require.NoError(t, later.Close())
	}
	close(answer)
	require.Zero(t, overtaken.Load())
}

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
	read(t, n.temperature)
	isAsked(1)
	for range 100 {
		require.NoError(t, read(t, n.humidity).Close())
	}
	read(t, n.humidity)
	isAsked(1)
	close(answer)
	isAsked(2)
	require.NoError(t, read(t, n.humidity).Close()) // who is not the last to read it
	isAsked(2)
}

// However much goes wrong all the time, such as with what the program may not send, whoever subscribes hears
// that this works.
func TestSaysWhoWorksWhileMuchGoesWrong(t *testing.T) {
	const elsewhere = "-ERR 'Permissions Violation for Publish to \"elsewhere\"'\r\n"
	s := serve(t, func(c *connection) bool {
		if c.pings == 1 {
			return true
		}
		_, _ = io.WriteString(c, elsewhere+"PONG\r\n"+strings.Repeat(elsewhere, c.pings%5)) // as the driver hears of the answer
		return false
	})
	d := natsdriver.New(s.Addr().String(), driver.JSON, silent)
	receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "temperature"}, driver.Reading{})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	for range 2000 {
		told := make(sink, 1)
		stop, err := receive(told)
		require.NoError(t, err)
		require.NoError(t, next(t, told))
		require.NoError(t, stop())
	}
}

// What has gone wrong is not kept, however much that is. A program may go on to send what it may not. As
// long as the server is asked who may subscribe, it is of interest.
func TestForgetsWhatWentWrong(t *testing.T) {
	asked, answer := make(chan struct{}), make(chan struct{})
	s := serve(t, func(c *connection) bool {
		if c.subjects["temperature"] {
			tell(asked)
			wait(t, answer)
		}
		return true
	})
	connected := make(chan *nats.Conn, 1)
	d := natsdriver.New(s.Addr().String(), driver.JSON, silent, nats.ConnectHandler(func(nc *nats.Conn) { connected <- nc }))
	receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "temperature"}, driver.Reading{})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	defer close(answer)
	nc := next(t, connected)
	for range 2 {
		for name, asks := range map[string]bool{"while the server is asked": true, "while it is not": false} {
			told := make(sink, 1)
			if asks {
				_, err := receive(told)
				require.NoError(t, err)
				next(t, asked)
			}
			var wrong []weak.Pointer[net.OpError]
			for range 100 {
				err := &net.OpError{Op: "dial", Err: io.EOF}
				nc.ErrorHandler()(nc, nil, err)
				wrong = append(wrong, weak.Make(err))
			}
			if asks {
				answer <- struct{}{}
				require.NoError(t, next(t, told))
			}
			require.Eventually(t, func() bool {
				runtime.GC()
				return !slices.ContainsFunc(wrong, func(w weak.Pointer[net.OpError]) bool { return w.Value() != nil })
			}, 5*time.Second, time.Millisecond, name)
		}
	}
}

// nats.go passes on what has gone wrong from one goroutine, and that the server has answered from
// another. If a lot has, the first takes longer. Nobody is said to work who is refused then.
func TestSaysWhoIsRefusedHoweverLate(t *testing.T) {
	const (
		elsewhere = "-ERR 'Permissions Violation for Publish to \"elsewhere\"'\r\n"
		bad       = "HMSG temperature 1 5 7\r\nwrong{}\r\n" // whose header is not one, which is the same error each time
		tooMany   = "-ERR 'maximum subscriptions exceeded'\r\n"
	)
	for name, tc := range map[string]struct {
		before, says string // the server, before anybody reads humidity, and as somebody does
		why          error
		first        bool // that is what whoever reads it is told first
	}{
		"which one it is": {"", "-ERR 'Permissions Violation for Subscription to \"humidity\"'\r\n", nats.ErrPermissionViolation, true},
		// The driver cannot tell that nats.go has yet to pass that on, but it does hear of it.
		"or that there are too many, among what it has said before": {bad, tooMany + tooMany + tooMany + bad, nats.ErrMaxSubscriptionsExceeded, false},
	} {
		t.Run(name, func(t *testing.T) {
			said := false
			s := serve(t, func(c *connection) bool {
				switch {
				case c.pings == 2:
					_, _ = io.WriteString(c, tc.before)
				case c.subjects["humidity"] && !said:
					said = true
					_, _ = io.WriteString(c, strings.Repeat(elsewhere, 3000)+tc.says)
				}
				return true
			})
			d := natsdriver.New(s.Addr().String(), driver.JSON, silent)
			receive := map[string]driver.Receive{}
			for _, name := range []string{"temperature", "humidity"} {
				var err error
				receive[name], err = driver.DeclareSubscriber(d, driver.Endpoint{Name: name}, driver.Reading{})
				require.NoError(t, err)
			}
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			for range 300 { // or it would not take long to see who is meant
				told := make(sink, 1)
				_, err := receive["temperature"](told)
				require.NoError(t, err)
				require.NoError(t, next(t, told))
			}
			told := make(sink, 10)
			_, err := receive["humidity"](told)
			require.NoError(t, err)
			why := next(t, told)
			if why == nil && !tc.first {
				why = next(t, told)
			}
			require.ErrorIs(t, why, tc.why)
			time.Sleep(50 * time.Millisecond)
			require.Empty(t, told)
		})
	}
}

// A server can refuse a subscription and leave the connection. Then this one fails and no other
// does, however long the program takes to hear of it, and the next connection may let it in.
func TestSaysWhoIsRefused(t *testing.T) {
	lose, heard := make(chan struct{}), make(chan struct{})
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
	n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, soon,
		nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) { wait(t, heard) })), "valve")
	defer close(heard)
	read(t, n.temperature)
	read(t, n.humidity)
	quiet := func() {
		t.Helper()
		time.Sleep(50 * time.Millisecond)
		require.Empty(t, n.said)
	}

	lose <- struct{}{}
	n.says(t, "temperature fails", "humidity fails", "valve fails", "temperature works")
	quiet()

	lose <- struct{}{}
	n.says(t, "temperature fails", "temperature works", "humidity works", "valve works")
}

// A server that refuses a subscription because there are too many does not say which. So it
// can be any that it has yet to answer for, and what it answers then says nothing any more.
func TestSaysWhoMayBeRefused(t *testing.T) {
	lose, asked, made := make(chan struct{}), make(chan struct{}, 1), make(chan *connection, 1)
	refused := 0 // on so many connections, once each
	s := serve(t, func(c *connection) bool {
		switch {
		case c.pings == 1 && c.n < 3:
			go func() { wait(t, lose); c.Close() }()
		case c.subjects["humidity"] && c.n < 3 && refused < c.n:
			refused++
			_, _ = fmt.Fprint(c, "-ERR 'maximum subscriptions exceeded'\r\n"+
				"-ERR 'Permissions Violation for Publish to \"elsewhere\"'\r\n")
			if c.n == 2 {
				made <- c
				tell(asked)
			}
		}
		return true
	})
	n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, soon, silent))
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

	// Whoever hears something is not the one.
	c := next(t, made)
	time.Sleep(20 * time.Millisecond) // both have been told by then
	for id := range 10 {              // whichever theirs are
		_, _ = fmt.Fprintf(c, "MSG greenhouse %d 2\r\n{}\r\n", id)
	}
	n.says(t, "temperature works", "humidity works")

	lose <- struct{}{}
	n.says(t, "temperature fails", "humidity fails", "temperature works", "humidity works")
}

// What has gone wrong on a connection says nothing of those who subscribe after that. Nor does
// anything else that goes wrong hide that the server has refused somebody, even if nats.go says
// the same of it as the last time.
func TestSaysWhoWorksAfterSomethingWentWrong(t *testing.T) {
	const (
		elsewhere = "-ERR 'Permissions Violation for Publish to \"elsewhere\"'\r\n" // which has nobody fail
		bad       = "HMSG temperature 1 5 7\r\nwrong{}\r\n"                         // whose header is not one
	)
	for name, says := range map[string]string{
		"somebody is refused":                 "-ERR 'Permissions Violation for Subscription to \"humidity\"'\r\n",
		"one is refused, and then a message":  "-ERR 'Permissions Violation for Subscription to \"humidity\"'\r\n" + elsewhere,
		"one is refused, and a header is bad": bad + "-ERR 'Permissions Violation for Subscription to \"humidity\"'\r\n" + bad,
	} {
		t.Run(name, func(t *testing.T) {
			s := serve(t, func(c *connection) bool {
				if c.subjects["humidity"] {
					_, _ = fmt.Fprint(c, elsewhere+says)
					delete(c.subjects, "humidity")
				} else if c.pings > 1 {
					time.Sleep(50 * time.Millisecond) // for so long nats.go can pass that on, as on a network
				}
				return true
			})
			connected := make(chan *nats.Conn, 1)
			d := natsdriver.New(s.Addr().String(), driver.JSON, silent, nats.ConnectHandler(func(nc *nats.Conn) { connected <- nc }))
			reads := map[string]driver.Receive{}
			for _, name := range []string{"humidity", "temperature"} {
				var err error
				reads[name], err = driver.DeclareSubscriber(d, driver.Endpoint{Name: name}, driver.Reading{})
				require.NoError(t, err)
			}
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			hears := func(name string) error {
				t.Helper()
				told := make(sink, 1)
				_, err := reads[name](told)
				require.NoError(t, err)
				return next(t, told)
			}
			for range 2 {
				require.NoError(t, hears("temperature"))
				require.ErrorIs(t, hears("humidity"), nats.ErrPermissionViolation)
				// Its other packages, such as the one for JetStream, tell what goes wrong with them in this way.
				// nats.go does not have that for its last error.
				nc := next(t, connected)
				for range 2 {
					nc.ErrorHandler()(nc, nil, io.ErrUnexpectedEOF)
				}
				connected <- nc
			}
		})
	}
}

// A procedure whose program finds nobody there at first is served once the server knows, and
// not before.
func TestServesOnceTheServerKnows(t *testing.T) {
	asked, answer := make(chan struct{}, 1), make(chan struct{})
	s := serve(t, func(c *connection) bool {
		switch {
		case c.n == 1:
			c.Close()
		case c.pings == 2:
			tell(asked)
			wait(t, answer)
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
