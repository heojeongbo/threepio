package mqttdriver_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio/examples/brokers/mqttdriver"
)

// at has a program connect to one of these.
func at(addresses ...string) func(cfg *autopaho.ClientConfig) {
	return func(cfg *autopaho.ClientConfig) {
		cfg.ServerUrls = nil
		for _, address := range addresses {
			u, err := url.Parse(address)
			if err != nil {
				panic(err)
			}
			cfg.ServerUrls = append(cfg.ServerUrls, u)
		}
	}
}

func TestOpen(t *testing.T) {
	const nobody = "127.0.0.1:1"
	// once has a program say where the broker is as one did once.
	once := func(cfg *autopaho.ClientConfig) { cfg.BrokerUrls, cfg.ServerUrls = cfg.ServerUrls, nil }
	t.Run("fails without an address", func(t *testing.T) {
		n := threepio.New(mqttdriver.New(autopaho.ClientConfig{}, driver.JSON))
		require.Error(t, n.Open(t.Context()))
		require.NoError(t, n.Close())
	})
	t.Run("fails if no address is of use", func(t *testing.T) {
		const other = "unix:///tmp/broker"
		for _, address := range []string{
			"localhost:1883", "http://broker:80", "mqtt://broker", "mqtt://broker:", "mqtt://broker:0", "mqtt://broker:65536",
			"ws:///broker", "ws://broker:", "ws://broker:0", "wss://broker:65536",
		} {
			for _, d := range []driver.Driver{program(nobody, at(address, other)), program(nobody, at(address, other), once)} {
				err := d.Open(t.Context())
				require.ErrorContains(t, err, address)
				require.ErrorContains(t, err, other)
				require.NoError(t, d.Close())
			}
		}
	})
	t.Run("takes one that may be of use", func(t *testing.T) {
		for _, address := range []string{"mqtt://:1", "ws://:1/mqtt", "ws://broker.invalid/mqtt", "ws://[::1]", "wss://[::1]/mqtt"} {
			d := program(nobody, at(address))
			require.NoError(t, d.Open(t.Context()), address)
			require.NoError(t, d.Close())
		}
	})
	t.Run("leaves the address to a program that connects by itself", func(t *testing.T) {
		b := listen(t, "127.0.0.1:0")
		b.serve(t)
		d := program(b.Addr().String(), over(good, func(autopaho.ClientConfig) error { return nil }), func(cfg *autopaho.ClientConfig) {
			cfg.ServerUrls[0].Scheme = "wire"
		})
		send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "door"})
		require.NoError(t, err)
		require.NoError(t, d.Open(t.Context()))
		defer d.Close()
		require.NoError(t, send(t.Context(), &reading{}))
	})
	t.Run("tries each address", func(t *testing.T) {
		b := listen(t, "127.0.0.1:0")
		b.serve(t)
		each := at("http://broker:80", "mqtt://"+nobody, "mqtt://"+b.Addr().String())
		for _, d := range []driver.Driver{program(nobody, each), program(nobody, each, once)} {
			send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "door"})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			require.NoError(t, send(t.Context(), &reading{}))
			require.NoError(t, d.Close())
		}
	})
	t.Run("gives up with its context", func(t *testing.T) {
		silent := listen(t, "127.0.0.1:0") // it takes the connection, and that is all
		defer silent.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		d := program(silent.Addr().String())
		require.ErrorIs(t, d.Open(ctx), context.DeadlineExceeded)
		require.NoError(t, d.Close())
	})
	t.Run("has the broker keep nothing of a program that is gone", func(t *testing.T) {
		b := listen(t, "127.0.0.1:0")
		connects := make(chan *packets.Connect, 1)
		b.connect = func(_ int, who *packets.Connect) { connects <- who }
		b.serve(t)
		d := program(b.Addr().String(), func(cfg *autopaho.ClientConfig) { cfg.SessionExpiryInterval = 60 })
		require.NoError(t, d.Open(t.Context()))
		defer d.Close()
		who := next(t, connects)
		require.True(t, who.CleanStart)
		if keep := who.Properties.SessionExpiryInterval; keep != nil {
			require.Zero(t, *keep)
		}
	})
}

// Whoever hears that a program is open can call it, and hears that as soon as they can.
func TestOpenReturnsOnceTheBrokerKnows(t *testing.T) {
	var answered atomic.Bool
	b := listen(t, "127.0.0.1:0")
	b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
		time.Sleep(20 * time.Millisecond)
		answered.Store(true)
		return granted(n, ask, c)
	}
	b.serve(t)
	n := threepio.New(program(b.Addr().String(), func(cfg *autopaho.ClientConfig) { cfg.PacketTimeout = time.Hour }))
	defer n.Close()
	threepio.Handle(n, threepio.Procedure[reading, reading]{Name: "greenhouse/valve/set"},
		func(_ context.Context, r *reading) (*reading, error) { return r, nil })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, n.Open(ctx))
	require.True(t, answered.Load())
}

// But a broker may never answer, or end the connection instead.
func TestOpenDoesNotWaitForGood(t *testing.T) {
	serves := func(t *testing.T, b *broker, timeout time.Duration) driver.Driver {
		t.Helper()
		b.serve(t)
		d := program(b.Addr().String(), func(cfg *autopaho.ClientConfig) { cfg.PacketTimeout = timeout })
		require.NoError(t, driver.DeclareServer(d, driver.Endpoint{Name: "valve"}, handler{func() {}, func() {}}))
		return d
	}
	t.Run("if there is no answer", func(t *testing.T) {
		b := listen(t, "127.0.0.1:0")
		b.subscribe = func(int, *packets.Subscribe, net.Conn) (byte, bool) { return 0, false }
		d := serves(t, b, 20*time.Millisecond)
		send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "door"})
		require.NoError(t, err)
		require.NoError(t, d.Open(t.Context()))
		defer d.Close()
		next(t, b.asked)
		require.NoError(t, send(t.Context(), &reading{}))
		next(t, b.got)
	})
	t.Run("if there is no connection any more", func(t *testing.T) {
		b := listen(t, "127.0.0.1:0")
		b.asked = make(chan struct{}, 10_000)
		b.subscribe = func(_ int, _ *packets.Subscribe, c net.Conn) (byte, bool) { c.Close(); return 0, false }
		d := serves(t, b, time.Hour)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		require.NoError(t, d.Open(ctx))
		require.NoError(t, d.Close())
	})
}

// The driver says how soon a network is given up that has gone quiet, unless the program does.
func TestSettings(t *testing.T) {
	for name, tc := range map[string]struct {
		says             func(cfg *autopaho.ClientConfig)
		connects, answer time.Duration
		keepAlive        uint16
	}{
		"of the driver": {func(cfg *autopaho.ClientConfig) { cfg.ConnectTimeout, cfg.PacketTimeout = 0, 0 }, 2 * time.Second, 10 * time.Second, 5},
		"of the program": {func(cfg *autopaho.ClientConfig) {
			cfg.ConnectTimeout, cfg.PacketTimeout, cfg.KeepAlive = time.Minute, time.Hour, 60
		}, time.Minute, time.Hour, 60},
	} {
		t.Run(name, func(t *testing.T) {
			var got autopaho.ClientConfig
			d := program("127.0.0.1:1", tc.says, over(good, func(cfg autopaho.ClientConfig) error { got = cfg; return io.EOF }))
			require.NoError(t, d.Open(t.Context()))
			require.NoError(t, d.Close())
			require.Equal(t, tc.connects, got.ConnectTimeout)
			require.Equal(t, tc.answer, got.PacketTimeout)
			require.Equal(t, tc.keepAlive, got.KeepAlive)
		})
	}
}

// Whatever comes from the broker says that it is there. If nothing does for longer than it would wait
// itself, it is not, whatever the network still takes, and however busy the machine is with that. The
// connection need not know of deadlines.
func TestNoticesWhetherTheBrokerIsThere(t *testing.T) {
	for name, tc := range map[string]struct {
		keepAlive uint16  // as the program says
		instead   *uint16 // as the broker says
		answers   bool    // it does to each ping, and has nothing else to say
		comes     bool    // or something else does now and then
		stuck     bool    // the network takes nothing any more
	}{
		"it is if it answers":              {1, nil, true, false, false},
		"even if it need not know":         {1, new(uint16(0)), true, false, false},
		"it is if something comes":         {1, nil, false, true, false},
		"it is not if nothing does":        {1, nil, false, false, false},
		"nor if the network takes nothing": {1, nil, false, false, true},
		"nor if the broker says how soon":  {3600, new(uint16(1)), false, false, false},
		"nor if it does not care about it": {1, new(uint16(0)), false, false, false},
		"nor if it would wait for ages":    {1, new(uint16(3600)), false, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := listen(t, "127.0.0.1:0")
			b.got = make(chan *packets.Publish, 1000)
			b.takes.ServerKeepAlive = tc.instead
			b.heard = func(p *packets.ControlPacket, c net.Conn) {
				for range 20 {
					if p.Type != packets.PINGREQ || tc.answers {
						return
					}
					time.Sleep(100 * time.Millisecond)
					if tc.comes {
						_, _ = (&packets.Publish{Topic: temperature.Name, Properties: &packets.Properties{}}).WriteTo(c)
					}
				}
			}
			b.serve(t)
			ended := make(chan struct{})
			network := line{close: sync.OnceFunc(func() { close(ended) }), write: func(data []byte) error {
				if tc.stuck && begins(data, packets.PINGREQ) {
					<-ended
				}
				time.Sleep(2 * time.Millisecond)
				return nil
			}}
			attempts := make(chan struct{}, 100)
			d := program(b.Addr().String(), func(cfg *autopaho.ClientConfig) { cfg.KeepAlive = tc.keepAlive },
				over(network, func(autopaho.ClientConfig) error { attempts <- struct{}{}; return nil }))
			send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "door"})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			ctx, cancel := context.WithCancel(t.Context())
			var sending sync.WaitGroup
			defer sending.Wait()
			defer cancel()
			sending.Go(func() {
				for ctx.Err() == nil {
					_ = send(ctx, &reading{})
					time.Sleep(50 * time.Millisecond)
				}
			})
			next(t, attempts)
			if !tc.answers && !tc.comes {
				next(t, attempts)
				return
			}
			time.Sleep(3 * time.Second)
			require.Empty(t, attempts)
		})
	}
}

// of is a codec for messages of so many bytes.
type of struct{}

func (of) Marshal(v any) ([]byte, error) { return make([]byte, v.(int)), nil }
func (of) Unmarshal([]byte, any) error   { return nil }

// That something leaves says nothing of the broker, however much it is. If the network was slow to take
// it, some of that is still on its way, but for so long and no longer. And once the broker has said
// something, it does not matter any more how long the network had held something up until then.
func TestNoticesSoonThatNothingComes(t *testing.T) {
	t.Parallel()
	const patience, slow = 1500 * time.Millisecond, 500 * time.Millisecond
	for name, tc := range map[string]struct {
		pieces int           // of something large, each of which the network holds up
		comes  bool          // something does, as the last one is on its way
		still  time.Duration // how long that may be on its way once it has left
	}{
		"however much leaves":                  {0, false, 0},
		"however long something was held up":   {2, true, 0},
		"however long something took to leave": {14, false, 5 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			there := make(chan net.Conn, 100)
			b := listen(t, "127.0.0.1:0")
			b.silent.Store(true)
			b.heard = func(p *packets.ControlPacket, c net.Conn) {
				switch p.Type {
				case packets.CONNECT:
					there <- c
				case packets.PUBLISH:
					_, _ = io.Copy(io.Discard, c) // or it would be slower than the program
				}
			}
			b.serve(t)
			network := line{close: func() {}, write: func(data []byte) error {
				if len(data) > 1000 {
					time.Sleep(slow)
				}
				return nil
			}}
			d := speaking(of{}, b.Addr().String(), func(cfg *autopaho.ClientConfig) { cfg.KeepAlive = 1 },
				over(network, func(autopaho.ClientConfig) error { return nil }))
			send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "door"})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			c, left := next(t, there), make(chan struct{})
			ctx, cancel := context.WithCancel(t.Context())
			var sending sync.WaitGroup
			defer sending.Wait()
			defer cancel()
			sending.Go(func() {
				if tc.pieces > 0 {
					_ = send(ctx, tc.pieces*(64<<10)-1000)
				}
				close(left)
				for send(ctx, 1) == nil {
				}
			})
			if tc.comes {
				time.Sleep(time.Duration(tc.pieces)*slow - 50*time.Millisecond)
				_, err := (&packets.Publish{Topic: temperature.Name, Properties: &packets.Properties{}}).WriteTo(c)
				require.NoError(t, err)
			}
			next(t, left)
			last := time.Now()
			next(t, there)
			require.InDelta(t, (patience + tc.still).Seconds(), time.Since(last).Seconds(), 0.5)
		})
	}
}

// The system goes on trying to send what was written on a connection that is closed. Once nothing moves
// any more it is not to, or that could arrive after what is sent on the next one.
func TestLeavesNothingToTheSystem(t *testing.T) {
	server, trusts := identity()
	for scheme, encrypted := range map[string]bool{"mqtt": false, "mqtts": true, "ws": false, "wss": true} {
		t.Run(scheme, func(t *testing.T) {
			t.Parallel()
			b := listen(t, "127.0.0.1:0")
			address := b.Addr().String()
			if encrypted {
				b.Listener = tls.NewListener(b.Listener, server)
			}
			if strings.HasPrefix(scheme, "ws") {
				b.Listener = upgrade(t, b.Listener, func(*http.Request) {})
			}
			lost, ended := make(chan struct{}), make(chan error, 1)
			b.heard = func(p *packets.ControlPacket, c net.Conn) {
				if p.Type != packets.PINGREQ {
					return
				}
				wait(t, lost)
				for of, ok := c.(interface{ NetConn() net.Conn }); ok; of, ok = c.(interface{ NetConn() net.Conn }) {
					c = of.NetConn() // which says how it ends, whatever goes by it
				}
				_, err := io.Copy(io.Discard, c)
				ended <- err
			}
			b.serve(t)
			n := threepio.New(program(address, func(cfg *autopaho.ClientConfig) {
				cfg.ServerUrls[0].Scheme, cfg.TlsCfg, cfg.KeepAlive = scheme, trusts, 1
				cfg.ReconnectBackoff = autopaho.NewConstantBackoff(time.Hour)
			}))
			reads, said := threepio.NewStream(n, temperature), hear(n)
			require.NoError(t, n.Open(t.Context()))
			defer n.Close()
			_, err := reads.Subscribe(1)
			require.NoError(t, err)
			require.Equal(t, "failing", next(t, said))
			close(lost)
			require.ErrorIs(t, next(t, ended), syscall.ECONNRESET)
		})
	}
}

// lame is a connection on which about 400 KB go in a second, either way.
type lame struct{ net.Conn }

func (l lame) Read(data []byte) (int, error) {
	time.Sleep(10 * time.Millisecond)
	return l.Conn.Read(data[:min(len(data), 4<<10)])
}

func (l lame) Write(data []byte) (int, error) {
	time.Sleep(time.Duration(len(data)) * time.Second / 400_000)
	return l.Conn.Write(data)
}

// However much there is to bring on a slow network, the connection is there for as long as something
// moves on it. An answer of the broker comes after all that it has sent before, and once it has read all
// that the program has. Some of that is still on its way when it has left, and takes as long again.
func TestASlowNetworkIsNoneThatStandsStill(t *testing.T) {
	const megabyte = 1_000_000 // which takes 2.5 seconds, and nothing may come for 1.5
	photo := func(size int) *string { return new(strings.Repeat("x", size)) }
	for name, tc := range map[string]struct{ comes, sent, kept int }{ // so many messages
		"while something comes":                 {comes: 1},
		"while something leaves":                {sent: 1},
		"while the broker is told what is kept": {kept: 10},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var connections atomic.Int32
			var there atomic.Bool
			b := listen(t, "127.0.0.1:0")
			b.connect = func(n int, _ *packets.Connect) { connections.Store(int32(n)) }
			b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
				for range tc.comes {
					send(c, ask, packets.Publish{Topic: temperature.Name, Payload: make([]byte, megabyte)})
				}
				return granted(n, ask, c)
			}
			b.heard = func(p *packets.ControlPacket, _ net.Conn) {
				if m, ok := p.Content.(*packets.Publish); ok && len(m.Payload) > megabyte {
					time.Sleep(2 * time.Second)
				}
			}
			b.serve(t)
			d := program(b.Addr().String(), func(cfg *autopaho.ClientConfig) {
				cfg.KeepAlive, cfg.PacketTimeout = 1, time.Second
				cfg.AttemptConnection = func(_ context.Context, _ autopaho.ClientConfig, u *url.URL) (net.Conn, error) {
					if !there.Load() {
						return nil, io.EOF
					}
					c, err := net.Dial("tcp", u.Host)
					return lame{c}, err
				}
			})
			receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: temperature.Name}, driver.Reading{})
			require.NoError(t, err)
			publisher := func(ep driver.Endpoint) driver.Send {
				t.Helper()
				send, err := driver.DeclarePublisher(d, ep)
				require.NoError(t, err)
				return send
			}
			var kept []driver.Send
			for i := range tc.kept {
				kept = append(kept, publisher(driver.Endpoint{Name: fmt.Sprintf("photo/%d", i), Retained: true}))
			}
			sent := publisher(driver.Endpoint{Name: "photo"})
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			for _, send := range kept {
				require.NoError(t, send(t.Context(), photo(megabyte/tc.kept)))
			}
			told := make(sink, 10)
			_, err = receive(told)
			require.NoError(t, err)
			there.Store(true)
			for next(t, told) != nil {
			}

			require.NoError(t, sent(t.Context(), photo(1)))
			if tc.kept > 0 {
				require.Less(t, len(b.got), tc.kept, "it has its turn")
			}
			for range tc.sent {
				require.NoError(t, sent(t.Context(), photo(megabyte)))
			}
			for range tc.kept + 1 + tc.sent {
				next(t, b.got)
			}
			time.Sleep(time.Second)
			require.Empty(t, told)
			require.Equal(t, int32(1), connections.Load())
		})
	}
}

// A broker can end a connection as soon as it is there, and each one after that. It does if another
// program goes by the same name, which connects again as well.
func TestWaitsBetweenAttempts(t *testing.T) {
	const pause = 300 * time.Millisecond
	constantly := func(cfg *autopaho.ClientConfig) { cfg.ReconnectBackoff = autopaho.NewConstantBackoff(pause) }
	asOnce := func(cfg *autopaho.ClientConfig) { cfg.ConnectRetryDelay = pause }
	for name, tc := range map[string]struct {
		there                  bool
		lasts, atLeast, atMost time.Duration
		says                   func(cfg *autopaho.ClientConfig)
	}{
		"that fail":               {false, 0, pause, time.Hour, constantly},
		"that succeed":            {true, 0, pause, time.Hour, constantly},
		"as a program once said":  {true, 0, pause, time.Hour, asOnce},
		"unless it lasts so long": {true, 2 * pause, 0, 3 * pause, constantly},
	} {
		t.Run(name, func(t *testing.T) {
			attempts := make(chan time.Time, 1000)
			b := listen(t, "127.0.0.1:0")
			b.heard = func(p *packets.ControlPacket, c net.Conn) {
				if p.Type == packets.CONNECT {
					time.AfterFunc(20*time.Millisecond+tc.lasts, func() { c.Close() })
				}
			}
			b.serve(t)
			d := program(b.Addr().String(), func(cfg *autopaho.ClientConfig) { cfg.ReconnectBackoff = nil }, tc.says,
				over(good, func(autopaho.ClientConfig) error {
					attempts <- time.Now()
					if !tc.there {
						return io.EOF
					}
					return nil
				}))
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			last := next(t, attempts)
			for range 2 {
				again := next(t, attempts)
				require.Greater(t, again.Sub(last), tc.atLeast*9/10)
				require.Less(t, again.Sub(last), tc.atMost)
				last = again
			}
		})
	}
}

// Whoever starts to read when there is no connection hears why there is none.
func TestSaysWhyThereIsNoConnection(t *testing.T) {
	const nobody = "127.0.0.1:1"
	for _, scheme := range []string{"mqtt", "mqtts", "ws", "wss"} {
		t.Run(scheme, func(t *testing.T) {
			d := program(nobody, func(cfg *autopaho.ClientConfig) {
				cfg.ServerUrls[0].Scheme = scheme
				cfg.ReconnectBackoff = func(attempt int) time.Duration { return time.Duration(attempt) * time.Hour }
			})
			receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: temperature.Name}, driver.Reading{})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			told := make(sink, 10)
			_, err = receive(told)
			require.NoError(t, err)
			why := next(t, told)
			require.ErrorContains(t, why, nobody)
			require.ErrorIs(t, why, syscall.ECONNREFUSED)
			time.Sleep(50 * time.Millisecond)
			require.Empty(t, told, "it hears nothing else, such as that there is just none")
		})
	}
}

func TestSubscriptionThatGoesWrong(t *testing.T) {
	for name, tc := range map[string]struct {
		first func(c net.Conn) (reason byte, says bool)
		asked int // how often that is, after which it works unless the broker has said no
	}{
		"the broker refuses it":                {func(net.Conn) (byte, bool) { return packets.SubackUnspecifiederror, true }, 1},
		"the connection is lost in the middle": {func(c net.Conn) (byte, bool) { c.Close(); return 0, false }, 2},
	} {
		t.Run(name, func(t *testing.T) {
			b := listen(t, "127.0.0.1:0")
			b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
				if n == 1 {
					return tc.first(c)
				}
				return granted(n, ask, c)
			}
			b.serve(t)

			d := program(b.Addr().String())
			receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: temperature.Name}, driver.Reading{})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			told := make(sink, 10)
			_, err = receive(told)
			require.NoError(t, err)

			require.Error(t, next(t, told))
			for tc.asked == 2 && next(t, told) != nil {
				// It can hear twice that the connection is lost.
			}
			time.Sleep(300 * time.Millisecond)
			require.Empty(t, told)
			require.Len(t, b.asked, tc.asked)

			later := make(sink, 10)
			_, err = receive(later)
			require.NoError(t, err)
			require.NoError(t, next(t, later), "since the broker lets it in now")
		})
	}
}

// What the broker says of a subscription that is over by then says nothing of the next one. And if it
// answers what nobody has asked, that is for nobody.
func TestAnswersForWhoHasGone(t *testing.T) {
	var confirm [2]chan struct{}
	for i := range confirm {
		confirm[i] = make(chan struct{})
	}
	b := listen(t, "127.0.0.1:0")
	b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
		_, _ = (&packets.Suback{PacketID: ask.PacketID + 100, Properties: &packets.Properties{}, Reasons: []byte{0}}).WriteTo(c)
		wait(t, confirm[n-1])
		return granted(n, ask, c)
	}
	b.serve(t)
	d := program(b.Addr().String())
	receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: temperature.Name}, driver.Reading{})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	stop, err := receive(make(sink))
	require.NoError(t, err)
	next(t, b.asked)
	require.NoError(t, stop())
	close(confirm[0])
	next(t, b.dropped)
	told := make(sink, 10)
	_, err = receive(told)
	require.NoError(t, err)
	next(t, b.asked)
	time.Sleep(20 * time.Millisecond)
	require.Empty(t, told)
	close(confirm[1])
	require.NoError(t, next(t, told))
}

// A broker ends the connection of whoever asks it for something that it has said to lack. So it is not
// asked for that, and whoever wants it hears why.
func TestAsksForNothingThatTheBrokerLacks(t *testing.T) {
	doors, long := threepio.Topic[reading]{Name: "greenhouse/{room}/door"}, threepio.Topic[reading]{Name: strings.Repeat("x", 200)}
	valve := threepio.Procedure[reading, reading]{Name: "greenhouse/valve"}
	all := []string{temperature.Name, doors.Name, long.Name, valve.Name}
	for why, tc := range map[string]struct {
		takes packets.Properties
		fails []string
	}{
		"does not say for which subscription": {packets.Properties{SubIDAvailable: new(byte)}, all},
		"knows no patterns":                   {packets.Properties{WildcardSubAvailable: new(byte)}, []string{doors.Name}},
		"does not share requests":             {packets.Properties{SharedSubAvailable: new(byte)}, []string{valve.Name}},
		"the broker takes 100":                {packets.Properties{MaximumPacketSize: new(uint32(100))}, []string{long.Name}},
	} {
		t.Run(why, func(t *testing.T) {
			var connections atomic.Int32
			b := listen(t, "127.0.0.1:0")
			b.takes = tc.takes
			b.connect = func(int, *packets.Connect) { connections.Add(1) }
			b.serve(t)
			n := threepio.New(program(b.Addr().String()))
			failing := make(chan string, 10)
			n.Hooks.Failing = func(ep threepio.Endpoint, err error) {
				failing <- ep.Name
				if !strings.Contains(err.Error(), why) {
					t.Error(err)
				}
			}
			threepio.Handle(n, valve, func(_ context.Context, r *reading) (*reading, error) { return r, nil })
			var streams []*threepio.Stream[reading]
			for _, topic := range []threepio.Topic[reading]{temperature, doors, long} {
				streams = append(streams, threepio.NewStream(n, topic))
			}
			require.NoError(t, n.Open(t.Context()))
			defer n.Close()
			for _, s := range streams {
				_, err := s.Subscribe(1)
				require.NoError(t, err)
			}
			for range len(all) - len(tc.fails) {
				next(t, b.asked)
			}
			var failed []string
			for range tc.fails {
				failed = append(failed, next(t, failing))
			}
			require.ElementsMatch(t, tc.fails, failed)
			time.Sleep(20 * time.Millisecond)
			require.Empty(t, failing)
			require.Empty(t, b.asked)
			require.Equal(t, int32(1), connections.Load())
		})
	}
}

// Whoever reads hears why the broker ends a connection, if it says so.
func TestSaysWhyTheBrokerEndsTheConnection(t *testing.T) {
	says := func(text string) func(c net.Conn) {
		return func(c net.Conn) {
			_, _ = (&packets.Disconnect{
				ReasonCode: packets.DisconnectServerShuttingDown, Properties: &packets.Properties{ReasonString: text},
			}).WriteTo(c)
		}
	}
	for name, tc := range map[string]struct {
		ends func(c net.Conn)
		why  string
	}{
		"in its own words":               {says("back in a minute"), "back in a minute"},
		"or in those of MQTT":            {says(""), "Server shutting down"},
		"or that it has, if it does not": {func(c net.Conn) { c.Close() }, "EOF"},
	} {
		t.Run(name, func(t *testing.T) {
			b := listen(t, "127.0.0.1:0")
			b.heard = func(p *packets.ControlPacket, c net.Conn) {
				if p.Type == packets.PUBLISH {
					tc.ends(c)
				}
			}
			b.serve(t)
			d := program(b.Addr().String())
			receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: temperature.Name}, driver.Reading{})
			require.NoError(t, err)
			send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "door"})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			told := make(sink, 10)
			_, err = receive(told)
			require.NoError(t, err)
			require.NoError(t, next(t, told))
			require.NoError(t, send(t.Context(), &reading{}))
			require.ErrorContains(t, next(t, told), tc.why)
			require.NoError(t, next(t, told))
		})
	}
}

// Being connected is not enough: what somebody sends before the broker sends for the
// subscription is lost. And a broker is asked for a topic once, however many read it, so to
// whoever joins it has nothing to say.
func TestRecoversOnceTheBrokerHasConfirmed(t *testing.T) {
	humidity := threepio.Topic[reading]{Name: "greenhouse/humidity"}
	lose, mend := make(chan struct{}), make(chan struct{})
	confirm := map[string]chan struct{}{temperature.Name: make(chan struct{}), humidity.Name: make(chan struct{})}
	b := listen(t, "127.0.0.1:0")
	b.connect = func(n int, _ *packets.Connect) {
		if n == 2 {
			wait(t, mend)
		}
	}
	b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
		if n == 2 {
			go func() { wait(t, lose); c.Close() }()
		} else if n > 2 {
			wait(t, confirm[ask.Subscriptions[0].Topic])
		}
		return granted(n, ask, c)
	}
	b.serve(t)

	n := threepio.New(program(b.Addr().String()))
	said := hear(n)
	stays, joins, comesLast := threepio.NewStream(n, temperature), threepio.NewStream(n, temperature), threepio.NewStream(n, temperature)
	unaware := threepio.NewStream(n, temperature) // of all that
	alone := threepio.NewStream(n, humidity)
	require.NoError(t, n.Open(t.Context()))
	defer n.Close()
	subscribe := func(s *threepio.Stream[reading]) *threepio.Subscription[reading] {
		t.Helper()
		sub, err := s.Subscribe(1)
		require.NoError(t, err)
		return sub
	}
	says := func(what ...string) { // and nothing else
		t.Helper()
		for _, w := range what {
			require.Equal(t, w, next(t, said))
		}
		time.Sleep(20 * time.Millisecond)
		require.Empty(t, said)
	}

	subscribe(stays)
	sub := subscribe(alone)
	next(t, b.asked)
	next(t, b.asked)
	says()
	close(lose)
	says("failing", "failing")
	require.NoError(t, sub.Close())
	for _, s := range []*threepio.Stream[reading]{joins, comesLast} {
		sub := subscribe(s)
		says("failing")
		require.NoError(t, sub.Close())
	}

	close(mend)
	next(t, b.asked)
	subscribe(joins)
	subscribe(unaware)
	says()
	close(confirm[temperature.Name])
	says("recovered", "recovered")
	subscribe(comesLast)
	says("recovered")

	subscribe(alone)
	next(t, b.asked)
	says()
	close(confirm[humidity.Name])
	says("recovered")
}

// The connection can be lost just as the broker confirms a subscription. Whichever of the two
// the driver hears of first, the last thing it says is that it is lost.
func TestLostAsTheBrokerConfirms(t *testing.T) {
	const times = 300 // since it is hardly ever the loss
	var works atomic.Bool
	var connected, wrong atomic.Int32
	b := listen(t, "127.0.0.1:0")
	b.asked = make(chan struct{}, 2*times)
	b.connect = func(n int, _ *packets.Connect) {
		time.Sleep(time.Millisecond)
		if works.Load() {
			wrong.Add(1)
		}
		connected.Store(int32(n))
	}
	b.subscribe = func(_ int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
		_, _ = (&packets.Suback{PacketID: ask.PacketID, Properties: &packets.Properties{}, Reasons: []byte{0}}).WriteTo(c)
		c.Close()
		return 0, false
	}
	b.serve(t)
	d := program(b.Addr().String())
	receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: temperature.Name}, driver.Reading{})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	stop, err := receive(knows{&works})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return connected.Load() >= times }, time.Minute, time.Millisecond)
	require.NoError(t, stop())
	require.Zero(t, wrong.Load())
}

// knows is a sink that knows whether it works, as far as it is told.
type knows struct{ works *atomic.Bool }

func (knows) Deliver(driver.Message) {}
func (k knows) Fail(error)           { k.works.Store(false) }
func (k knows) Recover()             { k.works.Store(true) }

// sink is one that keeps the first things that it is told of the connection.
type sink chan error

func (s sink) Deliver(driver.Message) {}
func (s sink) Recover()               { s.Fail(nil) }
func (s sink) Fail(err error) {
	select {
	case s <- err:
	default:
	}
}

// A broker is asked for a topic once, however many read it, and hears when nobody does any
// more. All answers go to one place, whatever the program calls. And it is sent what it is to keep
// once, whatever else there is to tell it.
func TestTellsTheBrokerOnce(t *testing.T) {
	b := listen(t, "127.0.0.1:0")
	b.serve(t)
	n := threepio.New(program(b.Addr().String()))
	kept := threepio.NewPublisher(n, door)
	one, other := threepio.NewStream(n, temperature), threepio.NewStream(n, temperature)
	for _, name := range []string{"greenhouse/valve", "greenhouse/lamp"} {
		threepio.NewClient(n, threepio.Procedure[reading, reading]{Name: name}, time.Second)
	}
	require.NoError(t, n.Open(t.Context()))
	defer n.Close()
	quiet := func() {
		t.Helper()
		time.Sleep(20 * time.Millisecond)
		require.Empty(t, b.asked)
		require.Empty(t, b.dropped)
		require.Empty(t, b.got)
	}

	next(t, b.asked)
	quiet()
	require.NoError(t, kept.Send(t.Context(), &reading{1}))
	next(t, b.got)
	first, err := one.Subscribe(1)
	require.NoError(t, err)
	next(t, b.asked)
	last, err := other.Subscribe(1)
	require.NoError(t, err)
	quiet()
	require.NoError(t, first.Close())
	quiet()
	require.NoError(t, last.Close())
	require.Equal(t, temperature.Name, next(t, b.dropped))
	quiet()
}

// A broker may have been started again, and know nothing any more. So each connection begins with the
// last message of a retained topic, and with nothing else that was sent on an earlier one.
func TestBeginsWithWhatIsRetained(t *testing.T) {
	b := listen(t, "127.0.0.1:0")
	b.heard = func(p *packets.ControlPacket, c net.Conn) {
		if m, ok := p.Content.(*packets.Publish); ok && m.Topic == temperature.Name {
			c.Close()
		}
	}
	b.serve(t)
	n := threepio.New(program(b.Addr().String()))
	kept, sent := threepio.NewPublisher(n, door), threepio.NewPublisher(n, temperature)
	require.NoError(t, n.Open(t.Context()))
	defer n.Close()
	require.NoError(t, kept.Send(t.Context(), &reading{1}))
	require.NoError(t, kept.Send(t.Context(), &reading{2}))
	require.NoError(t, sent.Send(t.Context(), &reading{3}))
	for _, want := range []int{1, 2, 3, 2} {
		require.JSONEq(t, fmt.Sprintf(`{"N":%d}`, want), string(next(t, b.got).Payload))
	}
	time.Sleep(20 * time.Millisecond)
	require.Empty(t, b.got)
	require.Empty(t, b.dropped, "it is not asked after each whether it has read that, or all of them would take long")
}

// If a broker is asked for a topic while something else still waits for the network, it can hold back the
// last message of that until it is asked for something once nothing waits. Mosquitto does.
func TestHearsWhatTheBrokerHoldsBack(t *testing.T) {
	b := listen(t, "127.0.0.1:0")
	asks := make(chan packets.Subscribe, 100)
	var waits atomic.Bool
	waits.Store(true)
	var holds, answers []*packets.Subscribe // for which it has yet to send the last message, and yet to answer
	b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (reason byte, says bool) {
		put(t, asks, *ask)
		if ask.Subscriptions[0].RetainHandling == 0 {
			holds = append(holds, ask)
		}
		if !waits.Load() {
			for _, ask := range holds {
				send(c, ask, packets.Publish{Topic: ask.Subscriptions[0].Topic, Payload: []byte(`{"N":1}`)})
			}
			holds = nil
			return packets.SubackGrantedQoS0, true
		}
		answers = append(answers, ask)
		if n == 3 {
			time.AfterFunc(50*time.Millisecond, func() {
				waits.Store(false)
				for _, ask := range answers {
					_, _ = (&packets.Suback{PacketID: ask.PacketID, Properties: &packets.Properties{}, Reasons: []byte{0}}).WriteTo(c)
				}
			})
		}
		return 0, false
	}
	b.serve(t)
	n := threepio.New(program(b.Addr().String()))
	window := threepio.Topic[reading]{Name: "greenhouse/window", Retained: true}
	topics := []threepio.Topic[reading]{door, window, temperature} // of which the last one is not retained
	var streams []*threepio.Stream[reading]
	for _, topic := range topics {
		streams = append(streams, threepio.NewStream(n, topic))
	}
	require.NoError(t, n.Open(t.Context()))
	defer n.Close()
	var subs []*threepio.Subscription[reading]
	for _, s := range streams {
		sub, err := s.Subscribe(10)
		require.NoError(t, err)
		subs = append(subs, sub)
	}
	for i, sub := range subs {
		if topics[i].Retained {
			require.Equal(t, 1, next(t, sub.C).Value.N)
		}
	}

	first := map[string]int{}
	for range subs {
		ask := next(t, asks)
		first[ask.Subscriptions[0].Topic] = *ask.Properties.SubscriptionIdentifier
	}
	more := next(t, asks) // which has the broker send no more than that
	require.NotEqual(t, temperature.Name, more.Subscriptions[0].Topic)
	require.Equal(t, first[more.Subscriptions[0].Topic], *more.Properties.SubscriptionIdentifier)
	require.EqualValues(t, 2, more.Subscriptions[0].RetainHandling)
	time.Sleep(20 * time.Millisecond)
	require.Empty(t, asks)
}

// strict has a broker end a connection for a packet of more than enough bytes. It does so while the rest
// of that is still on its way.
type strict struct{ net.Listener }

const enough = 100_000

func (s strict) Accept() (net.Conn, error) {
	c, err := s.Listener.Accept()
	return &strictly{Conn: c}, err
}

type strictly struct {
	net.Conn
	read int // of the packet
}

func (s *strictly) Read(data []byte) (int, error) {
	if len(data) == 1 { // which is how it reads the size of the next one
		s.read = 0
	}
	if s.read > enough {
		_, _ = (&packets.Disconnect{ReasonCode: packets.DisconnectPacketTooLarge, Properties: &packets.Properties{}}).WriteTo(s.Conn)
		return 0, io.EOF
	}
	n, err := s.Conn.Read(data)
	s.read += n
	return n, err
}

// A broker can end a connection for a message that it does not take. It does not say which one that was,
// and if the message is kept each connection after that would begin with it. So the driver finds out
// which one it is, and keeps it no longer. The others arrive. It does not always get a connection when
// it tries, and it is not to forget meanwhile what it was about to do.
func TestKeepsNothingThatTheBrokerDoesNotTake(t *testing.T) {
	const others = 10
	secret := driver.Endpoint{Name: "greenhouse/secret", Retained: true}
	for name, tc := range map[string]struct {
		reason   byte
		retained bool
		well     int // the first connection on which all is well, if there is one
		bytes    int // of the message
	}{
		"if that is why it ends the connection": {packets.DisconnectNotAuthorized, true, 3, 0},
		"even before it has read all of it":     {packets.DisconnectPacketTooLarge, true, 3, 10 * enough},
		"nor anything else, if it is not kept":  {packets.DisconnectNotAuthorized, false, 2, 0},
		"but whatever ends one otherwise":       {packets.DisconnectServerShuttingDown, true, 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			secret := driver.Endpoint{Name: secret.Name, Retained: tc.retained}
			b := listen(t, "127.0.0.1:0")
			b.Listener = strict{b.Listener}
			b.got, b.dropped = make(chan *packets.Publish, 1000), make(chan string, 1000)
			var mu sync.Mutex
			var conn net.Conn          // the last one
			var sent []map[string]bool // on each of them
			b.heard = func(p *packets.ControlPacket, c net.Conn) {
				mu.Lock()
				defer mu.Unlock()
				switch m := p.Content.(type) {
				case *packets.Connect:
					conn, sent = c, append(sent, map[string]bool{})
				case *packets.Publish:
					sent[len(sent)-1][m.Topic] = true
					if m.Topic == secret.Name {
						_, _ = (&packets.Disconnect{ReasonCode: tc.reason, Properties: &packets.Properties{}}).WriteTo(c)
						c.Close()
					}
				}
			}
			b.serve(t)
			arrived := func(n int) (topics map[string]bool) {
				mu.Lock()
				defer mu.Unlock()
				if len(sent) >= n {
					topics = maps.Clone(sent[n-1])
				}
				return topics
			}

			attempts := 0
			d := program(b.Addr().String(), over(good, func(autopaho.ClientConfig) error {
				if attempts++; attempts%2 == 0 {
					return io.EOF
				}
				return nil
			}))
			var sends []driver.Send
			for i := range others {
				send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: fmt.Sprintf("greenhouse/%d", i), Retained: true})
				require.NoError(t, err)
				sends = append(sends, send)
			}
			send, err := driver.DeclarePublisher(d, secret)
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			for _, send := range sends {
				require.NoError(t, send(t.Context(), &reading{}))
			}
			require.NoError(t, send(t.Context(), strings.Repeat("x", tc.bytes)))

			if tc.well == 0 {
				require.Eventually(t, func() bool { return arrived(5)[secret.Name] }, 10*time.Second, time.Millisecond)
				return
			}
			for _, n := range []int{tc.well, tc.well + 1} {
				require.Eventually(t, func() bool { return len(arrived(n)) == others }, 10*time.Second, time.Millisecond)
				time.Sleep(50 * time.Millisecond)
				require.NotContains(t, arrived(n), secret.Name)
				require.Nil(t, arrived(n+1))
				mu.Lock()
				conn.Close() // which says nothing of a message
				mu.Unlock()
			}
		})
	}
}

// Nor is it to take one for another. What the broker ends a connection for can leave just before
// something that is kept, and a connection can end as that arrives for no reason of the broker.
func TestKeepsWhatTheBrokerTakes(t *testing.T) {
	const others, times = 10, 100 // since it is not always the one that matters
	const secret, unlucky = "greenhouse/secret", "greenhouse/0"
	b := listen(t, "127.0.0.1:0")
	b.got, b.dropped = make(chan *packets.Publish, 10_000), make(chan string, 10_000)
	var mu sync.Mutex
	var connections int
	var arrived map[string]bool // on the last one
	var well atomic.Bool
	b.heard = func(p *packets.ControlPacket, c net.Conn) {
		mu.Lock()
		defer mu.Unlock()
		switch m := p.Content.(type) {
		case *packets.Connect:
			connections++
			arrived = map[string]bool{}
		case *packets.Publish:
			arrived[m.Topic] = true
			switch {
			case m.Topic == secret:
				_, _ = (&packets.Disconnect{ReasonCode: packets.DisconnectNotAuthorized, Properties: &packets.Properties{}}).WriteTo(c)
				c.Close()
			case m.Topic == unlucky && connections%2 == 0 && !well.Load():
				c.Close()
			}
		}
	}
	b.serve(t)
	d := program(b.Addr().String())
	publisher := func(ep driver.Endpoint) driver.Send {
		t.Helper()
		send, err := driver.DeclarePublisher(d, ep)
		require.NoError(t, err)
		return send
	}
	var kept []driver.Send
	for i := range others {
		kept = append(kept, publisher(driver.Endpoint{Name: fmt.Sprintf("greenhouse/%d", i), Retained: true}))
	}
	send := publisher(driver.Endpoint{Name: secret})
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	for _, send := range kept {
		require.NoError(t, send(t.Context(), &reading{}))
	}
	for range times {
		require.Eventually(t, func() bool { return send(t.Context(), &reading{}) == nil }, 10*time.Second, time.Millisecond)
	}
	well.Store(true)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(arrived) == others && !arrived[secret]
	}, 10*time.Second, time.Millisecond)
}

// Somebody can have the broker forget the last message of a topic. That says so with a message of no
// bytes, which is none to whoever reads the topic. If it is not retained, it is one as any other.
func TestForgetsWithTheBroker(t *testing.T) {
	for name, tc := range map[string]struct {
		retained       bool
		first, joining int // how many messages come, for whoever is there first and who joins later
	}{
		"the last message of a topic":      {true, 1, 0},
		"unless the topic is not retained": {false, 2, 0},
	} {
		t.Run(name, func(t *testing.T) {
			ep := driver.Endpoint{Name: door.Name, Retained: tc.retained}
			b := listen(t, "127.0.0.1:0")
			b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
				for _, data := range []string{"open", ""} {
					if n == 1 { // since the driver may ask again
						send(c, ask, packets.Publish{Topic: ep.Name, Payload: []byte(data)})
					}
				}
				return granted(n, ask, c)
			}
			b.serve(t)
			d := program(b.Addr().String())
			receive, err := driver.DeclareSubscriber(d, ep, driver.Reading{})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			for _, comes := range []int{tc.first, tc.joining} {
				var got atomic.Int32
				told := make(sink, 10)
				_, err = receive(reader{told, func(driver.Message) { got.Add(1) }})
				require.NoError(t, err)
				require.NoError(t, next(t, told))
				time.Sleep(20 * time.Millisecond)
				require.Empty(t, told)
				require.Equal(t, int32(comes), got.Load())
			}
		})
	}
}

// MQTT has a number for each question that a broker has yet to answer, and only so many of them. Whoever
// comes or goes after that waits until it has answered one.
func TestAsksNoMoreThanThereAreNumbers(t *testing.T) {
	const numbers, many = math.MaxUint16 - 1, math.MaxUint16 + 10 // the driver keeps one for itself
	b, gone := listen(t, "127.0.0.1:0"), make(chan struct{})
	b.asked = make(chan struct{}, many)
	b.heard = func(p *packets.ControlPacket, _ net.Conn) {
		if m, ok := p.Content.(*packets.Unsubscribe); ok && m.Topics[0] == "0" {
			assert.Greater(t, m.PacketID, uint16(1)) // and 0 is none
		}
	}
	asks := map[uint16]bool{} // that wait for an answer
	b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (reason byte, says bool) {
		assert.Greater(t, ask.PacketID, uint16(1))
		if n > numbers {
			return granted(n, ask, c)
		}
		asks[ask.PacketID] = true
		if n == numbers {
			assert.Len(t, asks, numbers)
			wait(t, gone)
			answers := bufio.NewWriter(c)
			for number := range asks {
				_, _ = (&packets.Suback{PacketID: number, Properties: &packets.Properties{}, Reasons: []byte{0}}).WriteTo(answers)
			}
			_ = answers.Flush()
		}
		return 0, false
	}
	b.serve(t)
	d := program(b.Addr().String())
	var receives []driver.Receive
	for i := range many {
		receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: fmt.Sprint(i)}, driver.Reading{})
		require.NoError(t, err)
		receives = append(receives, receive)
	}
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	stop, err := receives[0](make(sink))
	require.NoError(t, err)
	told := make(sink, many)
	for i, receive := range receives[1:] {
		if i == numbers-1 { // and there is none left
			require.Eventually(t, func() bool { return len(b.asked) == numbers }, time.Minute, time.Millisecond)
			require.NoError(t, stop())
			close(gone)
		}
		_, err := receive(told)
		require.NoError(t, err)
	}
	for range receives[1:] {
		require.NoError(t, next(t, told))
	}
	require.Equal(t, "0", next(t, b.dropped))
}

// What a program sends does not overtake that it has subscribed before, or it would miss what comes
// of it. It does not wait until the broker has answered for that, though.
func TestNothingOvertakesASubscription(t *testing.T) {
	const times = 200
	humidity := threepio.Topic[reading]{Name: "greenhouse/humidity"}
	for name, confirms := range map[string]bool{"that the broker confirms": true, "that it has yet to confirm": false} {
		t.Run(name, func(t *testing.T) {
			b := listen(t, "127.0.0.1:0")
			b.asked, b.dropped, b.got = make(chan struct{}, 2*times), make(chan string, 2*times+1), make(chan *packets.Publish, times)
			b.subscribe = func(_ int, ask *packets.Subscribe, _ net.Conn) (byte, bool) {
				return 0, confirms || ask.Subscriptions[0].Topic != temperature.Name
			}
			var overtaken atomic.Int32
			hears := false // the program
			b.heard = func(p *packets.ControlPacket, _ net.Conn) {
				switch m := p.Content.(type) {
				case *packets.Subscribe:
					hears = hears || m.Subscriptions[0].Topic == temperature.Name
				case *packets.Unsubscribe:
					hears = hears && !slices.Contains(m.Topics, temperature.Name)
				case *packets.Publish:
					if !hears {
						overtaken.Add(1)
					}
				}
			}
			b.serve(t)
			n := threepio.New(program(b.Addr().String()))
			publisher := threepio.NewPublisher(n, temperature)
			reads, other := threepio.NewStream(n, temperature), threepio.NewStream(n, humidity)
			require.NoError(t, n.Open(t.Context()))
			for range times {
				sub, err := reads.Subscribe(1)
				require.NoError(t, err)
				sent := make(chan error, 1)
				go func() { sent <- publisher.Send(t.Context(), &reading{}) }()
				runtime.Gosched()
				later, err := other.Subscribe(1)
				require.NoError(t, err)
				require.NoError(t, next(t, sent))
				require.NoError(t, sub.Close())
				require.NoError(t, later.Close())
			}
			require.NoError(t, n.Close()) // by which the broker has read all of it
			require.Len(t, b.got, times)
			require.Zero(t, overtaken.Load())
		})
	}
}

// What is given up before it has its turn does not leave any more, whatever it was that it waited for.
func TestWhatIsGivenUpDoesNotLeave(t *testing.T) {
	for name, kind := range map[string]byte{
		"while something else leaves":                 packets.PUBLISH,
		"while the broker is asked for something":     packets.SUBSCRIBE,
		"while the client library has something left": packets.PINGREQ,
	} {
		t.Run(name, func(t *testing.T) {
			b := listen(t, "127.0.0.1:0")
			b.serve(t)
			stuck, mended := make(chan struct{}, 1), make(chan struct{})
			mend := sync.OnceFunc(func() { close(mended) })
			network := line{close: func() {}, write: func(data []byte) error {
				if begins(data, kind) {
					signal(stuck)
					<-mended
				}
				return nil
			}}
			d := program(b.Addr().String(), over(network, func(autopaho.ClientConfig) error { return nil }),
				func(cfg *autopaho.ClientConfig) { cfg.KeepAlive = 2 })
			send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: temperature.Name})
			require.NoError(t, err)
			receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "door"}, driver.Reading{})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			defer mend()
			switch kind {
			case packets.PUBLISH:
				go func() { _ = send(t.Context(), &reading{1}) }()
			case packets.SUBSCRIBE:
				_, err := receive(make(sink))
				require.NoError(t, err)
			}
			next(t, stuck)
			before := runtime.NumGoroutine()
			for range 50 {
				ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
				require.ErrorIs(t, send(ctx, &reading{0}), driver.ErrNotSent)
				<-ctx.Done()
				cancel()
			}
			require.Less(t, runtime.NumGoroutine(), before+10, "it is one that waits, however many give up")
			mend()
			require.NoError(t, send(t.Context(), &reading{2}))
			for last := 0; last != 2; {
				var r reading
				require.NoError(t, json.Unmarshal(next(t, b.got).Payload, &r))
				last = r.N
				require.NotZero(t, last)
			}
		})
	}
}

// signal has c, which has room for one, say that something has happened.
func signal(c chan<- struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// When Close returns the connection has ended, and so has whoever handles a request. The
// client library may still hand on a message, which is for nobody then.
func TestClose(t *testing.T) {
	for what, slow := range map[string]struct {
		connection, handler time.Duration
		says                func() *paho.Disconnect // to the broker, as its last word
	}{
		"waits for the connection":      {connection: 50 * time.Millisecond},
		"waits for the handler":         {handler: 50 * time.Millisecond},
		"even if there is no last word": {connection: 50 * time.Millisecond, says: func() *paho.Disconnect { return nil }},
	} {
		t.Run(what, func(t *testing.T) {
			b := listen(t, "127.0.0.1:0")
			b.got = make(chan *packets.Publish, 10_000)
			b.serve(t)
			var ended atomic.Bool
			var begun, handled atomic.Int64
			library := make(chan autopaho.ClientConfig, 1)
			network := line{write: good.write, close: func() { time.Sleep(slow.connection); ended.Store(true) }}
			d := program(b.Addr().String(), func(cfg *autopaho.ClientConfig) { cfg.DisconnectPacketBuilder = slow.says },
				over(network, func(cfg autopaho.ClientConfig) error { put(t, library, cfg); return nil }))
			require.NoError(t, driver.DeclareServer(d, driver.Endpoint{Name: "valve"}, handler{func() {
				begun.Add(1)
				time.Sleep(slow.handler)
				handled.Add(1)
			}, func() {}}))
			require.NoError(t, d.Open(t.Context()))

			received := next(t, library).OnPublishReceived[0]
			var handing sync.WaitGroup
			enough := make(chan struct{})
			handing.Go(func() {
				for {
					_, _ = received(paho.PublishReceived{Packet: &paho.Publish{Topic: "requests/valve", Properties: &paho.PublishProperties{
						SubscriptionIdentifier: new(1), ResponseTopic: "elsewhere",
					}}})
					select {
					case <-enough:
						return
					case <-time.After(100 * time.Microsecond):
					}
				}
			})
			require.Eventually(t, func() bool { return begun.Load() > 10 }, 10*time.Second, time.Millisecond)
			require.NoError(t, d.Close())
			n := begun.Load()
			require.True(t, ended.Load())
			require.Equal(t, n, handled.Load())

			time.Sleep(20 * time.Millisecond)
			close(enough)
			handing.Wait()
			require.Equal(t, n, begun.Load())
		})
	}
}

// What was sent before Close is not lost with the connection, as it can be if something comes in
// while that ends. So the broker is told that nobody listens any more, and answers that once it
// has read what came before.
func TestCloseWaitsForTheBroker(t *testing.T) {
	for range 20 { // since the driver may be about to tell the broker something else
		b := listen(t, "127.0.0.1:0")
		heard, asked := make(chan byte, 100), make(chan string, 100)
		b.heard = func(p *packets.ControlPacket, _ net.Conn) {
			switch m := p.Content.(type) {
			case *packets.Publish:
				time.Sleep(10 * time.Millisecond)
			case *packets.Subscribe:
				asked <- m.Subscriptions[0].Topic
			}
			put(t, heard, p.Type)
		}
		b.serve(t)
		n := threepio.New(program(b.Addr().String()))
		sent := threepio.NewPublisher(n, temperature)
		threepio.NewState(n, temperature, threepio.NeverStale)
		threepio.Handle(n, threepio.Procedure[reading, reading]{Name: "greenhouse/valve"},
			func(_ context.Context, r *reading) (*reading, error) { return r, nil })
		require.NoError(t, n.Open(t.Context()))
		require.NoError(t, sent.Send(t.Context(), &reading{1}))
		require.NoError(t, n.Close())

		require.Len(t, b.got, 1)
		var dropped []string
		for len(b.dropped) > 0 {
			dropped = append(dropped, strings.Fields(<-b.dropped)...)
		}
		require.NotEmpty(t, asked)
		for len(asked) > 0 {
			require.Contains(t, dropped, <-asked)
		}
		for next(t, heard) != packets.DISCONNECT {
		}
		time.Sleep(time.Millisecond)
		require.Empty(t, heard, "nothing may follow that")
	}
}

// What is kept may have been sent before there was a connection. If there is one, it is not lost either.
// But it does not follow what has been sent since, nor does that leave twice.
func TestCloseWaitsForWhatIsKept(t *testing.T) {
	const topics, since = 50, 10
	b := listen(t, "127.0.0.1:0")
	b.serve(t)
	var there atomic.Bool
	network := line{close: func() {}, write: func(data []byte) error {
		if begins(data, packets.PUBLISH) {
			time.Sleep(2 * time.Millisecond)
		}
		return nil
	}}
	n := threepio.New(program(b.Addr().String(), over(network, func(autopaho.ClientConfig) error {
		if !there.Load() {
			return io.EOF
		}
		return nil
	})))
	said := hear(n)
	var kept []*threepio.Publisher[reading]
	for i := range topics {
		kept = append(kept, threepio.NewPublisher(n, threepio.Topic[reading]{Name: fmt.Sprint("photo/", i), Retained: true}))
	}
	threepio.NewState(n, temperature, threepio.NeverStale)
	require.NoError(t, n.Open(t.Context()))
	require.Equal(t, "failing", next(t, said))
	for _, p := range kept {
		require.NoError(t, p.Send(t.Context(), &reading{}))
	}
	there.Store(true)
	require.Equal(t, "recovered", next(t, said))
	for _, p := range kept[:since] {
		require.NoError(t, p.Send(t.Context(), &reading{1}))
	}
	require.NoError(t, n.Close())
	arrived := map[string]string{}
	for range len(b.got) {
		m := <-b.got
		arrived[m.Topic] += string(m.Payload)
	}
	require.Len(t, arrived, topics)
	for i := range topics {
		what := arrived[fmt.Sprint("photo/", i)]
		if i < since {
			what = strings.TrimSuffix(what, `{"N":1}`)
			require.Contains(t, []string{"", `{"N":0}`}, what)
		} else {
			require.Equal(t, `{"N":0}`, what)
		}
	}
}

// But it does not wait for good, neither for a broker that says nothing nor for a network that
// takes nothing. What was sent does not arrive later either, when another program may have sent more.
func TestCloseWaitsNoLongerThanThat(t *testing.T) {
	for name, stuck := range map[string]bool{"for a broker": false, "for a network": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			left, ends := make(chan struct{}), make(chan error, 1)
			b := listen(t, "127.0.0.1:0")
			b.heard = func(p *packets.ControlPacket, c net.Conn) {
				if p.Type == packets.UNSUBSCRIBE {
					wait(t, left)
					_, err := io.Copy(io.Discard, c)
					ends <- err
				}
			}
			b.serve(t)
			ended := make(chan struct{})
			network := over(line{close: sync.OnceFunc(func() { close(ended) }), write: func(data []byte) error {
				if begins(data, packets.PUBLISH) {
					<-ended
				}
				return nil
			}}, func(autopaho.ClientConfig) error { return nil })
			if !stuck {
				network = func(*autopaho.ClientConfig) {}
			}
			d := program(b.Addr().String(), network, func(cfg *autopaho.ClientConfig) { cfg.KeepAlive = 3600 })
			send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: temperature.Name})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			_ = send(ctx, &reading{1})
			begun := time.Now()
			require.NoError(t, d.Close())
			require.Less(t, time.Since(begun), 8*time.Second)
			close(left)
			if !stuck {
				require.ErrorIs(t, next(t, ends), syscall.ECONNRESET)
			}
		})
	}
}

// A program can connect by itself, and pay no heed to being told to give up. Close then waits for that,
// even if there never was a connection.
func TestCloseWaitsForWhoConnects(t *testing.T) {
	connecting, ended := make(chan struct{}, 1), atomic.Bool{}
	d := program("127.0.0.1:1", over(good, func(autopaho.ClientConfig) error {
		connecting <- struct{}{}
		time.Sleep(1500 * time.Millisecond) // which is longer than it takes to end one
		ended.Store(true)
		return io.EOF
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, d.Open(ctx), context.DeadlineExceeded)
	next(t, connecting)
	require.NoError(t, d.Close())
	require.True(t, ended.Load())
}
