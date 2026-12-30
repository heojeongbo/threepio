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
	"testing/synctest"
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
			"ws:///broker", "ws://broker:", "ws://broker:0", "wss://broker:65536", "ws://gardener@broker", "wss://gardener@broker/mqtt",
		} {
			for _, d := range []driver.Driver{program(nobody, at(address, other)), program(nobody, at(address, other), once)} {
				err := d.Open(t.Context())
				require.ErrorContains(t, err, address)
				require.ErrorContains(t, err, other)
				require.NoError(t, d.Close())
			}
		}
	})
	t.Run("does not say a password", func(t *testing.T) {
		for _, address := range []string{"mqtt://gardener:secret@broker", "ws://gardener:secret@broker"} {
			err := program(nobody, at(address)).Open(t.Context())
			require.ErrorContains(t, err, "gardener:xxxxx@broker")
			require.NotContains(t, err.Error(), "secret")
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
}

// The broker keeps nothing of a program that is gone, nor do the two go on with what there was before. It would
// send what nobody reads any more, and does not let a program without a name go on with anything. That is so
// for each connection, whatever the program says.
func TestBeginsAfresh(t *testing.T) {
	own := &paho.Connect{Properties: &paho.ConnectProperties{SessionExpiryInterval: new(uint32(60))}}
	for name, says := range map[string]func(cfg *autopaho.ClientConfig){
		"without a name":         func(cfg *autopaho.ClientConfig) { cfg.ClientID = "" },
		"if it is to be kept":    func(cfg *autopaho.ClientConfig) { cfg.SessionExpiryInterval = 60 },
		"if the program says so": func(cfg *autopaho.ClientConfig) { cfg.CleanStartOnInitialConnection = false },
		"if it says all of it anew": func(cfg *autopaho.ClientConfig) {
			cfg.ConnectPacketBuilder = func(*paho.Connect, *url.URL) (*paho.Connect, error) { return own, nil }
		},
	} {
		t.Run(name, func(t *testing.T) {
			b := listen(t, "127.0.0.1:0")
			connects, there := make(chan *packets.Connect, 10), make(chan net.Conn, 10)
			b.heard = func(p *packets.ControlPacket, c net.Conn) {
				if who, ok := p.Content.(*packets.Connect); ok {
					put(t, connects, who)
					put(t, there, c)
				}
			}
			b.serve(t)
			d := program(b.Addr().String(), says)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			for range 3 {
				who := next(t, connects)
				require.True(t, who.CleanStart)
				if keep := who.Properties.SessionExpiryInterval; keep != nil {
					require.Zero(t, *keep)
				}
				next(t, there).Close()
			}
		})
	}
	require.False(t, own.CleanStart, "which is the program's")
	require.EqualValues(t, 60, *own.Properties.SessionExpiryInterval)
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

// It can take a broker long to let a program in, as when that goes a long way, or it asks somebody else for the
// password. Open does not wait for all of it unless the program says how long that may take. But the attempt goes on.
func TestOpenOfAnAttemptThatTakesLong(t *testing.T) {
	for name, tc := range map[string]struct {
		connects, answers time.Duration // how long each of the two takes
		says              time.Duration // the program
		opens             time.Duration
	}{
		"waits for one that is soon over":         {1900 * time.Millisecond, 0, 0, 1900 * time.Millisecond},
		"and for the broker once there is one":    {1900 * time.Millisecond, time.Second, 0, 2900 * time.Millisecond},
		"but for no other":                        {9 * time.Second, 0, 0, 2 * time.Second},
		"nor for as long as the program has said": {9 * time.Second, 0, 20 * time.Second, 9 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				network := make(pipes, 1)
				b := on(network)
				b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
					time.Sleep(tc.answers)
					return granted(n, ask, c)
				}
				b.serve(t)
				d := program("broker", func(cfg *autopaho.ClientConfig) {
					cfg.ConnectTimeout = tc.says
					cfg.AttemptConnection = func(context.Context, autopaho.ClientConfig, *url.URL) (net.Conn, error) {
						time.Sleep(tc.connects)
						return network.dial(), nil
					}
				})
				require.NoError(t, driver.DeclareServer(d, driver.Endpoint{Name: "valve"}, handler{func() {}, func() {}}))
				send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: temperature.Name})
				require.NoError(t, err)
				begun := time.Now()
				require.NoError(t, d.Open(t.Context()))
				require.Equal(t, tc.opens, time.Since(begun))
				if tc.opens < tc.connects {
					require.ErrorIs(t, send(t.Context(), &reading{}), driver.ErrNotSent)
				}
				time.Sleep(time.Until(begun.Add(tc.connects + tc.answers)))
				synctest.Wait()
				require.NoError(t, send(t.Context(), &reading{}))
				require.NoError(t, d.Close())
			})
		})
	}
}

// proof is what a program has to say if the broker asks for more than that.
type proof string

func (p proof) Authenticate(asks *paho.Auth) *paho.Auth {
	return &paho.Auth{ReasonCode: asks.ReasonCode, Properties: &paho.AuthProperties{AuthMethod: asks.Properties.AuthMethod, AuthData: []byte(p)}}
}

func (proof) Authenticated() {}

// A program can prove who it is by a method that takes no more than what it says as it connects, such as a token.
// The broker names the method as it lets the program in, and can ask for more at any time. The driver says that
// there is no more, unless the program has something to say to that.
func TestProvesWhoItIs(t *testing.T) {
	const method = "OAUTH2-JWT"
	for name, more := range map[string]paho.Auther{"and has no more": nil, "and more": proof("roses are red")} {
		t.Run(name, func(t *testing.T) {
			b := listen(t, "127.0.0.1:0")
			b.takes.AuthMethod = method
			answers := make(chan *packets.Auth, 10)
			b.heard = func(p *packets.ControlPacket, c net.Conn) {
				switch m := p.Content.(type) {
				case *packets.Connect, *packets.Publish:
					_, _ = (&packets.Auth{ReasonCode: packets.AuthContinueAuthentication, Properties: &packets.Properties{AuthMethod: method}}).WriteTo(c)
				case *packets.Auth:
					put(t, answers, m)
				}
			}
			b.serve(t)
			n := threepio.New(program(b.Addr().String(), func(cfg *autopaho.ClientConfig) { cfg.AuthHandler = more }))
			sent := threepio.NewPublisher(n, temperature)
			require.NoError(t, n.Open(t.Context()))
			require.NoError(t, sent.Send(t.Context(), &reading{}))
			for range 2 { // as it lets the program in, and later
				answer := next(t, answers)
				require.EqualValues(t, packets.AuthContinueAuthentication, answer.ReasonCode)
				require.Equal(t, method, answer.Properties.AuthMethod)
				if more == nil {
					require.Empty(t, answer.Properties.AuthData)
				} else {
					require.EqualValues(t, more, answer.Properties.AuthData)
				}
			}
			require.NoError(t, n.Close())
		})
	}
}

// The driver says how soon a network is given up that has gone quiet, unless the program does.
func TestSettings(t *testing.T) {
	for name, tc := range map[string]struct {
		says             func(cfg *autopaho.ClientConfig)
		connects, answer time.Duration
		keepAlive        uint16
	}{
		"of the driver": {func(cfg *autopaho.ClientConfig) { cfg.ConnectTimeout, cfg.PacketTimeout = 0, 0 }, 10 * time.Second, 10 * time.Second, 5},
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

// The program can use what it says for another driver, with another broker, be it that it puts another
// address there or changes the one that is. Nor does it matter if it wipes its password by then.
func TestSettingsForAnother(t *testing.T) {
	for name, says := range map[string]func(cfg *autopaho.ClientConfig) []*url.URL{
		"the servers": func(cfg *autopaho.ClientConfig) []*url.URL { return cfg.ServerUrls },
		"the brokers": func(cfg *autopaho.ClientConfig) []*url.URL {
			cfg.ServerUrls, cfg.BrokerUrls = nil, cfg.ServerUrls
			return cfg.BrokerUrls
		},
	} {
		t.Run(name, func(t *testing.T) {
			var tried []string
			password, will := []byte("secret"), &paho.WillMessage{Topic: "greenhouse/gone", Payload: []byte("in a storm")}
			cfg := autopaho.ClientConfig{
				ServerUrls:      []*url.URL{{Scheme: "mqtt", Host: "one"}, {Scheme: "mqtt", Host: "other"}},
				ConnectPassword: password,
				WillMessage:     will,
				AttemptConnection: func(_ context.Context, cfg autopaho.ClientConfig, u *url.URL) (net.Conn, error) {
					tried = append(tried, u.Host)
					assert.Equal(t, "secret", string(cfg.ConnectPassword))
					assert.Equal(t, &paho.WillMessage{Topic: "greenhouse/gone", Payload: []byte("in a storm")}, cfg.WillMessage)
					return nil, io.EOF
				},
			}
			urls := says(&cfg)
			d := mqttdriver.New(cfg, driver.JSON)
			urls[0], urls[1].Host = &url.URL{Scheme: "mqtt", Host: "elsewhere"}, "elsewhere"
			clear(password)
			will.Topic = "elsewhere"
			clear(will.Payload)
			require.NoError(t, d.Open(t.Context()))
			require.NoError(t, d.Close())
			require.Equal(t, []string{"one", "other"}, tried)
		})
	}
}

// comes has something come from the broker now and then, for as long as there is this connection.
func comes(c net.Conn) {
	for m := (packets.Publish{Topic: temperature.Name, Properties: &packets.Properties{}}); ; {
		time.Sleep(100 * time.Millisecond)
		if _, err := m.WriteTo(c); err != nil {
			return
		}
	}
}

const silent, stuck = "nothing comes in on it any more", "nothing leaves on it any more"

// Whatever comes from the broker says that it is there. If nothing does for longer than it would wait
// itself, it is not, whatever the network still takes, and however busy the machine is with that. And if
// the network takes nothing for as long, it does not matter what comes. The connection need not know of
// deadlines.
func TestNoticesWhetherTheBrokerIsThere(t *testing.T) {
	for name, tc := range map[string]struct {
		keepAlive uint16  // as the program says
		instead   *uint16 // as the broker says
		answers   bool    // it does to each ping, and has nothing else to say
		comes     bool    // or something else does now and then
		stuck     bool    // the network takes nothing any more
		why       string  // the connection is over, if it is
	}{
		"it is if it answers":              {1, nil, true, false, false, ""},
		"even if it need not know":         {1, new(uint16(0)), true, false, false, ""},
		"it is if something comes":         {1, nil, false, true, false, ""},
		"it is not if nothing does":        {1, nil, false, false, false, silent},
		"nor if the network takes nothing": {1, nil, false, false, true, silent},
		"nor if only something comes then": {1, nil, false, true, true, stuck},
		"nor if the broker says how soon":  {3600, new(uint16(1)), false, false, false, silent},
		"nor if it does not care about it": {1, new(uint16(0)), false, false, false, silent},
		"nor if it would wait for ages":    {1, new(uint16(3600)), false, false, false, silent},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b := listen(t, "127.0.0.1:0")
			b.got = make(chan *packets.Publish, 1000)
			b.takes.ServerKeepAlive = tc.instead
			b.silent.Store(!tc.answers)
			b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
				if tc.comes {
					go comes(c)
				}
				return granted(n, ask, c)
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
			receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: temperature.Name}, driver.Reading{})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			told := make(sink, 10)
			_, err = receive(told)
			require.NoError(t, err)
			require.NoError(t, next(t, told))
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
			if tc.why != "" {
				require.ErrorContains(t, next(t, told), tc.why)
				next(t, attempts)
				return
			}
			time.Sleep(3 * time.Second)
			require.Empty(t, attempts)
			require.Empty(t, told)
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
		pause  time.Duration // between the small ones after that
		later  time.Duration // it may be on a busy machine, where a small one can have to wait as well
	}{
		"however much leaves":                  {0, false, 0, 0, 2 * patience},
		"however long something was held up":   {2, true, 0, 10 * time.Millisecond, time.Second},
		"however long something took to leave": {14, false, 5 * time.Second, 10 * time.Millisecond, time.Second},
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
					time.Sleep(tc.pause)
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
			took := time.Since(last)
			require.Greater(t, took, patience+tc.still-500*time.Millisecond)
			require.Less(t, took, patience+tc.still+tc.later)
		})
	}
}

// If the network does not take a piece of a message, it is given up as soon, however much comes in. But a
// large one has as long for each of its pieces.
func TestNoticesSoonThatNothingLeaves(t *testing.T) {
	const patience, pieces, slow = 1500 * time.Millisecond, 5, time.Second
	for name, tc := range map[string]struct {
		before bool          // it has been as slow to take one that was as large, and nothing came in meanwhile
		takes  time.Duration // the network, for each piece
	}{
		"if one of them does not":                             {false, time.Hour},
		"nor any later if it was slow before":                 {true, time.Hour},
		"but not if each does, however long all of them take": {false, slow},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b, begin := listen(t, "127.0.0.1:0"), make(chan struct{})
			b.silent.Store(true)
			b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
				go func() { wait(t, begin); comes(c) }()
				return granted(n, ask, c)
			}
			b.serve(t)
			ended, takes := make(chan struct{}), make(chan time.Duration, 2*pieces)
			network := line{close: sync.OnceFunc(func() { close(ended) }), write: func(data []byte) error {
				if len(data) > 1000 {
					select {
					case <-time.After(<-takes):
					case <-ended:
					}
				}
				return nil
			}}
			d := speaking(of{}, b.Addr().String(), func(cfg *autopaho.ClientConfig) {
				cfg.KeepAlive, cfg.ReconnectBackoff = 1, autopaho.NewConstantBackoff(time.Hour)
			}, over(network, func(autopaho.ClientConfig) error { return nil }))
			send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "photo"})
			require.NoError(t, err)
			receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: temperature.Name}, driver.Reading{})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			told := make(sink, 10)
			_, err = receive(told)
			require.NoError(t, err)
			require.NoError(t, next(t, told))

			const large = pieces*(64<<10) - 1000
			if tc.before {
				for range pieces {
					takes <- slow
				}
				require.NoError(t, send(t.Context(), large))
				time.Sleep(patience) // for which it may be that nothing comes in either
			}
			close(begin)
			for range pieces {
				takes <- tc.takes
			}
			begun := time.Now()
			err = send(t.Context(), large)
			took := time.Since(begun)
			if tc.takes < patience {
				require.NoError(t, err)
				require.Greater(t, took, pieces*tc.takes)
				require.Empty(t, told)
				return
			}
			require.ErrorIs(t, err, driver.ErrNotSent)
			require.ErrorContains(t, err, stuck)
			require.ErrorContains(t, next(t, told), stuck)
			require.Greater(t, took, patience-100*time.Millisecond)
			require.Less(t, took, patience+time.Second)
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
			var fast net.Conn // the first one, on which the broker has got what is kept once before
			var slow atomic.Bool
			d := program(b.Addr().String(), func(cfg *autopaho.ClientConfig) {
				cfg.KeepAlive, cfg.PacketTimeout = 1, time.Second
				cfg.AttemptConnection = func(_ context.Context, _ autopaho.ClientConfig, u *url.URL) (net.Conn, error) {
					if fast != nil && !slow.Load() {
						return nil, io.EOF
					}
					c, err := net.Dial("tcp", u.Host)
					if fast == nil {
						fast = c
						return c, err
					}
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
				next(t, b.got)
			}
			fast.Close()
			told := make(sink, 10_000)
			_, err = receive(told)
			require.NoError(t, err)
			slow.Store(true)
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
			require.Equal(t, int32(2), connections.Load())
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

// Whoever starts to read when there is no connection hears why there is none. That goes into a log, so a password in
// the address does not.
func TestSaysWhyThereIsNoConnection(t *testing.T) {
	const nobody = "127.0.0.1:1"
	for _, scheme := range []string{"mqtt", "mqtts", "ws", "wss"} {
		t.Run(scheme, func(t *testing.T) {
			d := program(nobody, func(cfg *autopaho.ClientConfig) {
				cfg.ServerUrls[0].Scheme = scheme
				if strings.HasPrefix(scheme, "mqtt") { // since the others have no room for that
					cfg.ServerUrls[0].User = url.UserPassword("gardener", "secret")
				}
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
			require.NotContains(t, why.Error(), "secret")
			time.Sleep(50 * time.Millisecond)
			require.Empty(t, told, "it hears nothing else, such as that there is just none")
		})
	}
}

// If the broker does not let the program in, that is why, and what it says of it.
func TestSaysThatTheBrokerRefusesTheProgram(t *testing.T) {
	b := listen(t, "127.0.0.1:0")
	b.heard = func(_ *packets.ControlPacket, c net.Conn) {
		_, _ = (&packets.Connack{ReasonCode: packets.ConnackNotAuthorized, Properties: &packets.Properties{ReasonString: "not on a Sunday"}}).WriteTo(c)
		c.Close()
	}
	b.serve(t)
	d := program(b.Addr().String())
	receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: temperature.Name}, driver.Reading{})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	told := make(sink, 10_000)
	_, err = receive(told)
	require.NoError(t, err)
	refused := new(autopaho.ConnackError)
	require.ErrorAs(t, next(t, told), &refused)
	require.EqualValues(t, packets.ConnackNotAuthorized, refused.ReasonCode)
	require.Equal(t, "not on a Sunday", refused.Reason)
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
		grant(ask, c)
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

// What is retained can be sent before there is a connection. Once there is one, that leaves in the order in which it
// was sent, and nothing that is sent from then on overtakes it.
func TestBeginsInTheOrderInWhichItWasSent(t *testing.T) {
	const topics = 50
	b := listen(t, "127.0.0.1:0")
	b.serve(t)
	var there atomic.Bool
	d := program(b.Addr().String(), over(line{close: func() {}, write: func(data []byte) error {
		if begins(data, packets.PUBLISH) {
			time.Sleep(time.Millisecond) // so whoever wants to send something by now waits for their turn
		}
		return nil
	}}, func(autopaho.ClientConfig) error {
		if !there.Load() {
			return io.EOF
		}
		return nil
	}))
	var kept []driver.Send
	for i := range topics {
		send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: fmt.Sprint("recipe/", i), Retained: true})
		require.NoError(t, err)
		kept = append(kept, send)
	}
	begin, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "begin"})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	for _, send := range append(kept, kept[0]) { // of which the first one is sent last then
		require.NoError(t, send(t.Context(), &reading{}))
	}
	there.Store(true)
	require.Eventually(t, func() bool { return begin(t.Context(), &reading{}) == nil }, 10*time.Second, 100*time.Microsecond)
	for i := range topics {
		require.Equal(t, fmt.Sprint("recipe/", (i+1)%topics), next(t, b.got).Topic)
	}
	require.Equal(t, "begin", next(t, b.got).Topic)
}

// Whatever a connection needs goes with it. A program can go on for years on a network that is lost every minute.
func TestKeepsNothingOfAConnection(t *testing.T) {
	const many = 5000
	network, may := make(pipes, 1), make(chan struct{})
	b := on(network)
	b.heard = func(_ *packets.ControlPacket, c net.Conn) {
		_, _ = (&packets.Connack{Properties: &packets.Properties{}}).WriteTo(c)
		c.Close()
	}
	b.serve(t)
	d := program("broker", func(cfg *autopaho.ClientConfig) {
		cfg.PacketTimeout, cfg.KeepAlive = time.Millisecond, 1 // so nothing waits for any of them much longer than a second
		cfg.ReconnectBackoff = autopaho.NewConstantBackoff(time.Microsecond)
		cfg.AttemptConnection = func(ctx context.Context, _ autopaho.ClientConfig, _ *url.URL) (net.Conn, error) {
			select {
			case <-may:
				return network.dial(), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	})
	opening := make(chan error, 1)
	go func() { opening <- d.Open(t.Context()) }()
	may <- struct{}{}
	require.NoError(t, next(t, opening))
	defer d.Close()
	may <- struct{}{} // once the first one is over
	objects := func() int {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int(m.HeapObjects)
	}
	before := objects()
	for range many {
		may <- struct{}{}
	}
	require.Eventually(t, func() bool { return objects() < before+many/2 }, 10*time.Second, 50*time.Millisecond)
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
					grant(ask, c)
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
			if err := d.Close(); tc.retained {
				require.ErrorContains(t, err, fmt.Sprintf("no broker has got the last message of %q", secret.Name))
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

// Somebody can have the broker forget the last message of a topic. It says so with one of no bytes that
// is retained. Any other one of no bytes is a message, and so is each of them if the topic is not retained.
func TestForgetsWithTheBroker(t *testing.T) {
	open, gone, nothing := "open", driver.ErrDeleted.Error(), ""
	for name, tc := range map[string]struct {
		retained, forgets bool
		first, joining    []string // what comes, for whoever is there first and who joins later
	}{
		"the last message of a topic":          {true, true, []string{open, gone}, nil},
		"but not for each that is of no bytes": {true, false, []string{open, nothing}, []string{nothing}},
		"nor if the topic is not retained":     {false, true, []string{open, nothing}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			ep := driver.Endpoint{Name: door.Name, Retained: tc.retained}
			b := listen(t, "127.0.0.1:0")
			b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
				if ask.Subscriptions[0].RetainAsPublished != tc.retained {
					return packets.SubackUnspecifiederror, true // or it would not say which of them are
				}
				if n == 1 { // since the driver may ask again
					send(c, ask, packets.Publish{Topic: ep.Name, Payload: []byte(open), Retain: true})
					send(c, ask, packets.Publish{Topic: ep.Name, Retain: tc.forgets})
				}
				return granted(n, ask, c)
			}
			b.serve(t)
			d := program(b.Addr().String())
			receive, err := driver.DeclareSubscriber(d, ep, driver.Reading{})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			for _, comes := range [][]string{tc.first, tc.joining} {
				told, got := make(sink, 10), make(chan string, 10)
				_, err = receive(reader{told, func(m driver.Message) {
					assert.Equal(t, ep.Name, m.Name())
					if data, ok := m.(driver.Encoded); ok {
						got <- string(data.Data)
					} else {
						got <- m.Decode(new(reading)).Error()
					}
				}})
				require.NoError(t, err)
				require.NoError(t, next(t, told))
				for _, what := range comes {
					require.Equal(t, what, next(t, got))
				}
				time.Sleep(20 * time.Millisecond)
				require.Empty(t, told)
				require.Empty(t, got)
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
// If it has left, nobody but Close can say that it may not have arrived. Otherwise whoever has sent it
// was told.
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
			begun, ended := make(chan struct{}), make(chan struct{})
			network := over(line{close: sync.OnceFunc(func() { close(ended) }), write: func(data []byte) error {
				if begins(data, packets.PUBLISH) {
					close(begun)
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
			ctx, giveUp := context.WithCancel(t.Context())
			defer giveUp()
			sent, closed := make(chan error, 1), make(chan error, 1)
			go func() { sent <- send(ctx, &reading{1}) }()
			if stuck {
				next(t, begun)
				giveUp()
				err := next(t, sent)
				require.ErrorIs(t, err, context.Canceled)
				require.NotErrorIs(t, err, driver.ErrNotSent, "as far as anybody knows by then")
			} else {
				require.NoError(t, next(t, sent))
			}
			go func() { closed <- d.Close() }()
			err = next(t, closed)
			close(left)
			if stuck {
				require.NoError(t, err, "whoever has sent it knows that it may not have left")
				return
			}
			require.ErrorContains(t, err, "may not have read what was sent last")
			require.ErrorContains(t, err, "the broker does not read")
			require.ErrorIs(t, next(t, ends), syscall.ECONNRESET)
		})
	}
}

// answers says how it went to answer each request.
type answers chan error

func (a answers) Handle(ctx context.Context, _ driver.Message, answer driver.Answer) {
	a <- answer(ctx, &reading{}, nil)
}
func (answers) Fail(error) {}
func (answers) Recover()   {}

// If the connection ends just as the driver closes, what was sent last may not have arrived, and nobody else
// says so. That is of interest only if something was sent. And no broker may ever have got a message that is
// kept, however long ago it was sent.
func TestCloseSaysWhatMayBeLost(t *testing.T) {
	const unread, kept = "the broker may not have read what was sent last", `no broker has got the last message of "greenhouse/door"`
	valve := driver.Endpoint{Name: "greenhouse/valve"}
	sends := func(retained bool) func(t *testing.T, d driver.Driver) func() {
		return func(t *testing.T, d driver.Driver) func() {
			send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: door.Name, Retained: retained})
			require.NoError(t, err)
			return func() { require.NoError(t, send(t.Context(), &reading{})) }
		}
	}
	const (
		asItCloses = iota // the connection ends just then
		never             // there is one
		before            // the driver closes it has ended
	)
	for name, tc := range map[string]struct {
		uses func(t *testing.T, d driver.Driver) (then func())
		when int
		why  string
	}{
		"a message":         {sends(false), asItCloses, unread},
		"one that is kept":  {sends(true), asItCloses, unread},
		"even if it is all": {sends(true), never, kept},
		"but not what left on one that was lost before": {sends(false), before, ""},
		"nor if it is kept":                             {sends(true), before, ""},
		"an answer": {func(t *testing.T, d driver.Driver) func() {
			answered := make(answers, 1)
			require.NoError(t, driver.DeclareServer(d, valve, answered))
			return func() { require.NoError(t, next(t, answered)) }
		}, asItCloses, unread},
		"nor a request that nobody waits for any more": {func(t *testing.T, d driver.Driver) func() {
			call, err := driver.DeclareCaller(d, valve)
			require.NoError(t, err)
			return func() {
				ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
				defer cancel()
				_, err := call(ctx, &reading{})
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.NotErrorIs(t, err, driver.ErrNotSent)
			}
		}, asItCloses, ""},
		"nor anything if there was nothing": {func(t *testing.T, d driver.Driver) func() {
			receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: temperature.Name}, driver.Reading{})
			require.NoError(t, err)
			return func() {
				told := make(sink, 1)
				_, err := receive(told)
				require.NoError(t, err)
				require.NoError(t, next(t, told))
			}
		}, asItCloses, ""},
	} {
		t.Run(name, func(t *testing.T) {
			var closing, apart atomic.Bool
			apart.Store(tc.when == never)
			b, there := listen(t, "127.0.0.1:0"), make(chan net.Conn, 1)
			b.heard = func(p *packets.ControlPacket, c net.Conn) {
				if p.Type == packets.CONNECT {
					put(t, there, c)
				}
				if closing.Load() {
					c.Close()
				}
			}
			b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
				if strings.HasPrefix(ask.Subscriptions[0].Topic, "$share/") {
					send(c, ask, packets.Publish{Topic: "requests/" + valve.Name, Payload: []byte("{}"), Properties: &packets.Properties{ResponseTopic: "elsewhere"}})
				}
				return granted(n, ask, c)
			}
			b.serve(t)
			d := program(b.Addr().String(), over(good, func(autopaho.ClientConfig) error {
				if apart.Load() {
					return io.EOF
				}
				return nil
			}))
			then := tc.uses(t, d)
			receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "greenhouse/humidity"}, driver.Reading{})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			then()
			if tc.when == before {
				said := make(sink, 10)
				_, err := receive(said)
				require.NoError(t, err)
				require.NoError(t, next(t, said))
				apart.Store(true)
				next(t, there).Close()
				require.Error(t, next(t, said))
			}
			closing.Store(true)
			if err := d.Close(); tc.why != "" {
				require.ErrorContains(t, err, tc.why)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// patient is a context that is asked, as the last thing before a message leaves, whether it is over. The answer
// takes until it may come.
type patient struct {
	context.Context
	asked, may chan struct{}
}

func (p patient) Err() error {
	p.asked <- struct{}{}
	select {
	case <-p.may:
		return nil
	case <-p.Done():
		return p.Context.Err()
	}
}

// There can come to be a connection just then. What it is given by then may be lost with it, and nobody would say so.
// So it is given nothing.
func TestCloseGivesNothingToANewConnection(t *testing.T) {
	b, there := listen(t, "127.0.0.1:0"), make(chan struct{})
	asked, connected := make(chan struct{}), make(chan struct{})
	b.connect = func(int, *packets.Connect) {
		close(asked)
		wait(t, connected)
	}
	b.heard = func(p *packets.ControlPacket, c net.Conn) {
		if p.Type == packets.PUBLISH {
			c.Close() // before the broker has read it
		}
	}
	b.serve(t)
	d := program(b.Addr().String(), over(good, func(autopaho.ClientConfig) error {
		select {
		case <-there:
			return nil
		default:
			return io.EOF
		}
	}))
	send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: door.Name, Retained: true})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	close(there)
	next(t, asked)
	ctx := patient{t.Context(), make(chan struct{}, 10), make(chan struct{})}
	sent, closed := make(chan error, 1), make(chan error, 1)
	go func() { sent <- send(ctx, &reading{}) }()
	next(t, ctx.asked) // so now it is its turn, and all others wait for theirs
	close(connected)
	time.Sleep(50 * time.Millisecond) // the driver has heard of that by then
	go func() { closed <- d.Close() }()
	time.Sleep(50 * time.Millisecond) // and of this
	close(ctx.may)
	require.NoError(t, next(t, sent))
	require.ErrorContains(t, next(t, closed), `no broker has got the last message of "greenhouse/door"`)
}

// A broker can be told to send a program more than that asks for, and to have it confirm that. If the client library
// has to do so while the driver waits for the broker, it is its turn to write.
func TestCloseLetsTheClientLibraryAnswer(t *testing.T) {
	const number = 7
	b := listen(t, "127.0.0.1:0")
	received, completed := make(chan struct{}), make(chan struct{})
	var last atomic.Bool
	b.heard = func(p *packets.ControlPacket, c net.Conn) {
		switch p.Type {
		case packets.PUBLISH:
			_, _ = (&packets.Publish{Topic: "news", QoS: 2, PacketID: number, Properties: &packets.Properties{}}).WriteTo(c)
		case packets.PUBREC:
			close(received)
		case packets.UNSUBSCRIBE:
			if !last.Swap(true) {
				_, _ = (&packets.Pubrel{PacketID: number, Properties: &packets.Properties{}}).WriteTo(c)
			}
		case packets.PUBCOMP:
			close(completed)
		}
	}
	b.serve(t)
	d := program(b.Addr().String())
	send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: temperature.Name})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	require.NoError(t, send(t.Context(), &reading{}))
	next(t, received)
	begun := time.Now()
	require.NoError(t, d.Close())
	require.Less(t, time.Since(begun), 2*time.Second)
	next(t, completed)
}

// The driver may just be telling the broker who has gone, on a network that takes nothing any more. Once it is
// done with that there is no connection any more.
func TestCloseSaysWhatMayBeLostHoweverLongItTakes(t *testing.T) {
	t.Parallel()
	b, told := listen(t, "127.0.0.1:0"), make(sink, 10)
	b.serve(t)
	begun, ended := make(chan struct{}), make(chan struct{})
	untilItEnds := sync.OnceFunc(func() {
		close(begun)
		<-ended
		<-told // that it has
	})
	stuck := line{close: sync.OnceFunc(func() { close(ended) }), write: func(data []byte) error {
		if begins(data, packets.UNSUBSCRIBE) {
			untilItEnds()
		}
		return nil
	}}
	d := program(b.Addr().String(), over(stuck, func(autopaho.ClientConfig) error {
		select {
		case <-begun:
			return io.EOF
		default:
			return nil
		}
	}), func(cfg *autopaho.ClientConfig) { cfg.KeepAlive = 3600 })
	send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: temperature.Name})
	require.NoError(t, err)
	goes, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: door.Name}, driver.Reading{})
	require.NoError(t, err)
	stays, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "greenhouse/humidity"}, driver.Reading{})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	stop, err := goes(make(sink, 10))
	require.NoError(t, err)
	_, err = stays(told)
	require.NoError(t, err)
	require.NoError(t, next(t, told))
	require.NoError(t, send(t.Context(), &reading{1}))
	require.NoError(t, stop())
	next(t, begun)
	err = d.Close()
	require.ErrorContains(t, err, "may not have read what was sent last")
	require.ErrorContains(t, err, "the broker does not read")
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
