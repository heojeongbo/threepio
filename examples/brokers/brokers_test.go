// Package brokers_test checks the drivers of this module on real brokers. Each runs in a
// container, so it needs docker.
package brokers_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/paho"
	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/drivertest"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio/examples/brokers/mqttdriver"
	"github.com/heojeongbo/threepio/examples/brokers/natsdriver"
)

type (
	reading  struct{ N int }
	request  struct{ N int }
	response struct{ N int }
)

// broker is a kind of broker, and once it has been started, one of that kind.
type broker struct {
	image   string
	config  string   // what it reads from /broker.conf when it starts
	command []string // what starts it in there
	port    string
	hello   string // what has it answer, unless it speaks first
	retains bool   // keeps the last message of a topic
	missed  bool   // says so if nobody serves a procedure
	longest int    // how many bytes a name can have
	program func(b broker) driver.Driver
	codec   driver.Codec
	name    string        // of its container
	address string        // of its port on this machine
	quiet   time.Duration // after which its programs give up the connection, if not what the driver has
}

var programs atomic.Int32

var brokers = map[string]broker{
	"MQTT": {
		image:   "eclipse-mosquitto:2.1.4-alpine",
		config:  "listener 1883\nallow_anonymous true\n",
		command: []string{"mosquitto", "-c", "/broker.conf"},
		port:    "1883",
		hello:   "\x10\x0d\x00\x04MQTT\x05\x02\x00\x05\x00\x00\x00", // a CONNECT
		retains: true,
		longest: 65_511,
		codec:   driver.JSON,
		program: func(b broker) driver.Driver {
			return mqttdriver.New(autopaho.ClientConfig{
				ServerUrls:       []*url.URL{{Scheme: "mqtt", Host: b.address}},
				KeepAlive:        uint16(b.quiet / time.Second),
				ReconnectBackoff: autopaho.NewConstantBackoff(10 * time.Millisecond),
				ClientConfig:     paho.ClientConfig{ClientID: fmt.Sprint("program-", programs.Add(1))},
			}, b.codec)
		},
	},
	"NATS": {
		image:   "nats:2.15.4-alpine",
		command: []string{"nats-server", "-c", "/broker.conf"},
		port:    "4222",
		missed:  true,
		longest: 3_500,
		codec:   driver.JSON,
		program: func(b broker) driver.Driver {
			opts := []nats.Option{nats.ReconnectWait(10 * time.Millisecond), nats.ReconnectJitter(5*time.Millisecond, 0)}
			if b.quiet > 0 {
				opts = append(opts, nats.PingInterval(b.quiet), nats.FlusherTimeout(b.quiet))
			}
			return natsdriver.New(b.address, b.codec, opts...)
		},
	},
}

// onEach runs f on one of each kind, all at once.
func onEach(t *testing.T, f func(t *testing.T, b broker)) {
	t.Parallel()
	for kind, b := range brokers {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			f(t, b.run(t))
		})
	}
}

// run returns one of the kind, which runs until the test is over.
func (b broker) run(t *testing.T) broker {
	t.Helper()
	b.name = docker(t, append([]string{
		"run", "-d", "--label", "threepio", "-p", "127.0.0.1::" + b.port,
		"--sysctl", "net.ipv4.tcp_wmem=4096 16384 131072", // so that much of what the broker sends has to wait there
		b.image,
		"sh", "-c", `printf %s "$0" >/broker.conf; while :; do test -e /tmp/down || "$@"; sleep 0.01; done`, b.config,
	}, b.command...)...)
	t.Cleanup(func() { docker(t, "rm", "-f", "-v", b.name) })
	b.address = docker(t, "port", b.name, b.port)
	b.answers(t)
	return b
}

func docker(t testing.TB, args ...string) string {
	t.Helper()
	var said strings.Builder // which is no part of the result: that it has to pull the image, say
	cmd := exec.Command("docker", args...)
	cmd.Stderr = &said
	out, err := cmd.Output()
	require.NoError(t, err, "docker %s: %s", strings.Join(args, " "), &said)
	return strings.TrimSpace(string(out))
}

// kill ends the broker, until it is started again by the function that kill returns, with
// nothing of what it knew. The container goes on. If that ended too, docker would keep an
// attempt to connect from meanwhile, and let the broker have it when it is back. To MQTT that
// is the same program connecting once more, which ends its connection.
func (b broker) kill(t testing.TB) (start func()) {
	t.Helper()
	docker(t, "exec", b.name, "sh", "-c", `touch /tmp/down && pkill -9 "$0"`, b.command[0])
	return func() {
		docker(t, "exec", b.name, "rm", "/tmp/down")
		b.answers(t)
	}
}

// answers waits until the broker does. That something takes a connection says little: it is
// docker, which ends it again as long as there is nobody behind it.
func (b broker) answers(t testing.TB) {
	t.Helper()
	require.Eventually(t, func() bool {
		c, err := net.Dial("tcp", b.address)
		if err != nil {
			return false
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(time.Second))
		_, _ = c.Write([]byte(b.hello))
		_, err = c.Read(make([]byte, 1))
		return err == nil
	}, 30*time.Second, 10*time.Millisecond)
}

// node opens one on the broker with what declare declares on it.
func (b broker) node(t testing.TB, declare func(n *threepio.Node)) {
	t.Helper()
	n := threepio.New(b.program(b))
	t.Cleanup(func() { require.NoError(t, n.Close()) })
	declare(n)
	require.NoError(t, n.Open(t.Context()))
}

// next returns the message that arrives next, which has to be soon.
func next(t *testing.T, sub *threepio.Subscription[reading]) threepio.Message[reading] {
	t.Helper()
	select {
	case m := <-sub.C:
		return m
	case <-time.After(10 * time.Second):
		require.Fail(t, "nothing arrives")
		return threepio.Message[reading]{}
	}
}

// conforms runs the suite for a driver whose topics are on b, and whose codec is given. kill ends all
// brokers that it needs.
func conforms(t *testing.T, b broker, codec *drivertest.Codec, program func() driver.Driver, kill func(t testing.TB) (start func())) {
	s := drivertest.Suite[reading, request, response]{
		Pair:      func(testing.TB) (driver.Driver, driver.Driver) { return program(), program() },
		Topic:     driver.Endpoint{Name: "greenhouse/temperature"},
		Pattern:   driver.Endpoint{Name: "{where}/temperature"},
		Message:   func(i int) *reading { return &reading{i} },
		Procedure: driver.Endpoint{Name: "greenhouse/valve/set"},
		Request:   func(i int) *request { return &request{i} },
		Response:  func(req *request) *response { return &response{req.N * 2} },
		Encoding:  codec.Encoding,
		Interrupt: func(t testing.TB, _, _ driver.Driver) (mend func()) { return kill(t) },
		Settle:    60 * time.Millisecond,
	}
	if b.retains {
		s.Retained = driver.Endpoint{Name: "greenhouse/door", Retained: true}
		s.Delete = func(t testing.TB, _, _ driver.Driver) {
			docker(t, "exec", b.name, "mosquitto_pub", "-t", s.Retained.Name, "--retain", "--null-message")
		}
	}
	s.Run(t)
}

func TestDriver(t *testing.T) {
	onEach(t, func(t *testing.T, b broker) {
		codec := &drivertest.Codec{Codec: driver.JSON}
		b.codec = codec
		conforms(t, b, codec, func() driver.Driver { return b.program(b) }, b.kill)
	})
}

// A program can be on two brokers at once, here with its topics on one and its procedures on the other.
func TestMux(t *testing.T) {
	t.Parallel()
	topics, procedures := brokers["MQTT"].run(t), brokers["NATS"].run(t)
	codec := &drivertest.Codec{Codec: driver.JSON}
	topics.codec, procedures.codec = codec, codec
	program := func() driver.Driver {
		return threepio.Mux(topics.program(topics), threepio.Route{
			Match:  func(ep threepio.Endpoint) bool { return ep.Procedure },
			Driver: procedures.program(procedures),
		})
	}
	t.Run("that is one driver like any other", func(t *testing.T) {
		conforms(t, topics, codec, program, func(t testing.TB) (start func()) {
			one, other := topics.kill(t), procedures.kill(t)
			return func() { one(); other() }
		})
	})

	// What becomes of one broker is nothing to whoever uses the other.
	t.Run("one goes on while the other is down", func(t *testing.T) {
		x := require.New(t)
		temperature := threepio.Topic[reading]{Name: "greenhouse/temperature"}
		gate := threepio.Topic[reading]{Name: "greenhouse/gate", Retained: true} // on which nothing is left from before
		valve := threepio.Procedure[request, response]{Name: "greenhouse/valve/set"}
		trouble := make(chan string, 100)
		hooks := threepio.Hooks{
			Failing:   func(ep threepio.Endpoint, _ error) { trouble <- ep.Name + " fails" },
			Recovered: func(ep threepio.Endpoint) { trouble <- ep.Name + " works" },
		}
		a, b := threepio.New(program()), threepio.New(program())
		defer a.Close()
		defer b.Close()
		a.Hooks, b.Hooks = hooks, hooks
		publisher, last := threepio.NewPublisher(a, temperature), threepio.NewPublisher(a, gate)
		client := threepio.NewClient(a, valve, 5*time.Second)
		stream, state := threepio.NewStream(b, temperature), threepio.NewState(b, gate, threepio.NeverStale)
		threepio.Handle(b, valve, func(_ context.Context, req *request) (*response, error) { return &response{req.N * 2}, nil })
		x.NoError(b.Open(t.Context()))
		x.NoError(a.Open(t.Context()))
		sub, err := stream.Subscribe(100)
		x.NoError(err)
		defer sub.Close()

		sent := 0
		send := func() error { sent++; return publisher.Send(t.Context(), &reading{sent}) }
		call := func() error {
			resp, err := client.Call(t.Context(), &request{21})
			if err == nil && resp.N != 42 {
				err = fmt.Errorf("the answer is %d", resp.N)
			}
			return err
		}
		arrives := func() {
			x.Eventually(func() bool { return send() == nil && len(sub.C) > 0 }, 10*time.Second, 10*time.Millisecond)
			for m := next(t, sub); m.Value.N < sent; m = next(t, sub) {
			}
		}
		hears := func(what ...string) { // each of them once
			var got []string
			for range what {
				select {
				case s := <-trouble:
					got = append(got, s)
				case <-time.After(10 * time.Second):
					x.Fail("nobody says so", "%v, but %v", what, got)
				}
			}
			x.ElementsMatch(what, got)
			x.Empty(trouble)
		}
		is := func(n int) bool { m, ok := state.Last(); return ok && m.Value.N == n }
		arrives()
		x.NoError(call())
		x.NoError(last.Send(t.Context(), &reading{1}))
		x.Eventually(func() bool { return is(1) }, 10*time.Second, time.Millisecond)

		start := topics.kill(t)
		hears("greenhouse/temperature fails", "greenhouse/gate fails")
		x.NoError(call())
		x.ErrorIs(send(), threepio.ErrNotSent)
		x.NoError(last.Send(t.Context(), &reading{2}), "it is kept until there is a connection")
		x.True(is(1), "it is the last one that has arrived")
		start()
		hears("greenhouse/temperature works", "greenhouse/gate works")
		x.Eventually(func() bool { return is(2) }, 10*time.Second, time.Millisecond, "only the one from before is there")
		arrives()

		start = procedures.kill(t)
		hears("greenhouse/valve/set fails")
		x.ErrorIs(call(), threepio.ErrNotSent)
		arrives()
		start()
		hears("greenhouse/valve/set works")
		x.Eventually(func() bool { return call() == nil }, 10*time.Second, 10*time.Millisecond)

		topics.kill(t)
		hears("greenhouse/temperature fails", "greenhouse/gate fails")
		x.NoError(last.Send(t.Context(), &reading{3}))
		x.ErrorContains(a.Close(), `"greenhouse/gate"`, "since no broker has got it")
		x.NoError(b.Close())
		x.Empty(trouble)
	})
}

// What was sent while the network stood still can arrive once it goes on, if it was on its
// way. It is not overtaken then, and what was given up before that does not arrive.
func TestShortStandstill(t *testing.T) {
	type photo struct {
		N      int
		Pixels []byte
	}
	onEach(t, func(t *testing.T, b broker) {
		b.quiet = time.Minute // it is short, however busy the machine is that docker runs on
		topic := threepio.Topic[photo]{Name: "greenhouse/photo"}
		var publisher *threepio.Publisher[photo]
		var stream *threepio.Stream[photo]
		b.node(t, func(n *threepio.Node) {
			n.Hooks.Failing = func(_ threepio.Endpoint, err error) { t.Error(err) }
			publisher = threepio.NewPublisher(n, topic)
			stream = threepio.NewStream(n, topic)
		})
		sub, err := stream.Subscribe(1000)
		require.NoError(t, err)
		defer sub.Close()

		sent, notSent := 0, map[int]bool{}
		send := func(limit time.Duration) error {
			ctx, cancel := context.WithTimeout(t.Context(), limit)
			defer cancel()
			sent++
			err := publisher.Send(ctx, &photo{sent, make([]byte, 500_000)})
			notSent[sent] = errors.Is(err, threepio.ErrNotSent)
			return err
		}
		docker(t, "pause", b.name)
		const short = 50 * time.Millisecond        // of which encoding it can take 20
		for len(notSent) < 5 || !notSent[sent-4] { // until there is no room for a while
			_ = send(short)
		}
		docker(t, "unpause", b.name)
		for range 5 {
			_ = send(short) // while there comes to be some
		}
		require.NoError(t, send(10*time.Second))

		for last := 0; last < sent; {
			select {
			case m := <-sub.C:
				require.Greater(t, m.Value.N, last)
				require.False(t, notSent[m.Value.N], "%d of %d was given up", m.Value.N, sent)
				last = m.Value.N
			case <-time.After(10 * time.Second):
				require.Fail(t, "the last one does not arrive")
			}
		}
	})
}

// A network can come to a standstill that nobody is told of. What is sent or called then
// ends with its context all the same, although the client libraries take none for that. In
// the end the driver notices, says so, and is back when the network is. That goes for a program
// that only reads as well, and so has nothing that could get stuck.
func TestStandstill(t *testing.T) {
	onEach(t, func(t *testing.T, b broker) {
		reads := make(chan string, 100)
		b.node(t, func(n *threepio.Node) {
			n.Hooks.Failing = func(threepio.Endpoint, error) { reads <- "failing" }
			n.Hooks.Recovered = func(threepio.Endpoint) { reads <- "recovered" }
			threepio.NewState(n, threepio.Topic[reading]{Name: "greenhouse/humidity"}, threepio.NeverStale)
		})
		var (
			photo       *threepio.Publisher[[]byte]
			temperature *threepio.Publisher[reading]
			now         *threepio.State[reading]
			valve       *threepio.Client[request, response]
		)
		said := make(chan string, 100)
		b.node(t, func(n *threepio.Node) {
			n.Hooks.Failing = func(threepio.Endpoint, error) { said <- "failing" }
			n.Hooks.Recovered = func(threepio.Endpoint) { said <- "recovered" }
			topic := threepio.Topic[reading]{Name: "greenhouse/temperature"}
			photo = threepio.NewPublisher(n, threepio.Topic[[]byte]{Name: "greenhouse/photo"})
			temperature = threepio.NewPublisher(n, topic)
			now = threepio.NewState(n, topic, threepio.NeverStale)
			valve = threepio.NewClient(n, threepio.Procedure[request, response]{Name: "greenhouse/valve/set"}, time.Minute)
		})
		hears := func(what string) {
			t.Helper()
			for _, said := range []chan string{said, reads} {
				select {
				case s := <-said:
					require.Equal(t, what, s)
				case <-time.After(30 * time.Second):
					require.Fail(t, "nobody says "+what)
				}
			}
		}
		ends := func(f func(ctx context.Context) error) error {
			t.Helper()
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			begun := time.Now()
			err := f(ctx)
			require.Less(t, time.Since(begun), 2*time.Second)
			return err
		}
		large := make([]byte, 500_000)
		send := func(ctx context.Context) error { return photo.Send(ctx, &large) }
		call := func(ctx context.Context) error { _, err := valve.Call(ctx, &request{}); return err }

		docker(t, "pause", b.name)
		for !errors.Is(ends(send), threepio.ErrNotSent) {
			// There still is room on the way, or this one is what fills it.
		}
		require.Error(t, ends(call))
		hears("failing")

		docker(t, "unpause", b.name)
		hears("recovered")
		require.NoError(t, temperature.Send(t.Context(), &reading{1}))
		require.Eventually(t, func() bool { r, ok := now.Get(); return ok && r.N == 1 }, 10*time.Second, time.Millisecond)
	})
}

func TestDetails(t *testing.T) {
	onEach(t, func(t *testing.T, b broker) {
		// A broker ends the connection of whoever sends it more than it takes.
		t.Run("a message that is too large is refused, and ends no connection", func(t *testing.T) {
			topic := threepio.Topic[[]byte]{Name: "greenhouse/photo", Retained: b.retains}
			var photo *threepio.Publisher[[]byte]
			var latest *threepio.State[[]byte]
			b.node(t, func(n *threepio.Node) {
				n.Hooks.Failing = func(_ threepio.Endpoint, err error) { t.Error(err) }
				photo = threepio.NewPublisher(n, topic)
				latest = threepio.NewState(n, topic, threepio.NeverStale)
			})
			large, small := make([]byte, 3_000_000), []byte("small")
			require.ErrorIs(t, photo.Send(t.Context(), &large), threepio.ErrNotSent)
			require.NoError(t, photo.Send(t.Context(), &small))
			require.Eventually(t, func() bool { p, ok := latest.Get(); return ok && string(*p) == "small" }, 10*time.Second, time.Millisecond)
		})

		// The broker has it from somebody who sends the same retained.
		t.Run("a topic that is not retained has nothing old", func(t *testing.T) {
			if !b.retains {
				t.Skip("nobody can")
			}
			topic := threepio.Topic[reading]{Name: "greenhouse/humidity"}
			var retained, plain *threepio.Publisher[reading]
			var kept *threepio.State[reading]
			b.node(t, func(n *threepio.Node) {
				topic := threepio.Topic[reading]{Name: topic.Name, Retained: true}
				retained = threepio.NewPublisher(n, topic)
				kept = threepio.NewState(n, topic, threepio.NeverStale)
			})
			require.NoError(t, retained.Send(t.Context(), &reading{-1}))
			require.Eventually(t, func() bool { _, ok := kept.Get(); return ok }, 10*time.Second, time.Millisecond)
			var stream *threepio.Stream[reading]
			b.node(t, func(n *threepio.Node) {
				plain = threepio.NewPublisher(n, topic)
				stream = threepio.NewStream(n, topic)
			})
			sub, err := stream.Subscribe(1000)
			require.NoError(t, err)
			defer sub.Close()
			require.Eventually(t, func() bool { // until the broker knows of the subscription
				require.NoError(t, plain.Send(t.Context(), &reading{1}))
				return len(sub.C) > 0
			}, 10*time.Second, 10*time.Millisecond)
			require.Equal(t, 1, (<-sub.C).Value.N)
		})

		t.Run("a program hears what it sends once it has begun to read", func(t *testing.T) {
			topic := threepio.Topic[reading]{Name: "cellar/temperature"}
			var sends *threepio.Publisher[reading]
			var stream *threepio.Stream[reading]
			b.node(t, func(n *threepio.Node) { sends, stream = threepio.NewPublisher(n, topic), threepio.NewStream(n, topic) })
			for i := range 20 {
				sub, err := stream.Subscribe(1)
				require.NoError(t, err)
				require.NoError(t, sends.Send(t.Context(), &reading{i}))
				require.Equal(t, i, next(t, sub).Value.N)
				require.NoError(t, sub.Close())
			}
		})

		t.Run("the longest names are none too long", func(t *testing.T) {
			parts := make([]string, 190)
			for i := range parts {
				parts[i] = strings.Repeat("x", b.longest/len(parts)-1)
			}
			name := strings.Join(parts, "/")
			name += strings.Repeat("x", b.longest-len(name))
			var asks *threepio.Client[reading, reading]
			var sends *threepio.Publisher[reading]
			var last *threepio.State[reading]
			b.node(t, func(n *threepio.Node) {
				valve := threepio.Procedure[reading, reading]{Name: name}
				threepio.Handle(n, valve, func(_ context.Context, r *reading) (*reading, error) { return r, nil })
				asks = threepio.NewClient(n, valve, 10*time.Second)
				sends = threepio.NewPublisher(n, threepio.Topic[reading]{Name: name})
				last = threepio.NewState(n, threepio.Topic[reading]{Name: name}, threepio.NeverStale)
			})
			r, err := asks.Call(t.Context(), &reading{1})
			require.NoError(t, err)
			require.Equal(t, 1, r.N)
			require.NoError(t, sends.Send(t.Context(), &reading{2}))
			require.Eventually(t, func() bool { r, ok := last.Get(); return ok && r.N == 2 }, 10*time.Second, time.Millisecond)
		})

		// Mosquitto holds it back if something else still waits for the network by then.
		t.Run("the last message comes, however much comes before it", func(t *testing.T) {
			if !b.retains {
				t.Skip("nobody has it")
			}
			photo := threepio.Topic[[]byte]{Name: "cellar/photo", Retained: true}
			door := threepio.Topic[reading]{Name: "cellar/door", Retained: true}
			var photos *threepio.Publisher[[]byte]
			var doors *threepio.Publisher[reading]
			var kept, last *threepio.State[reading]
			b.node(t, func(n *threepio.Node) {
				photos, doors = threepio.NewPublisher(n, photo), threepio.NewPublisher(n, door)
				kept = threepio.NewState(n, door, threepio.NeverStale)
			})
			large := make([]byte, 1_000_000)
			require.NoError(t, photos.Send(t.Context(), &large))
			require.NoError(t, doors.Send(t.Context(), &reading{1}))
			require.Eventually(t, func() bool { _, ok := kept.Get(); return ok }, 10*time.Second, time.Millisecond)
			b.node(t, func(n *threepio.Node) {
				threepio.NewState(n, photo, threepio.NeverStale)
				last = threepio.NewState(n, door, threepio.NeverStale)
			})
			require.Eventually(t, func() bool { _, ok := last.Get(); return ok }, 10*time.Second, time.Millisecond)
		})

		// To MQTT, greenhouse/# is the greenhouse as well.
		t.Run("a pattern of all that is below a name is not the name itself", func(t *testing.T) {
			var greenhouse, door *threepio.Publisher[reading]
			var below *threepio.Stream[reading]
			b.node(t, func(n *threepio.Node) {
				greenhouse = threepio.NewPublisher(n, threepio.Topic[reading]{Name: "greenhouse"})
				door = threepio.NewPublisher(n, threepio.Topic[reading]{Name: "greenhouse/door"})
				below = threepio.NewStream(n, threepio.Topic[reading]{Name: "greenhouse/{below...}"})
			})
			sub, err := below.Subscribe(100)
			require.NoError(t, err)
			defer sub.Close()
			require.Eventually(t, func() bool { // until the broker knows of the subscription
				require.NoError(t, door.Send(t.Context(), &reading{}))
				return len(sub.C) > 0
			}, 10*time.Second, 10*time.Millisecond)
			require.NoError(t, greenhouse.Send(t.Context(), &reading{1}))
			require.NoError(t, door.Send(t.Context(), &reading{2}))
			for m := next(t, sub); m.Value.N != 2; m = next(t, sub) {
				require.Equal(t, "greenhouse/door", m.Name)
			}
		})

		// To a broker, requests and answers are messages like any other.
		t.Run("a pattern of all topics is neither requests nor answers", func(t *testing.T) {
			valve := threepio.Procedure[reading, reading]{Name: "greenhouse/valve"}
			var asks *threepio.Client[reading, reading]
			var door *threepio.Publisher[reading]
			var everything *threepio.Stream[reading]
			b.node(t, func(n *threepio.Node) {
				threepio.Handle(n, valve, func(_ context.Context, r *reading) (*reading, error) { return r, nil })
				everything = threepio.NewStream(n, threepio.Topic[reading]{Name: "{all...}"})
			})
			b.node(t, func(n *threepio.Node) {
				asks = threepio.NewClient(n, valve, 10*time.Second)
				door = threepio.NewPublisher(n, threepio.Topic[reading]{Name: "greenhouse/door"})
			})
			sub, err := everything.Subscribe(100)
			require.NoError(t, err)
			defer sub.Close()
			require.Eventually(t, func() bool { // until the broker knows of the subscription
				require.NoError(t, door.Send(t.Context(), &reading{}))
				return len(sub.C) > 0
			}, 10*time.Second, 10*time.Millisecond)
			_, err = asks.Call(t.Context(), &reading{1})
			require.NoError(t, err)
			require.NoError(t, door.Send(t.Context(), &reading{2}))
			for m := next(t, sub); m.Value.N != 2; m = next(t, sub) {
				require.Equal(t, "greenhouse/door", m.Name)
			}
		})

		// A NATS server says that nobody serves a procedure. But to it, whoever reads a subject
		// that requests travel on might be somebody who does.
		t.Run("a pattern can hide that nobody serves a procedure", func(t *testing.T) {
			hides := map[string]bool{"{all...}": true, "{site}/greenhouse/roof": true, "greenhouse/{part}": false}
			streams := map[string]*threepio.Stream[reading]{}
			var asks *threepio.Client[reading, reading]
			b.node(t, func(n *threepio.Node) {
				asks = threepio.NewClient(n, threepio.Procedure[reading, reading]{Name: "greenhouse/roof"}, 300*time.Millisecond)
				for pattern := range hides {
					streams[pattern] = threepio.NewStream(n, threepio.Topic[reading]{Name: pattern})
				}
			})
			ends := func(hidden bool) {
				t.Helper()
				want := threepio.ErrNoAnswer
				if b.missed && !hidden {
					want = threepio.ErrNotSent
				}
				_, err := asks.Call(t.Context(), &reading{})
				require.ErrorIs(t, err, want)
			}
			for pattern, hides := range hides {
				ends(false)
				sub, err := streams[pattern].Subscribe(1)
				require.NoError(t, err)
				ends(hides)
				require.NoError(t, sub.Close())
			}
		})

		t.Run("what cannot be encoded is not sent, and as an answer it is a refusal", func(t *testing.T) {
			odd := threepio.Procedure[reading, func()]{Name: "greenhouse/odd"}
			said := make(chan error, 1)
			b.node(t, func(n *threepio.Node) {
				n.Hooks.Failing = func(_ threepio.Endpoint, err error) { said <- err }
				threepio.Handle(n, odd, func(context.Context, *reading) (*func(), error) { return new(func()), nil })
			})
			var topic *threepio.Publisher[func()]
			var asks *threepio.Client[func(), reading]
			var answers *threepio.Client[reading, func()]
			b.node(t, func(n *threepio.Node) {
				topic = threepio.NewPublisher(n, threepio.Topic[func()]{Name: "greenhouse/odd"})
				asks = threepio.NewClient(n, threepio.Procedure[func(), reading]{Name: "greenhouse/odd"}, 10*time.Second)
				answers = threepio.NewClient(n, odd, 10*time.Second)
			})
			require.ErrorIs(t, topic.Send(t.Context(), new(func())), threepio.ErrNotSent)
			_, err := asks.Call(t.Context(), new(func()))
			require.ErrorIs(t, err, threepio.ErrNotSent)
			_, err = answers.Call(t.Context(), &reading{})
			require.ErrorIs(t, err, threepio.ErrRefused)
			require.ErrorContains(t, err, "unsupported type")
			require.ErrorContains(t, <-said, "encode the response")
		})

		// Which is what an answer with nothing set is in some encodings. A NATS server says that
		// nobody serves the procedure with a message of no bytes as well.
		t.Run("a refusal says why, and an answer of no bytes is one", func(t *testing.T) {
			b := b
			b.codec = nothing{}
			valve, roof := threepio.Procedure[reading, reading]{Name: "greenhouse/valve"}, threepio.Procedure[reading, reading]{Name: "greenhouse/roof"}
			var asks, asksRoof *threepio.Client[reading, reading]
			b.node(t, func(n *threepio.Node) {
				threepio.Handle(n, valve, func(_ context.Context, r *reading) (*reading, error) { return r, nil })
				threepio.Handle(n, roof, func(context.Context, *reading) (*reading, error) { return nil, errors.New("it is storming") })
			})
			b.node(t, func(n *threepio.Node) {
				asks, asksRoof = threepio.NewClient(n, valve, 10*time.Second), threepio.NewClient(n, roof, 10*time.Second)
			})
			_, err := asks.Call(t.Context(), &reading{})
			require.NoError(t, err)
			_, err = asksRoof.Call(t.Context(), &reading{})
			require.ErrorIs(t, err, threepio.ErrRefused)
			require.ErrorContains(t, err, "it is storming")
		})
	})
}

// nothing is a codec for which every message is no bytes at all.
type nothing struct{}

func (nothing) Marshal(any) ([]byte, error) { return nil, nil }
func (nothing) Unmarshal([]byte, any) error { return nil }
