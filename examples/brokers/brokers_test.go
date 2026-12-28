// Package brokers_test checks the drivers of this module on real brokers. Each runs in a
// container, so it needs docker.
package brokers_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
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
	run     []string // the image, and the command if it is not that of the image
	port    string
	hello   string // what has it answer, unless it speaks first
	retains bool   // keeps the last message of a topic
	program func(b broker) driver.Driver
	name    string        // of its container
	address string        // of its port on this machine
	quiet   time.Duration // after which its programs give up the connection, if not what the driver has
}

var programs atomic.Int32

var brokers = map[string]broker{
	"MQTT": {
		run:     []string{"eclipse-mosquitto:2.1.4-alpine", "mosquitto", "-c", "/mosquitto-no-auth.conf"},
		port:    "1883",
		hello:   "\x10\x0d\x00\x04MQTT\x05\x02\x00\x05\x00\x00\x00", // a CONNECT
		retains: true,
		program: func(b broker) driver.Driver {
			return mqttdriver.New(autopaho.ClientConfig{
				ServerUrls:       []*url.URL{{Scheme: "mqtt", Host: b.address}},
				KeepAlive:        uint16(b.quiet / time.Second),
				ReconnectBackoff: autopaho.NewConstantBackoff(10 * time.Millisecond),
				ClientConfig:     paho.ClientConfig{ClientID: fmt.Sprint("program-", programs.Add(1))},
			}, driver.JSON)
		},
	},
	"NATS": {
		run:  []string{"nats:2.15.4-alpine"},
		port: "4222",
		program: func(b broker) driver.Driver {
			opts := []nats.Option{nats.ReconnectWait(10 * time.Millisecond), nats.ReconnectJitter(5*time.Millisecond, 0)}
			if b.quiet > 0 {
				opts = append(opts, nats.PingInterval(b.quiet), nats.FlusherTimeout(b.quiet))
			}
			return natsdriver.New(b.address, driver.JSON, opts...)
		},
	},
}

// onEach runs f on one of each kind, all at once.
func onEach(t *testing.T, f func(t *testing.T, b broker)) {
	t.Parallel()
	for kind, b := range brokers {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			b.address = address(t)
			b.name = docker(t, append([]string{"run", "-d", "--label", "threepio", "-p", b.address + ":" + b.port}, b.run...)...)
			t.Cleanup(func() { docker(t, "rm", "-f", "-v", b.name) })
			b.answers(t)
			f(t, b)
		})
	}
}

var addresses atomic.Int32

// address returns one for a broker. It is chosen here, and not by docker, to be the same
// when the broker starts again. No system gives such a port to whoever connects to
// something, as programs do all the time that have lost their broker.
func address(t testing.TB) string {
	t.Helper()
	for {
		a := fmt.Sprint("127.0.0.1:", 20_000+(16*os.Getpid()+int(addresses.Add(1)))%10_000)
		if l, err := net.Listen("tcp", a); err == nil {
			require.NoError(t, l.Close())
			return a
		}
	}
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

func TestDriver(t *testing.T) {
	onEach(t, func(t *testing.T, b broker) {
		s := drivertest.Suite[reading, request, response]{
			Pair: func(testing.TB) (driver.Driver, driver.Driver) {
				return b.program(b), b.program(b)
			},
			Topic:     driver.Endpoint{Name: "greenhouse/temperature"},
			Pattern:   driver.Endpoint{Name: "{where}/temperature"},
			Message:   func(i int) *reading { return &reading{i} },
			Procedure: driver.Endpoint{Name: "greenhouse/valve/set"},
			Request:   func(i int) *request { return &request{i} },
			Response:  func(req *request) *response { return &response{req.N * 2} },
			// It is started again with nothing of what it knew.
			Interrupt: func(t testing.TB, _, _ driver.Driver) (mend func()) {
				docker(t, "kill", b.name)
				return func() {
					docker(t, "start", b.name)
					b.answers(t)
				}
			},
			Settle: 60 * time.Millisecond,
		}
		if b.retains {
			s.Retained = driver.Endpoint{Name: "greenhouse/door", Retained: true}
		}
		s.Run(t)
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
		send := func() error {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer cancel()
			sent++
			err := publisher.Send(ctx, &photo{sent, make([]byte, 500_000)})
			notSent[sent] = errors.Is(err, threepio.ErrNotSent)
			return err
		}
		docker(t, "pause", b.name)
		for len(notSent) < 5 || !notSent[sent-4] { // until there is no room for a while
			_ = send()
		}
		docker(t, "unpause", b.name)
		require.Eventually(t, func() bool { return send() == nil }, 10*time.Second, time.Millisecond)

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
// the end the driver notices, says so, and is back when the network is.
func TestStandstill(t *testing.T) {
	onEach(t, func(t *testing.T, b broker) {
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
			select {
			case s := <-said:
				require.Equal(t, what, s)
			case <-time.After(30 * time.Second):
				require.Fail(t, "nobody says "+what)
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
			b.node(t, func(n *threepio.Node) {
				retained = threepio.NewPublisher(n, threepio.Topic[reading]{Name: topic.Name, Retained: true})
			})
			require.NoError(t, retained.Send(t.Context(), &reading{-1}))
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
			require.NoError(t, door.Send(t.Context(), &reading{1}))
			for m := range sub.C {
				require.Equal(t, "greenhouse/door", m.Name)
				if m.Value.N == 1 {
					break
				}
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
			require.ErrorContains(t, <-said, "encode the response")
		})
	})
}
