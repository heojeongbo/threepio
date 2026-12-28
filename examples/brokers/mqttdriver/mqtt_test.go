package mqttdriver_test

import (
	"context"
	"errors"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio/examples/brokers/mqttdriver"
)

type reading struct{ N int }

var (
	temperature = threepio.Topic[reading]{Name: "greenhouse/temperature"}
	door        = threepio.Topic[reading]{Name: "greenhouse/door", Retained: true}
)

// broker does what a real one hardly ever does. The tests on real ones are in the package
// above.
type broker struct {
	net.Listener
	takes     packets.Properties // what it says of itself
	subscribe func(n int, ask net.Conn) (reason byte, says bool)
	asked     chan struct{}         // it was asked for a subscription
	got       chan *packets.Publish // what it was sent
}

func listen(t *testing.T, address string) *broker {
	t.Helper()
	l, err := net.Listen("tcp", address)
	require.NoError(t, err)
	return &broker{
		Listener:  l,
		subscribe: func(int, net.Conn) (byte, bool) { return packets.SubackGrantedQoS0, true },
		asked:     make(chan struct{}, 100),
		got:       make(chan *packets.Publish, 100),
	}
}

func (b *broker) serve(t *testing.T) {
	var serving sync.WaitGroup
	t.Cleanup(func() {
		b.Close()
		serving.Wait()
	})
	serving.Go(func() {
		n := 0
		for {
			c, err := b.Accept()
			if err != nil {
				return
			}
			for { // one connection at a time is enough
				p, err := packets.ReadPacket(c)
				if err != nil {
					break
				}
				switch m := p.Content.(type) {
				case *packets.Connect:
					_, _ = (&packets.Connack{Properties: &b.takes}).WriteTo(c)
				case *packets.Pingreq:
					_, _ = packets.NewControlPacket(packets.PINGRESP).WriteTo(c)
				case *packets.Publish:
					b.got <- m
				case *packets.Subscribe:
					n++
					if reason, says := b.subscribe(n, c); says {
						_, _ = (&packets.Suback{PacketID: m.PacketID, Properties: &packets.Properties{}, Reasons: []byte{reason}}).WriteTo(c)
					}
					b.asked <- struct{}{}
				}
			}
			c.Close()
		}
	})
}

func program(address string) driver.Driver {
	return mqttdriver.New(autopaho.ClientConfig{
		ServerUrls:       []*url.URL{{Scheme: "mqtt", Host: address}},
		ReconnectBackoff: autopaho.NewConstantBackoff(time.Millisecond),
		ClientConfig:     paho.ClientConfig{ClientID: "program", PacketTimeout: 50 * time.Millisecond},
	}, driver.JSON)
}

func TestSubscriptionThatGoesWrong(t *testing.T) {
	const notAuthorized = 0x87
	yes := func(int, net.Conn) (byte, bool) { return packets.SubackGrantedQoS0, true }
	for name, tc := range map[string]struct {
		first func(n int, c net.Conn) (reason byte, says bool)
		again bool
	}{
		"the broker refuses it":                {func(int, net.Conn) (byte, bool) { return notAuthorized, true }, false},
		"the broker does not answer":           {func(int, net.Conn) (byte, bool) { return 0, false }, true},
		"the connection is lost in the middle": {func(_ int, c net.Conn) (byte, bool) { c.Close(); return 0, false }, true},
	} {
		t.Run(name, func(t *testing.T) {
			b := listen(t, "127.0.0.1:0")
			b.subscribe = func(n int, c net.Conn) (byte, bool) {
				if n == 1 {
					return tc.first(n, c)
				}
				return yes(n, c)
			}
			b.serve(t)

			failing, recovered := make(chan error, 100), make(chan struct{}, 100)
			n := threepio.New(program(b.Addr().String()))
			n.Hooks.Failing = func(_ threepio.Endpoint, err error) { failing <- err }
			n.Hooks.Recovered = func(threepio.Endpoint) { recovered <- struct{}{} }
			threepio.NewState(n, temperature, threepio.NeverStale)
			require.NoError(t, n.Open(t.Context()))
			defer n.Close()

			<-failing
			time.Sleep(500 * time.Millisecond)
			require.Len(t, failing, 0)
			if tc.again {
				require.Len(t, recovered, 1)
				require.Len(t, b.asked, 2)
			} else {
				require.Len(t, recovered, 0)
				require.Len(t, b.asked, 1, "it has said no")
			}
		})
	}
}

// A driver learns what a broker takes only when it connects. A retained message can have
// been sent by then, and would end this connection and every one that begins with it.
func TestRetainedMessageThatTheBrokerDoesNotTake(t *testing.T) {
	for why, takes := range map[string]packets.Properties{
		"the broker keeps no last message": {RetainAvailable: new(byte)},
		"the broker takes 40":              {MaximumPacketSize: new(uint32(40))},
	} {
		t.Run(why, func(t *testing.T) {
			b := listen(t, "127.0.0.1:0")
			address := b.Addr().String()
			b.Close() // for now

			n := threepio.New(program(address))
			kept, sent := threepio.NewPublisher(n, door), threepio.NewPublisher(n, temperature)
			require.NoError(t, n.Open(t.Context()))
			defer n.Close()
			large := &reading{1_000_000_000_000_000_000}
			require.NoError(t, kept.Send(t.Context(), large), "as far as anybody knows by now")
			require.ErrorIs(t, sent.Send(t.Context(), &reading{1}), threepio.ErrNotSent)

			b = listen(t, address)
			b.takes = takes
			b.serve(t)
			require.Eventually(t, func() bool { return sent.Send(t.Context(), &reading{2}) == nil }, 10*time.Second, time.Millisecond)
			require.Equal(t, temperature.Name, (<-b.got).Topic)
			err := kept.Send(t.Context(), large)
			require.ErrorIs(t, err, threepio.ErrNotSent)
			require.ErrorContains(t, err, why)
		})
	}
}

// nothing is a message of no bytes, which MQTT takes for the wish to have none kept.
type nothing struct{}

func (nothing) Marshal(any) ([]byte, error) { return nil, nil }
func (nothing) Unmarshal([]byte, any) error { return nil }

func TestRetainedMessageOfNoBytes(t *testing.T) {
	b := listen(t, "127.0.0.1:0")
	b.serve(t)
	d := mqttdriver.New(autopaho.ClientConfig{ServerUrls: []*url.URL{{Scheme: "mqtt", Host: b.Addr().String()}}}, nothing{})
	n := threepio.New(d)
	kept, sent := threepio.NewPublisher(n, door), threepio.NewPublisher(n, temperature)
	require.NoError(t, n.Open(t.Context()))
	defer n.Close()
	require.ErrorIs(t, kept.Send(t.Context(), &reading{}), threepio.ErrNotSent)
	require.NoError(t, sent.Send(t.Context(), &reading{}))
	require.Equal(t, temperature.Name, (<-b.got).Topic)
}

func TestEndpointsThatAreRefused(t *testing.T) {
	for _, name := range []string{"$SYS/uptime", "greenhouse/+", "greenhouse/#", "green\x00house", "green\xffhouse"} {
		n := threepio.New(program("127.0.0.1:1"))
		publisher := threepio.NewPublisher(n, threepio.Topic[reading]{Name: name})
		state := threepio.NewState(n, threepio.Topic[reading]{Name: name}, threepio.NeverStale)
		client := threepio.NewClient(n, threepio.Procedure[reading, reading]{Name: name}, time.Second)
		require.ErrorIs(t, errors.Join(publisher.Err()), errors.ErrUnsupported, name)
		require.ErrorIs(t, state.Err(), errors.ErrUnsupported, name)
		require.ErrorIs(t, client.Err(), errors.ErrUnsupported, name)
		threepio.Handle(n, threepio.Procedure[reading, reading]{Name: name},
			func(_ context.Context, r *reading) (*reading, error) { return r, nil })
		err := n.Open(t.Context())
		require.Equal(t, 4, strings.Count(err.Error(), "MQTT has no topic of the name"))
	}

	n := threepio.New(program("127.0.0.1:1"))
	defer n.Close()
	kept := threepio.NewState(n, door, threepio.NeverStale)
	other := threepio.NewState(n, threepio.Topic[reading]{Name: door.Name}, threepio.NeverStale)
	require.NoError(t, kept.Err())
	require.ErrorContains(t, other.Err(), "as retained and as not retained")
}

// Whoever hears that a program is open can call it.
func TestOpenReturnsOnceTheBrokerKnows(t *testing.T) {
	var answered atomic.Bool
	b := listen(t, "127.0.0.1:0")
	b.subscribe = func(int, net.Conn) (byte, bool) {
		time.Sleep(20 * time.Millisecond)
		answered.Store(true)
		return packets.SubackGrantedQoS0, true
	}
	b.serve(t)
	n := threepio.New(program(b.Addr().String()))
	defer n.Close()
	threepio.Handle(n, threepio.Procedure[reading, reading]{Name: "greenhouse/valve/set"},
		func(_ context.Context, r *reading) (*reading, error) { return r, nil })
	require.NoError(t, n.Open(t.Context()))
	require.True(t, answered.Load())
}

func TestOpen(t *testing.T) {
	t.Run("fails without an address", func(t *testing.T) {
		n := threepio.New(mqttdriver.New(autopaho.ClientConfig{}, driver.JSON))
		require.Error(t, n.Open(t.Context()))
		require.NoError(t, n.Close())
	})
	t.Run("gives up with its context", func(t *testing.T) {
		silent := listen(t, "127.0.0.1:0") // it takes the connection, and that is all
		defer silent.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, threepio.New(program(silent.Addr().String())).Open(ctx), context.DeadlineExceeded)
	})
}
