package mqttdriver_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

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
	takes     packets.Properties                // what it says of itself
	connect   func(n int, who *packets.Connect) // is called before it says so
	subscribe func(n int, ask *packets.Subscribe, c net.Conn) (reason byte, says bool)
	asked     chan struct{}         // it was asked for a subscription
	dropped   chan string           // and need not send for this one any more
	got       chan *packets.Publish // what it was sent
}

func listen(t *testing.T, address string) *broker {
	t.Helper()
	l, err := net.Listen("tcp", address)
	require.NoError(t, err)
	return &broker{
		Listener:  l,
		connect:   func(int, *packets.Connect) {},
		subscribe: granted,
		asked:     make(chan struct{}, 100),
		dropped:   make(chan string, 100),
		got:       make(chan *packets.Publish, 100),
	}
}

func granted(int, *packets.Subscribe, net.Conn) (byte, bool) { return packets.SubackGrantedQoS0, true }

// send sends m for the subscription that ask asks for.
func send(c net.Conn, ask *packets.Subscribe, m packets.Publish) {
	if m.Properties == nil {
		m.Properties = &packets.Properties{}
	}
	m.Properties.SubscriptionIdentifier = ask.Properties.SubscriptionIdentifier
	_, _ = m.WriteTo(c)
}

func (b *broker) serve(t *testing.T) {
	var serving sync.WaitGroup
	t.Cleanup(func() {
		b.Close()
		serving.Wait()
	})
	serving.Go(func() {
		for connections, subscriptions := 1, 0; ; connections++ {
			c, err := b.Accept()
			if err != nil {
				return
			}
			// Or a test that fails would wait for a program that goes on.
			context.AfterFunc(t.Context(), func() { c.Close() })
			for { // one connection at a time is enough
				p, err := packets.ReadPacket(c)
				if err != nil {
					break
				}
				switch m := p.Content.(type) {
				case *packets.Connect:
					b.connect(connections, m)
					_, _ = (&packets.Connack{Properties: &b.takes}).WriteTo(c)
				case *packets.Pingreq:
					_, _ = packets.NewControlPacket(packets.PINGRESP).WriteTo(c)
				case *packets.Publish:
					put(t, b.got, m)
				case *packets.Subscribe:
					put(t, b.asked, struct{}{})
					subscriptions++
					if reason, says := b.subscribe(subscriptions, m, c); says {
						_, _ = (&packets.Suback{PacketID: m.PacketID, Properties: &packets.Properties{}, Reasons: []byte{reason}}).WriteTo(c)
					}
				case *packets.Unsubscribe:
					put(t, b.dropped, strings.Join(m.Topics, " "))
					_, _ = (&packets.Unsuback{PacketID: m.PacketID, Properties: &packets.Properties{}, Reasons: make([]byte, len(m.Topics))}).WriteTo(c)
				}
			}
			c.Close()
		}
	})
}

// put is for the broker to put v into c, or the test ends without room for it.
func put[T any](t *testing.T, c chan<- T, v T) {
	select {
	case c <- v:
	case <-t.Context().Done():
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

// wait is for the broker to wait until c is closed, or the test ends without that.
func wait(t *testing.T, c <-chan struct{}) {
	select {
	case <-c:
	case <-t.Context().Done():
	}
}

// hear has the hooks of n put into a channel what they are told.
func hear(n *threepio.Node) (said chan string) {
	said = make(chan string, 100)
	n.Hooks.Failing = func(threepio.Endpoint, error) { said <- "failing" }
	n.Hooks.Recovered = func(threepio.Endpoint) { said <- "recovered" }
	return said
}

func program(address string, says ...func(cfg *autopaho.ClientConfig)) driver.Driver {
	return speaking(driver.JSON, address, says...)
}

func speaking(c driver.Codec, address string, says ...func(cfg *autopaho.ClientConfig)) driver.Driver {
	cfg := autopaho.ClientConfig{
		ServerUrls:       []*url.URL{{Scheme: "mqtt", Host: address}},
		ReconnectBackoff: autopaho.NewConstantBackoff(time.Millisecond),
		ConnectTimeout:   10 * time.Second, // or it tries again if the machine is busy
		ClientConfig:     paho.ClientConfig{ClientID: "program", PacketTimeout: 10 * time.Second},
	}
	for _, f := range says {
		f(&cfg)
	}
	return mqttdriver.New(cfg, c)
}

// line is a connection on which things take their time, or go wrong.
type line struct {
	net.Conn
	write func(data []byte) error // is called before that is written
	close func()                  // is called before it ends
}

// good is one on which nothing does.
var good = line{write: func([]byte) error { return nil }, close: func() {}}

func (l line) Write(data []byte) (int, error) {
	if err := l.write(data); err != nil {
		return 0, err
	}
	return l.Conn.Write(data)
}

func (l line) Close() error {
	l.close()
	return l.Conn.Close()
}

// over has a program connect with l. Before that, may is called with all that the driver has
// told the client library, and says why it cannot.
func over(l line, may func(cfg autopaho.ClientConfig) error) func(cfg *autopaho.ClientConfig) {
	return func(cfg *autopaho.ClientConfig) {
		cfg.AttemptConnection = func(_ context.Context, cfg autopaho.ClientConfig, u *url.URL) (net.Conn, error) {
			if err := may(cfg); err != nil {
				return nil, err
			}
			c, err := net.Dial("tcp", u.Host)
			if err != nil {
				return nil, err
			}
			l := l
			l.Conn = c
			return packets.NewThreadSafeConn(l), nil
		}
	}
}

func TestSubscriptionThatGoesWrong(t *testing.T) {
	const notAuthorized = 0x87
	for name, tc := range map[string]struct {
		first  func(c net.Conn) (reason byte, says bool)
		again  bool
		answer time.Duration // is given up after that
	}{
		"the broker refuses it":                {func(net.Conn) (byte, bool) { return notAuthorized, true }, false, time.Minute},
		"the broker does not answer":           {func(net.Conn) (byte, bool) { return 0, false }, true, time.Second},
		"the connection is lost in the middle": {func(c net.Conn) (byte, bool) { c.Close(); return 0, false }, true, time.Minute},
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

			n := threepio.New(program(b.Addr().String(), func(cfg *autopaho.ClientConfig) { cfg.PacketTimeout = tc.answer }))
			said := hear(n)
			threepio.NewState(n, temperature, threepio.NeverStale)
			require.NoError(t, n.Open(t.Context()))
			defer n.Close()

			require.Equal(t, "failing", next(t, said))
			if tc.again {
				require.Equal(t, "recovered", next(t, said))
			}
			time.Sleep(300 * time.Millisecond)
			require.Empty(t, said)
			if tc.again {
				require.Len(t, b.asked, 2)
			} else {
				require.Len(t, b.asked, 1, "it has said no")
			}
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

// Whoever starts to read when there is no connection hears why there is none.
func TestSaysWhyThereIsNoConnection(t *testing.T) {
	const nobody = "127.0.0.1:1"
	n := threepio.New(program(nobody, func(cfg *autopaho.ClientConfig) {
		cfg.ReconnectBackoff = func(attempt int) time.Duration { return time.Duration(attempt) * time.Hour }
	}))
	said := make(chan error, 10)
	n.Hooks.Failing = func(_ threepio.Endpoint, err error) { said <- err }
	s := threepio.NewStream(n, temperature)
	require.NoError(t, n.Open(t.Context()))
	defer n.Close()
	_, err := s.Subscribe(1)
	require.NoError(t, err)
	require.ErrorContains(t, next(t, said), nobody)
}

// watching is a codec that knows which of the bytes it has seen are still there.
type watching struct {
	driver.Codec
	mu   sync.Mutex
	seen []weak.Pointer[byte]
}

func (w *watching) watch(data []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.seen = append(w.seen, weak.Make(&data[0]))
}

func (w *watching) Marshal(v any) ([]byte, error) {
	data, err := w.Codec.Marshal(v)
	w.watch(data)
	return data, err
}

func (w *watching) Unmarshal(data []byte, v any) error {
	w.watch(data)
	return w.Codec.Unmarshal(data, v)
}

// kept returns how many messages the driver keeps, since nobody else does.
func (w *watching) kept() (n int) {
	runtime.GC()
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, p := range w.seen {
		if p.Value() != nil {
			n++
		}
	}
	return n
}

// The last message of each topic is kept for whoever comes to read it as well, and for when
// the connection is lost. A program can go on for long when nobody needs either any more, and
// hold on to a node that is closed.
func TestKeepsNoMessageForNobody(t *testing.T) {
	const rooms = 10
	photo := strings.Repeat("x", 10_000)
	b := listen(t, "127.0.0.1:0")
	b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
		if ask.Subscriptions[0].Topic == temperature.Name {
			return 0, false
		}
		for i := range rooms {
			send(c, ask, packets.Publish{Topic: fmt.Sprintf("greenhouse/%d/photo", i), Payload: fmt.Appendf(nil, "%q", photo), Retain: true})
		}
		return granted(n, ask, c)
	}
	b.serve(t)

	for range 10 { // since it is not always the same that comes first as it closes
		w := &watching{Codec: driver.JSON}
		keeps := func(messages int) {
			t.Helper()
			require.Eventually(t, func() bool { return w.kept() == messages }, 10*time.Second, time.Millisecond, "%d are kept", messages)
		}
		n := threepio.New(speaking(w, b.Addr().String()))
		photos := threepio.NewStream(n, threepio.Topic[string]{Name: "greenhouse/{number}/photo", Retained: true})
		mine := threepio.NewPublisher(n, threepio.Topic[string]{Name: "greenhouse/mine/photo", Retained: true})
		unanswered := threepio.NewStream(n, temperature)
		require.NoError(t, n.Open(t.Context()))
		defer n.Close()
		read := func() *threepio.Subscription[string] {
			t.Helper()
			sub, err := photos.Subscribe(rooms)
			require.NoError(t, err)
			for range rooms {
				next(t, sub.C)
			}
			next(t, b.asked)
			return sub
		}

		sub := read()
		keeps(rooms)
		require.NoError(t, sub.Close())
		keeps(0)

		read()
		require.NoError(t, mine.Send(t.Context(), &photo))
		keeps(rooms + 1)
		_, err := unanswered.Subscribe(1)
		require.NoError(t, err)
		next(t, b.asked) // so it waits for the broker when it is to close
		require.NoError(t, n.Close())
		keeps(0)
		runtime.KeepAlive(n)
	}
}

// A driver learns what a broker takes only when it connects. A retained message can have
// been sent by then, and would end this connection and every one that begins with it.
func TestRetainedMessageThatTheBrokerDoesNotTake(t *testing.T) {
	for why, takes := range map[string]packets.Properties{
		"the broker keeps no last message": {RetainAvailable: new(byte)},
		"the broker takes 34":              {MaximumPacketSize: new(uint32(34))}, // which is what the other one makes
	} {
		t.Run(why, func(t *testing.T) {
			b := listen(t, "127.0.0.1:0")
			b.takes = takes
			b.serve(t)
			var there atomic.Bool
			n := threepio.New(program(b.Addr().String(), over(good, func(autopaho.ClientConfig) error {
				if !there.Load() {
					return errors.New("nobody is there")
				}
				return nil
			})))
			kept, sent := threepio.NewPublisher(n, door), threepio.NewPublisher(n, temperature)
			require.NoError(t, n.Open(t.Context()))
			defer n.Close()
			large := &reading{1_000_000_000_000_000_000}
			require.NoError(t, kept.Send(t.Context(), large), "as far as anybody knows by now")
			require.ErrorIs(t, sent.Send(t.Context(), &reading{1}), threepio.ErrNotSent)

			there.Store(true)
			require.Eventually(t, func() bool { return sent.Send(t.Context(), &reading{2}) == nil }, 10*time.Second, time.Millisecond)
			require.Equal(t, temperature.Name, next(t, b.got).Topic)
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
	require.Equal(t, temperature.Name, next(t, b.got).Topic)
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

	// Requests and answers travel under such names, so a procedure may have one.
	for _, name := range []string{"requests/valve", "answers/valve", "requests/{all...}"} {
		n := threepio.New(program("127.0.0.1:1"))
		require.ErrorIs(t, threepio.NewStream(n, threepio.Topic[reading]{Name: name}).Err(), errors.ErrUnsupported, name)
		if !driver.IsPattern(name) {
			require.ErrorIs(t, threepio.NewPublisher(n, threepio.Topic[reading]{Name: name}).Err(), errors.ErrUnsupported, name)
			require.NoError(t, threepio.NewClient(n, threepio.Procedure[reading, reading]{Name: name}, time.Second).Err(), name)
		}
		require.ErrorContains(t, n.Open(t.Context()), "is for requests and answers")
	}

	n := threepio.New(program("127.0.0.1:1"))
	defer n.Close()
	kept := threepio.NewState(n, door, threepio.NeverStale)
	other := threepio.NewState(n, threepio.Topic[reading]{Name: door.Name}, threepio.NeverStale)
	require.NoError(t, kept.Err())
	require.ErrorContains(t, other.Err(), "as retained and as not retained")
}

// Somebody else on the broker can send whatever they like where requests go. MQTT calls it
// one if it says where the answer goes, whether or not it says which one that is.
func TestHandlesOnlyRequests(t *testing.T) {
	const name = "requests/greenhouse/valve/set"
	b := listen(t, "127.0.0.1:0")
	b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
		send(c, ask, packets.Publish{Topic: name, Payload: []byte(`{"N":1}`)})
		forWhom := packets.Publish{Topic: name, Payload: []byte(`{"N":3}`), Properties: &packets.Properties{ResponseTopic: "elsewhere"}}
		_, _ = forWhom.WriteTo(c) // nobody has asked for that
		send(c, ask, packets.Publish{Topic: name, Payload: []byte(`{"N":2}`), Properties: &packets.Properties{ResponseTopic: "elsewhere"}})
		return granted(n, ask, c)
	}
	b.serve(t)
	n := threepio.New(program(b.Addr().String()))
	defer n.Close()
	handled := make(chan int, 10)
	threepio.Handle(n, threepio.Procedure[reading, reading]{Name: "greenhouse/valve/set"},
		func(_ context.Context, r *reading) (*reading, error) { handled <- r.N; return r, nil })
	require.NoError(t, n.Open(t.Context()))

	answer := next(t, b.got)
	require.Equal(t, "elsewhere", answer.Topic)
	require.JSONEq(t, `{"N":2}`, string(answer.Payload))
	time.Sleep(20 * time.Millisecond)
	require.Len(t, handled, 1)
}

// Whoever hears that a program is open can call it.
func TestOpenReturnsOnceTheBrokerKnows(t *testing.T) {
	var answered atomic.Bool
	b := listen(t, "127.0.0.1:0")
	b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
		time.Sleep(20 * time.Millisecond)
		answered.Store(true)
		return granted(n, ask, c)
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

// handler handles each request by calling itself.
type handler func()

func (h handler) Handle(context.Context, driver.Message, driver.Answer) { h() }
func (handler) Fail(error)                                              {}
func (handler) Recover()                                                {}

// When Close returns the connection has ended, and so has whoever handles a request. The
// client library may still hand on a message, which is for nobody then.
func TestClose(t *testing.T) {
	for what, slow := range map[string]struct{ connection, handler time.Duration }{
		"waits for the connection": {connection: 50 * time.Millisecond},
		"waits for the handler":    {handler: 50 * time.Millisecond},
	} {
		t.Run(what, func(t *testing.T) {
			b := listen(t, "127.0.0.1:0")
			b.serve(t)
			var ended, handled atomic.Bool
			library := make(chan autopaho.ClientConfig, 1)
			network := line{write: func([]byte) error { return nil }, close: func() { time.Sleep(slow.connection); ended.Store(true) }}
			d := program(b.Addr().String(), over(network, func(cfg autopaho.ClientConfig) error { put(t, library, cfg); return nil }))
			handling := make(chan struct{}, 10)
			require.NoError(t, driver.DeclareServer(d, driver.Endpoint{Name: "valve"}, handler(func() {
				handling <- struct{}{}
				time.Sleep(slow.handler)
				handled.Store(true)
			})))
			require.NoError(t, d.Open(t.Context()))

			request := paho.PublishReceived{Packet: &paho.Publish{Topic: "requests/valve", Properties: &paho.PublishProperties{
				SubscriptionIdentifier: new(1), ResponseTopic: "elsewhere",
			}}}
			received := next(t, library).OnPublishReceived[0]
			_, err := received(request)
			require.NoError(t, err)
			next(t, handling)
			require.NoError(t, d.Close())
			require.True(t, ended.Load())
			require.True(t, handled.Load())

			_, err = received(request)
			require.NoError(t, err)
			time.Sleep(20 * time.Millisecond)
			require.Empty(t, handling)
		})
	}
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
			b := listen(t, "127.0.0.1:0")
			b.serve(t)
			var bad atomic.Bool
			mended := make(chan struct{})
			network := line{close: func() {}, write: func(data []byte) error {
				if !bad.Load() || data[0] == packets.PINGREQ<<4 { // the client library sends one as soon as it is connected
					return nil
				}
				return tc.write(mended)
			}}
			n := threepio.New(program(b.Addr().String(), over(network, func(autopaho.ClientConfig) error { return nil })))
			sent := threepio.NewPublisher(n, temperature)
			require.NoError(t, n.Open(t.Context()))
			defer n.Close()
			defer close(mended)
			bad.Store(true)
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			err := sent.Send(ctx, &reading{1})
			bad.Store(false)
			require.ErrorIs(t, err, tc.fails)
			require.NotErrorIs(t, err, threepio.ErrNotSent)
		})
	}
}

// A broker is asked for a topic once, however many read it, and hears when nobody does any
// more. What it is to keep it is sent once, whatever else there is to tell it.
func TestTellsTheBrokerOnce(t *testing.T) {
	b := listen(t, "127.0.0.1:0")
	b.serve(t)
	n := threepio.New(program(b.Addr().String()))
	kept := threepio.NewPublisher(n, door)
	one, other := threepio.NewStream(n, temperature), threepio.NewStream(n, temperature)
	require.NoError(t, n.Open(t.Context()))
	defer n.Close()
	quiet := func() {
		t.Helper()
		time.Sleep(20 * time.Millisecond)
		require.Empty(t, b.asked)
		require.Empty(t, b.dropped)
		require.Empty(t, b.got)
	}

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
	stop, err := receive(sink{&works})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return connected.Load() >= times }, time.Minute, time.Millisecond)
	require.NoError(t, stop())
	require.Zero(t, wrong.Load())
}

// sink knows whether it works, as far as it is told.
type sink struct{ works *atomic.Bool }

func (sink) Deliver(driver.Message) {}
func (s sink) Fail(error)           { s.works.Store(false) }
func (s sink) Recover()             { s.works.Store(true) }

// While the broker has not confirmed where answers go, none could arrive. So nobody is asked.
func TestAsksNobodyWhileNoAnswerCouldArrive(t *testing.T) {
	lose, confirm := make(chan struct{}), make(chan struct{})
	b := listen(t, "127.0.0.1:0")
	b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
		if n == 1 {
			go func() { wait(t, lose); c.Close() }()
		} else {
			wait(t, confirm)
		}
		return granted(n, ask, c)
	}
	b.serve(t)
	n := threepio.New(program(b.Addr().String()))
	valve := threepio.NewClient(n, threepio.Procedure[reading, reading]{Name: "greenhouse/valve"}, 100*time.Millisecond)
	require.NoError(t, n.Open(t.Context()))
	defer n.Close()
	call := func() error { _, err := valve.Call(t.Context(), &reading{}); return err }
	next(t, b.asked)
	require.ErrorIs(t, call(), threepio.ErrNoAnswer)
	next(t, b.got)

	close(lose)
	next(t, b.asked)
	require.ErrorIs(t, call(), threepio.ErrNotSent)
	close(confirm)
	require.Eventually(t, func() bool { return errors.Is(call(), threepio.ErrNoAnswer) }, 10*time.Second, time.Millisecond)
	next(t, b.got)
	require.Empty(t, b.got)
}

// A call that nobody answers is forgotten once it is given up.
func TestForgetsWhatIsNotAnswered(t *testing.T) {
	b := listen(t, "127.0.0.1:0")
	b.serve(t)
	n := threepio.New(program(b.Addr().String()))
	valve := threepio.NewClient(n, threepio.Procedure[reading, reading]{Name: "greenhouse/valve"}, 50*time.Millisecond)
	require.NoError(t, n.Open(t.Context()))
	defer n.Close()
	go func() {
		for {
			select {
			case <-b.got:
			case <-t.Context().Done():
				return
			}
		}
	}()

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
