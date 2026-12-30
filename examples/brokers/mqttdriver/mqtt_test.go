package mqttdriver_test

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
	"github.com/gorilla/websocket"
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
	takes     packets.Properties                         // what it says of itself
	heard     func(p *packets.ControlPacket, c net.Conn) // is called with whatever it is sent, before it does anything about that
	silent    atomic.Bool                                // it answers no ping
	connect   func(n int, who *packets.Connect)          // is called before it says that somebody is connected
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
		heard:     func(*packets.ControlPacket, net.Conn) {},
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
	var with packets.Properties
	if m.Properties != nil {
		with = *m.Properties
	}
	with.SubscriptionIdentifier = ask.Properties.SubscriptionIdentifier
	m.Properties = &with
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
			asks := map[string]*packets.Subscribe{} // for each topic
			for {                                   // one connection at a time is enough
				p, err := packets.ReadPacket(c)
				if err != nil {
					break
				}
				b.heard(p, c)
				switch m := p.Content.(type) {
				case *packets.Connect:
					b.connect(connections, m)
					_, _ = (&packets.Connack{Properties: &b.takes}).WriteTo(c)
				case *packets.Pingreq:
					if !b.silent.Load() {
						_, _ = packets.NewControlPacket(packets.PINGRESP).WriteTo(c)
					}
				case *packets.Publish:
					put(t, b.got, m)
					for _, asked := range []string{m.Topic, "$share/servers/" + m.Topic} {
						if ask := asks[asked]; ask != nil {
							send(c, ask, *m)
						}
					}
				case *packets.Subscribe:
					put(t, b.asked, struct{}{})
					asks[m.Subscriptions[0].Topic] = m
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

// begins reports whether data is the beginning of a packet of that kind.
func begins(data []byte, kind byte) bool { return len(data) > 0 && data[0]>>4 == kind }

// line is a connection on which things take their time, or go wrong. It knows no deadlines, since
// there are some that do not.
type line struct {
	net.Conn
	write func(data []byte) error // is called before that is written
	close func()                  // is called before it ends
}

func (line) SetDeadline(time.Time) error      { return errors.ErrUnsupported }
func (line) SetReadDeadline(time.Time) error  { return errors.ErrUnsupported }
func (line) SetWriteDeadline(time.Time) error { return errors.ErrUnsupported }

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
	for why, tc := range map[string]struct {
		takes  packets.Properties
		others int // that are retained, and that it takes
	}{
		"the broker keeps no last message": {packets.Properties{RetainAvailable: new(byte)}, 0},
		"the broker takes 34":              {packets.Properties{MaximumPacketSize: new(uint32(34))}, 10}, // or what temperature makes
	} {
		t.Run(why, func(t *testing.T) {
			b := listen(t, "127.0.0.1:0")
			b.takes = tc.takes
			b.serve(t)
			var there atomic.Bool
			n := threepio.New(program(b.Addr().String(), over(good, func(autopaho.ClientConfig) error {
				if !there.Load() {
					return errors.New("nobody is there")
				}
				return nil
			})))
			kept, sent := threepio.NewPublisher(n, door), threepio.NewPublisher(n, temperature)
			want := []string{temperature.Name}
			var others []*threepio.Publisher[reading]
			for i := range tc.others {
				topic := threepio.Topic[reading]{Name: fmt.Sprint("greenhouse/", i), Retained: true}
				others, want = append(others, threepio.NewPublisher(n, topic)), append(want, topic.Name)
			}
			require.NoError(t, n.Open(t.Context()))
			defer n.Close()
			large := &reading{1_000_000_000_000_000_000}
			require.NoError(t, kept.Send(t.Context(), large), "as far as anybody knows by now")
			for _, p := range others {
				require.NoError(t, p.Send(t.Context(), &reading{1}))
			}
			require.ErrorIs(t, sent.Send(t.Context(), &reading{1}), threepio.ErrNotSent)

			there.Store(true)
			require.Eventually(t, func() bool { return sent.Send(t.Context(), &reading{2}) == nil }, 10*time.Second, time.Millisecond)
			var arrived []string
			for range want {
				arrived = append(arrived, next(t, b.got).Topic)
			}
			require.ElementsMatch(t, want, arrived)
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

// huge is a message of more bytes than MQTT has a length for.
type huge struct{}

func (huge) Marshal(any) ([]byte, error) { return make([]byte, 1<<28), nil }
func (huge) Unmarshal([]byte, any) error { return nil }

// The client library ends the connection if it cannot write a message, and would end each one after
// that if this one was kept.
func TestMessageOfTooManyBytes(t *testing.T) {
	b := listen(t, "127.0.0.1:0")
	b.serve(t)
	n := threepio.New(speaking(huge{}, b.Addr().String()))
	said := hear(n)
	kept, sent := threepio.NewPublisher(n, door), threepio.NewPublisher(n, temperature)
	valve := threepio.NewClient(n, threepio.Procedure[reading, reading]{Name: "greenhouse/valve"}, time.Second)
	threepio.NewState(n, temperature, threepio.NeverStale)
	require.NoError(t, n.Open(t.Context()))
	defer n.Close()
	require.ErrorIs(t, kept.Send(t.Context(), &reading{}), threepio.ErrNotSent)
	require.ErrorIs(t, sent.Send(t.Context(), &reading{}), threepio.ErrNotSent)
	_, err := valve.Call(t.Context(), &reading{})
	require.ErrorIs(t, err, threepio.ErrNotSent)
	time.Sleep(50 * time.Millisecond)
	require.Empty(t, said)
	require.Empty(t, b.got)
}

func TestEndpointsThatAreRefused(t *testing.T) {
	tooLong, tooDeep := strings.Repeat("x", longest+1), strings.Repeat("x/", 190)+"x"
	for _, name := range []string{"$SYS/uptime", "greenhouse/+", "greenhouse/#", "green\x00house", "green\nhouse", "green\u0085house", "green\ufdd0house", "green\xffhouse", tooLong, tooDeep} {
		n := threepio.New(program("127.0.0.1:1"))
		publisher := threepio.NewPublisher(n, threepio.Topic[reading]{Name: name})
		state := threepio.NewState(n, threepio.Topic[reading]{Name: name}, threepio.NeverStale)
		client := threepio.NewClient(n, threepio.Procedure[reading, reading]{Name: name}, time.Second)
		require.ErrorIs(t, publisher.Err(), errors.ErrUnsupported, name)
		require.ErrorIs(t, state.Err(), errors.ErrUnsupported, name)
		require.ErrorIs(t, client.Err(), errors.ErrUnsupported, name)
		threepio.Handle(n, threepio.Procedure[reading, reading]{Name: name},
			func(_ context.Context, r *reading) (*reading, error) { return r, nil })
		err := n.Open(t.Context())
		require.Equal(t, 4, strings.Count(err.Error(), errors.ErrUnsupported.Error()))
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
	require.ErrorIs(t, other.Err(), errors.ErrUnsupported)
	require.ErrorContains(t, other.Err(), "as retained and as not retained")
}

// longest is how long a name can be. The client library cuts off what is more than MQTT has room for,
// and says nothing.
const longest = 65535 - len("$share/servers/requests/")

func TestTheLongestName(t *testing.T) {
	b := listen(t, "127.0.0.1:0")
	b.serve(t)
	n := threepio.New(program(b.Addr().String()))
	valve := threepio.Procedure[reading, reading]{Name: strings.Repeat("x", longest)}
	threepio.Handle(n, valve, func(_ context.Context, r *reading) (*reading, error) { return r, nil })
	client := threepio.NewClient(n, valve, 10*time.Second)
	require.NoError(t, n.Open(t.Context()))
	defer n.Close()
	r, err := client.Call(t.Context(), &reading{1})
	require.NoError(t, err)
	require.Equal(t, 1, r.N)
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

// A broker makes nothing of a part of a message. So one that has not left as a whole has not been sent.
// But as long as the network takes its time, nobody knows whether it will.
func TestSendOnABadNetwork(t *testing.T) {
	for name, tc := range map[string]struct {
		write  func(mended <-chan struct{}) error
		fails  error
		unsent bool
	}{
		"that breaks":                 {func(<-chan struct{}) error { return io.ErrClosedPipe }, io.ErrClosedPipe, true},
		"that takes nothing any more": {func(mended <-chan struct{}) error { <-mended; return nil }, context.DeadlineExceeded, false},
	} {
		t.Run(name, func(t *testing.T) {
			b := listen(t, "127.0.0.1:0")
			b.serve(t)
			var bad atomic.Bool
			mended := make(chan struct{})
			network := line{close: func() {}, write: func(data []byte) error {
				if !bad.Load() {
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
			require.Equal(t, tc.unsent, errors.Is(err, threepio.ErrNotSent))
		})
	}
}

// brittle is a connection on which nothing leaves any more once it is broken.
type brittle struct {
	net.Conn
	broken *atomic.Bool
}

func (b brittle) Write(data []byte) (int, error) {
	if b.broken.Load() {
		return 0, io.ErrClosedPipe
	}
	return b.Conn.Write(data)
}

func TestSendOnAWebsocketThatBreaks(t *testing.T) {
	b := listen(t, "127.0.0.1:0")
	address := b.Addr().String()
	b.Listener = upgrade(t, b.Listener, func(*http.Request) {})
	b.serve(t)
	var broken atomic.Bool
	d := program(address, func(cfg *autopaho.ClientConfig) {
		cfg.ServerUrls[0].Scheme = "ws"
		dial := func(network, address string) (net.Conn, error) {
			c, err := net.Dial(network, address)
			return brittle{c, &broken}, err
		}
		cfg.WebSocketCfg = &autopaho.WebSocketConfig{Dialer: func(*url.URL, *tls.Config) *websocket.Dialer {
			return &websocket.Dialer{Subprotocols: []string{"mqtt"}, NetDial: dial}
		}}
	})
	send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "door"})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	require.NoError(t, send(t.Context(), &reading{}))
	broken.Store(true)
	err = send(t.Context(), &reading{})
	require.ErrorIs(t, err, driver.ErrNotSent)
	require.ErrorIs(t, err, io.ErrClosedPipe)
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
	const times = 90 // which the broker keeps
	b := listen(t, "127.0.0.1:0")
	b.serve(t)
	d := program(b.Addr().String())
	send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: temperature.Name})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	unsent := map[string]bool{}
	for n := range times {
		takes := time.Duration(n%3) * 100 * time.Microsecond
		err := send(&brief{Context: t.Context(), over: make(chan struct{}), takes: takes}, &reading{n})
		if errors.Is(err, driver.ErrNotSent) {
			unsent[fmt.Sprintf(`{"N":%d}`, n)] = true
		} else if err != nil {
			require.ErrorIs(t, err, context.Canceled)
		}
	}
	require.NotEmpty(t, unsent)
	require.NoError(t, send(t.Context(), &reading{times}))
	for last := ""; last != fmt.Sprintf(`{"N":%d}`, times); {
		last = string(next(t, b.got).Payload)
		require.NotContains(t, unsent, last)
	}
}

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

// handler answers each request, and is called before that and each time that it hears of the connection.
type handler struct{ handle, hear func() }

func (h handler) Handle(ctx context.Context, _ driver.Message, answer driver.Answer) {
	h.handle()
	_ = answer(ctx, &reading{}, nil) // there may be no connection any more
}
func (h handler) Fail(error) { h.hear() }
func (h handler) Recover()   { h.hear() }

// reader is a sink that is called for each message.
type reader struct {
	sink
	deliver func(m driver.Message)
}

func (r reader) Deliver(m driver.Message) { r.deliver(m) }

// Whoever takes their time holds up nobody but themselves, be it with a message, or with what they
// hear of the connection. And once that is lost, they have nothing more to do with what came before,
// however often that happens.
func TestHoldsUpNobodyElse(t *testing.T) {
	lose, done := make(chan struct{}), make(chan struct{})
	b := listen(t, "127.0.0.1:0")
	b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
		if n%3 == 1 { // the first of a connection
			go func() {
				select {
				case <-lose:
					c.Close()
				case <-t.Context().Done():
				}
			}()
		}
		return granted(n, ask, c)
	}
	b.serve(t)
	d := program(b.Addr().String())
	topic, valve := driver.Endpoint{Name: "temperature"}, driver.Endpoint{Name: "valve"}
	send, err := driver.DeclarePublisher(d, topic)
	require.NoError(t, err)
	receive, err := driver.DeclareSubscriber(d, topic, driver.Reading{})
	require.NoError(t, err)
	call, err := driver.DeclareCaller(d, valve)
	require.NoError(t, err)
	heard := make(chan struct{}, 10)
	require.NoError(t, driver.DeclareServer(d, valve, handler{func() {}, func() { heard <- struct{}{}; <-done }}))
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	goOn := sync.OnceFunc(func() { close(done) })
	defer goOn()

	arrived, decoding, subscribed := make(chan struct{}, 10), make(chan struct{}, 10), make(chan error, 10)
	slow, quick := make(sink, 10), make(sink, 10)
	_, err = receive(reader{quick, func(driver.Message) { arrived <- struct{}{} }})
	require.NoError(t, err)
	_, err = receive(reader{slow, func(driver.Message) {
		decoding <- struct{}{}
		<-done
		_, err := receive(make(sink)) // which a decoder has no business to do, but it can
		subscribed <- err
	}})
	require.NoError(t, err)
	require.NoError(t, next(t, quick))
	works := func() {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		require.NoError(t, send(ctx, &reading{}))
		next(t, arrived)
		_, err := call(ctx, &reading{})
		require.NoError(t, err)
	}
	works()
	next(t, decoding)
	works()

	for range 3 {
		put(t, lose, struct{}{})
		require.ErrorIs(t, next(t, quick), autopaho.ConnectionDownError)
		require.NoError(t, next(t, quick))
		require.Eventually(t, func() bool { _, err := call(t.Context(), &reading{}); return err == nil }, 10*time.Second, time.Millisecond)
		works()
	}

	goOn()
	require.NoError(t, next(t, subscribed))
	require.NoError(t, next(t, slow))
	require.ErrorIs(t, next(t, slow), autopaho.ConnectionDownError)
	require.NoError(t, next(t, slow))
	next(t, decoding)
	for range 3 { // that it works, that it does not, and that it does
		next(t, heard)
	}
	time.Sleep(20 * time.Millisecond)
	require.Empty(t, decoding)
	require.Empty(t, slow)
	require.Empty(t, heard)
}

// Whoever has more to decode than there is room for misses messages. But it hears that the connection
// was lost, and that there is one again. What waited before that takes no room any more.
func TestHearsOfTheConnectionHoweverMuchComes(t *testing.T) {
	topic := driver.Endpoint{Name: temperature.Name}
	for name, tc := range map[string]struct {
		comes []int // in megabytes, of which there is room for 64
		hears []string
	}{
		"more than there is room for": {[]int{40, 40, 40}, []string{"3"}},
		"no more than that":           {[]int{1, 40}, []string{"1", "2"}},
	} {
		t.Run(name, func(t *testing.T) {
			lose := make(chan struct{})
			b := listen(t, "127.0.0.1:0")
			b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
				_, _ = (&packets.Suback{PacketID: ask.PacketID, Properties: &packets.Properties{}, Reasons: []byte{0}}).WriteTo(c)
				time.Sleep(50 * time.Millisecond) // or the driver may take note of that after what follows
				comes := tc.comes
				if n == 1 {
					comes = []int{0, 40} // of which the first is being decoded
					go func() { wait(t, lose); c.Close() }()
				}
				for i, megabytes := range comes {
					data := append([]byte{'1' + byte(i)}, make([]byte, megabytes<<20)...)
					send(c, ask, packets.Publish{Topic: topic.Name, Payload: data})
				}
				return 0, false
			}
			b.serve(t)
			d := program(b.Addr().String())
			receive, err := driver.DeclareSubscriber(d, topic, driver.Reading{})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			done := make(chan struct{})
			goOn := sync.OnceFunc(func() { close(done) })
			defer goOn()
			slow, quick := make(chan string, 100), make(chan string, 100)
			for _, s := range []tells{{slow, done}, {quick, nil}} {
				_, err = receive(s)
				require.NoError(t, err)
			}
			until := func(last int) {
				for next(t, quick) != strconv.Itoa(last) {
				}
			}
			until(2)
			close(lose)
			until(len(tc.comes))
			goOn()
			for _, what := range slices.Concat([]string{"works", "1", "fails", "works"}, tc.hears) {
				require.Equal(t, what, next(t, slow))
			}
		})
	}
}

// tells is a sink that says what it hears, and how each message begins, once it is ready for that.
type tells struct {
	what  chan<- string
	ready <-chan struct{}
}

func (t tells) Fail(error) { t.what <- "fails" }
func (t tells) Recover()   { t.what <- "works" }
func (t tells) Deliver(m driver.Message) {
	if t.ready != nil {
		<-t.ready
	}
	t.what <- string(m.(driver.Encoded).Data[:1])
}

// Whoever takes longer to decode what comes than that takes to come goes on with what is new, and what
// waits for them does not take all the memory there is. But it is not the last message of a retained
// topic that they miss. And whoever keeps up misses nothing, however much comes in the end.
func TestFallsBehind(t *testing.T) {
	type photo struct {
		of string
		n  int
	}
	b := listen(t, "127.0.0.1:0")
	asked := make(chan func(p photo, megabytes int), 1)
	b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
		asked <- func(p photo, megabytes int) {
			data := make([]byte, megabytes<<20)
			data[0] = byte(p.n)
			send(c, ask, packets.Publish{Topic: p.of, Payload: data, Retain: true})
		}
		return granted(n, ask, c)
	}
	b.serve(t)
	d := program(b.Addr().String(), func(cfg *autopaho.ClientConfig) { cfg.KeepAlive = 3600 }) // however busy it is
	receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "greenhouse/{where}", Retained: true}, driver.Reading{})
	require.NoError(t, err)
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	read := func(decode func()) <-chan photo {
		read := make(chan photo, 1000)
		_, err := receive(reader{make(sink), func(m driver.Message) {
			decode()
			got := m.(driver.Encoded)
			read <- photo{got.Topic, int(got.Data[0])}
		}})
		require.NoError(t, err)
		return read
	}

	keepsUp := read(func() { time.Sleep(50 * time.Millisecond) })
	publish := next(t, asked)
	last := photo{of: "greenhouse/window"}
	for _, atOnce := range [][]int{{1}, {15, 15, 15}, {15, 15, 15}, {15, 15, 15}, {70}, {70}, {1}} {
		for _, megabytes := range atOnce {
			last.n++
			publish(last, megabytes)
		}
		for i := range atOnce {
			require.Equal(t, photo{last.of, last.n - len(atOnce) + 1 + i}, next(t, keepsUp))
		}
	}

	done := make(chan struct{})
	goOn := sync.OnceFunc(func() { close(done) })
	defer goOn()
	slow, quick := read(func() { <-done }), read(func() {})
	first, photos := last.n, 150
	publish(photo{"greenhouse/roof", 1}, 1)
	for range photos {
		last.n++
		publish(last, 1)
	}
	for next(t, quick) != last {
	}
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	require.Less(t, m.HeapAlloc, uint64(100<<20)) // since what waits for one of them waits for others as well

	goOn()
	seen, n := map[photo]bool{}, first-1
	for n < last.n {
		p := next(t, slow)
		seen[p] = true
		if p.of == last.of {
			require.Greater(t, p.n, n)
			n = p.n
		}
	}
	require.Less(t, len(seen), photos)
	require.Greater(t, len(seen), 10, "there was room for more")
	require.Contains(t, seen, photo{"greenhouse/roof", 1})
}
