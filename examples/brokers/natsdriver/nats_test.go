package natsdriver_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/nats-io/nats.go"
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
		n := threepio.New(natsdriver.New(silent.Addr().String(), driver.JSON, nats.Timeout(100*time.Millisecond)))
		require.ErrorIs(t, n.Open(ctx), context.DeadlineExceeded)
	})
}

// Whoever hears that a program is open can call it.
func TestOpenReturnsOnceTheServerKnows(t *testing.T) {
	var answered atomic.Bool
	s := serve(t, func(_, pings int, _ net.Conn) bool {
		if pings == 2 { // the first is how nats.go connects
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
	// ping is called for each PING, with how many there were on how many connections, and
	// says whether to answer it.
	ping func(connections, pings int, c net.Conn) (answer bool)
}

func serve(t *testing.T, ping func(connections, pings int, c net.Conn) bool) *server {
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
		for connections := 1; ; connections++ {
			c, err := s.Accept()
			if err != nil {
				return
			}
			_, _ = fmt.Fprintf(c, "INFO {\"max_payload\":1000000}\r\n")
			lines := bufio.NewReader(c)
			for pings := 0; ; { // one connection at a time is enough
				line, err := lines.ReadString('\n')
				if err != nil {
					break
				}
				if line == "PING\r\n" {
					pings++
					if s.ping(connections, pings, c) {
						_, _ = fmt.Fprintf(c, "PONG\r\n")
					}
				}
			}
			c.Close()
		}
	})
	return s
}

// node is a program that sends on a topic and reads it, and keeps what its hooks are told.
type node struct {
	*threepio.Publisher[reading]
	*threepio.Stream[reading]
	said chan string
}

func open(t *testing.T, d driver.Driver) node {
	t.Helper()
	n := threepio.New(d)
	said := make(chan string, 100)
	n.Hooks.Failing = func(threepio.Endpoint, error) { said <- "failing" }
	n.Hooks.Recovered = func(threepio.Endpoint) { said <- "recovered" }
	topic := threepio.Topic[reading]{Name: "greenhouse/temperature"}
	p := node{threepio.NewPublisher(n, topic), threepio.NewStream(n, topic), said}
	require.NoError(t, n.Open(t.Context()))
	t.Cleanup(func() { require.NoError(t, n.Close()) })
	return p
}

// read starts to read the topic.
func (n node) read(t *testing.T) {
	t.Helper()
	_, err := n.Subscribe(1)
	require.NoError(t, err)
}

// says fails unless that is what the hooks are told next, and soon.
func (n node) says(t *testing.T, what string) {
	t.Helper()
	select {
	case s := <-n.said:
		require.Equal(t, what, s)
	case <-time.After(5 * time.Second):
		require.Fail(t, "nobody says "+what)
	}
}

// What a program says of its connection does not change what the driver relies on.
func TestOptionsOfTheProgram(t *testing.T) {
	options := []nats.Option{nats.NoReconnect(), nats.NoCallbacksAfterClientClose(), nats.ReconnectBufSize(1 << 20)}

	t.Run("nobody is there", func(t *testing.T) {
		n := open(t, natsdriver.New("127.0.0.1:1", driver.JSON, append(options, nats.ReconnectWait(time.Hour))...))
		require.ErrorIs(t, n.Send(t.Context(), &reading{}), threepio.ErrNotSent, "it is not kept")
		time.Sleep(20 * time.Millisecond) // by now nats.go has said what it has to say of the first attempt
		n.read(t)
		n.says(t, "failing")
	})
	t.Run("the connection is lost", func(t *testing.T) {
		lose := make(chan struct{})
		s := serve(t, func(connections, pings int, c net.Conn) bool {
			if connections == 1 && pings == 1 {
				go func() { <-lose; c.Close() }()
			}
			return true
		})
		n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, append(options, nats.ReconnectWait(time.Millisecond))...))
		n.read(t)
		close(lose)
		n.says(t, "failing")
		n.says(t, "recovered")
	})
}

// Being connected is not enough: what somebody sends before the server has read the
// subscription is lost.
func TestRecoversOnceTheServerKnows(t *testing.T) {
	lose, asked, answer := make(chan struct{}), make(chan struct{}), make(chan struct{})
	s := serve(t, func(connections, pings int, c net.Conn) bool {
		switch {
		case connections == 1 && pings == 1:
			go func() { <-lose; c.Close() }()
		case connections == 2 && pings == 2: // the first is how nats.go connects
			close(asked)
			<-answer
		}
		return true
	})
	n := open(t, natsdriver.New(s.Addr().String(), driver.JSON, nats.ReconnectWait(time.Millisecond)))
	n.read(t)
	close(lose)
	n.says(t, "failing")
	<-asked
	time.Sleep(50 * time.Millisecond)
	require.Empty(t, n.said)
	close(answer)
	n.says(t, "recovered")
}
