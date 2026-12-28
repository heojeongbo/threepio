// Package udp carries topics between two programs in UDP datagrams.
//
// It is the driver that docs/DRIVERS.md walks through, and small enough to
// read in one go. It does what UDP does and no more: there is nobody in between
// to keep a last message, so it refuses a retained topic, and nothing pairs an
// answer with a request, so it has no services.
package udp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/heojeongbo/threepio/driver"
)

// packet is one datagram.
type packet struct {
	Topic   string          `json:"topic"`
	Message json.RawMessage `json:"message"`
}

type udp struct {
	conn net.PacketConn
	peer net.Addr

	reading sync.WaitGroup

	// mu is held while a message is delivered, so that stopping a subscription
	// waits for one in progress.
	mu   sync.Mutex
	subs map[*subscription]struct{}
}

type subscription struct {
	topic string
	sink  driver.Sink
}

var (
	_ driver.Publisher  = (*udp)(nil)
	_ driver.Subscriber = (*udp)(nil)
)

// New returns a driver that sends to peer and receives on conn, which it closes.
func New(conn net.PacketConn, peer net.Addr) driver.Driver {
	return &udp{conn: conn, peer: peer, subs: map[*subscription]struct{}{}}
}

func (d *udp) Open(context.Context) error {
	d.reading.Go(d.read)
	return nil
}

func (d *udp) Close() error {
	err := d.conn.Close() // which ends read
	d.reading.Wait()
	return err
}

func (d *udp) DeclarePublisher(ep driver.Endpoint) (driver.Send, error) {
	if ep.Retained {
		return nil, errRetained
	}
	return func(_ context.Context, v any) error {
		message, err := driver.JSON.Marshal(v)
		if err != nil {
			return fmt.Errorf("%w: encode the message: %w", driver.ErrNotSent, err)
		}
		// It cannot fail: a string and valid JSON.
		data, _ := json.Marshal(packet{Topic: ep.Name, Message: message})
		_, err = d.conn.WriteTo(data, d.peer)
		return err
	}, nil
}

var errRetained = fmt.Errorf("nobody keeps the last message of a topic: %w", errors.ErrUnsupported)

func (d *udp) DeclareSubscriber(ep driver.Endpoint, _ driver.Reading) (driver.Receive, error) {
	if ep.Retained {
		return nil, errRetained
	}
	return func(s driver.Sink) (stop func() error, err error) {
		sub := &subscription{topic: ep.Name, sink: s}
		d.mu.Lock()
		defer d.mu.Unlock()
		d.subs[sub] = struct{}{}
		return func() error {
			d.mu.Lock()
			defer d.mu.Unlock()
			delete(d.subs, sub)
			return nil
		}, nil
	}, nil
}

// read delivers what arrives until the socket is closed.
func (d *udp) read() {
	buf := make([]byte, 64<<10) // no datagram is larger
	for {
		n, _, err := d.conn.ReadFrom(buf)
		if errors.Is(err, net.ErrClosed) {
			return
		}
		d.deliver(buf[:n], err)
	}
}

func (d *udp) deliver(data []byte, err error) {
	var p packet
	if err == nil && json.Unmarshal(data, &p) != nil {
		return // whoever sent that is not one of ours
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for sub := range d.subs {
		switch {
		case err != nil:
			sub.sink.Fail(err)
		case driver.Match(sub.topic, p.Topic):
			sub.sink.Deliver(driver.Encoded{Topic: p.Topic, Data: p.Message, Codec: driver.JSON})
		}
	}
}
