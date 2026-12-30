// Package udp carries topics between two programs in UDP datagrams.
//
// It is the driver that docs/DRIVERS.md walks through, and small enough to
// read in one go. It does what UDP does and no more: there is nobody in between
// to keep a last message, so it refuses a retained topic, and nothing pairs an
// answer with a request, so it has no procedures.
package udp

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"time"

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

	writing chan struct{} // has room for the one that writes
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
	return &udp{
		conn:    conn,
		peer:    peer,
		writing: make(chan struct{}, 1),
		subs:    map[*subscription]struct{}{},
	}
}

// largest is what no datagram is larger than.
const largest = 64 << 10

func (d *udp) Open(context.Context) error {
	// The socket has kept what was sent before the program was there to take it.
	_ = d.conn.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
	for buf := make([]byte, largest); ; {
		if _, _, err := d.conn.ReadFrom(buf); err != nil {
			break
		}
	}
	_ = d.conn.SetReadDeadline(time.Time{})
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
	return func(ctx context.Context, v any) error {
		message, err := driver.JSON.Marshal(v)
		if err != nil {
			return driver.NotSent(fmt.Errorf("encode the message: %w", err))
		}
		// It cannot fail: a string and valid JSON.
		data, _ := json.Marshal(packet{Topic: ep.Name, Message: message})
		return d.write(ctx, data)
	}, nil
}

// write sends one datagram, or gives up when ctx ends. A socket whose buffer is full
// has whoever writes wait, and only a deadline ends that. The socket has one for
// everybody, so they write one at a time.
func (d *udp) write(ctx context.Context, data []byte) error {
	select {
	case d.writing <- struct{}{}:
		defer func() { <-d.writing }()
	case <-ctx.Done():
	}
	if err := ctx.Err(); err != nil { // even if it was its turn as well
		return driver.NotSent(err)
	}

	over := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(over)
		_ = d.conn.SetWriteDeadline(time.Now())
	})
	_, err := d.conn.WriteTo(data, d.peer)
	if !stop() {
		<-over
		_ = d.conn.SetWriteDeadline(time.Time{}) // the next one has a ctx of its own
	}
	if errors.Is(err, os.ErrDeadlineExceeded) { // a datagram leaves as a whole or not at all
		return driver.NotSent(cmp.Or(ctx.Err(), err))
	}
	return err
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
	buf := make([]byte, largest)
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
