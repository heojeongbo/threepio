package threepio_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
)

// wire is a transport that costs nothing, so that what is left to measure is
// what this package adds.
type wire struct {
	driver.Driver
	sink driver.Sink
}

func (*wire) Open(context.Context) error { return nil }
func (*wire) Close() error               { return nil }

func (*wire) DeclarePublisher(driver.Endpoint) (driver.Send, error) {
	return func(context.Context, any) error { return nil }, nil
}

func (w *wire) DeclareSubscriber(driver.Endpoint, driver.Reading) (driver.Receive, error) {
	return func(s driver.Sink) (func() error, error) {
		w.sink = s
		return func() error { return nil }, nil
	}, nil
}

func (*wire) DeclareCaller(driver.Endpoint) (driver.Call, error) {
	return func(context.Context, any) (driver.Message, error) { return nothing{}, nil }, nil
}

type nothing struct{}

func (nothing) Name() string     { return "" }
func (nothing) Decode(any) error { return nil }

func newWired(b *testing.B, declare func(n *threepio.Node)) *wire {
	b.Helper()
	w := &wire{}
	n := threepio.New(w)
	declare(n)
	if err := n.Open(b.Context()); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = n.Close() })
	b.ReportAllocs()
	return w
}

func BenchmarkState_Get(b *testing.B) {
	var s *threepio.State[reading]
	w := newWired(b, func(n *threepio.Node) { s = threepio.NewState(n, temperature, time.Hour) })
	w.sink.Deliver(nothing{})
	for b.Loop() {
		s.Get()
	}
}

func BenchmarkDeliver(b *testing.B) {
	for _, readers := range []int{0, 1, 10, 100} {
		b.Run(fmt.Sprintf("readers=%d", readers), func(b *testing.B) {
			var s *threepio.State[reading]
			w := newWired(b, func(n *threepio.Node) { s = threepio.NewState(n, temperature, time.Hour) })
			for range readers {
				if _, err := s.Subscribe(1); err != nil {
					b.Fatal(err)
				}
			}
			for b.Loop() {
				w.sink.Deliver(nothing{})
			}
		})
	}
}

func BenchmarkPublisher_Send(b *testing.B) {
	var p *threepio.Publisher[reading]
	newWired(b, func(n *threepio.Node) { p = threepio.NewPublisher(n, temperature) })
	v := &reading{21}
	for b.Loop() {
		_ = p.Send(b.Context(), v)
	}
}

func BenchmarkClient_Call(b *testing.B) {
	var c *threepio.Client[valveRequest, valveResponse]
	newWired(b, func(n *threepio.Node) { c = threepio.NewClient(n, setValve, time.Second) })
	req := &valveRequest{30}
	for b.Loop() {
		_, _ = c.Call(b.Context(), req)
	}
}
