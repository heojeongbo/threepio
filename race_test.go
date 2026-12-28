package threepio_test

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/memory"
)

// TestNode_EverythingAtOnce has everything go on at the same time while a node
// closes. The race detector watches what is shared, and synctest that nothing
// hangs and nothing is left running.
func TestNode_EverythingAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := require.New(t)
		a, b := newPair(t)
		p := threepio.NewPublisher(a, temperature)
		valve := threepio.NewClient(a, setValve, time.Second)
		state := threepio.NewState(b, temperature, time.Second)
		stream := threepio.NewStream(b, temperature)
		threepio.Handle(b, setValve, set)
		open(t, a, b)

		var over atomic.Bool
		var working sync.WaitGroup
		keep := func(f func()) {
			for range 4 {
				working.Go(func() {
					for !over.Load() {
						f()
						time.Sleep(time.Microsecond)
					}
				})
			}
		}
		keep(func() { _ = p.Send(t.Context(), &reading{1}) })
		keep(func() { _, _ = valve.Call(t.Context(), &valveRequest{1}) })
		keep(func() { _, _ = state.Get() })
		keep(func() {
			m, _ := state.Last()
			_, _ = state.Wait(t.Context(), m.At)
		})
		keep(func() {
			sub, err := stream.Subscribe(1)
			if err != nil {
				x.ErrorIs(err, threepio.ErrClosed)
				return
			}
			<-sub.C
			x.NoError(sub.Close())
		})

		time.Sleep(500 * time.Microsecond) // of the fake clock
		x.NoError(b.Close())
		time.Sleep(100 * time.Microsecond)
		x.NoError(a.Close())
		over.Store(true)
		working.Wait()
	})
}

// TestNode_ClosesMeanwhile has one thing happen just as a node closes, again and again. It
// gets done, or hears that the node is closed. The race detector watches what the two share.
func TestNode_ClosesMeanwhile(t *testing.T) {
	for name, meanwhile := range map[string]func(x *require.Assertions, n *threepio.Node) (f func() error){
		"it opens": func(_ *require.Assertions, n *threepio.Node) func() error {
			threepio.NewState(n, temperature, time.Second)
			return func() error { return n.Open(context.Background()) }
		},
		"somebody starts to read": func(x *require.Assertions, n *threepio.Node) func() error {
			s := threepio.NewStream(n, temperature)
			x.NoError(n.Open(context.Background()))
			return func() error { _, err := s.Subscribe(1); return err }
		},
		"the last who reads leaves": func(x *require.Assertions, n *threepio.Node) func() error {
			s := threepio.NewStream(n, temperature)
			x.NoError(n.Open(context.Background()))
			sub, err := s.Subscribe(1)
			x.NoError(err)
			return sub.Close
		},
	} {
		t.Run(name, func(t *testing.T) {
			x := require.New(t)
			for i := range 100 {
				n := threepio.New(memory.NewNetwork(driver.JSON).Driver())
				f := meanwhile(x, n)
				began, done := make(chan struct{}), make(chan error, 1)
				go func() {
					close(began)
					done <- f()
				}()
				<-began
				for range i { // a little later each time
					runtime.Gosched()
				}
				x.NoError(n.Close())
				if err := <-done; err != nil {
					x.ErrorIs(err, threepio.ErrClosed)
				}
			}
		})
	}
}

// TestNode_DeclareAtOnce has several goroutines put one program together.
func TestNode_DeclareAtOnce(t *testing.T) {
	x := require.New(t)
	a, b := newPair(t)
	sends := make([]*threepio.Publisher[reading], 20)
	reads := make([]*threepio.State[reading], len(sends))
	var declaring sync.WaitGroup
	for i := range sends {
		topic := temperature.Under(fmt.Sprint("house/", i))
		declaring.Go(func() { sends[i] = threepio.NewPublisher(a, topic) })
		declaring.Go(func() { reads[i] = threepio.NewState(b, topic, time.Minute) })
	}
	declaring.Wait()
	open(t, a, b)
	for i, p := range sends {
		send(t, p, reading{i})
		v, ok := reads[i].Get()
		x.True(ok)
		x.Equal(&reading{i}, v)
	}
}
