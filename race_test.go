package threepio_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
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
