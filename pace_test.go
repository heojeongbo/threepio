package threepio

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// door is a lock that a bubble's clock goes on for while somebody waits for it, which
// it does not for a mutex.
type door chan struct{}

func (d door) Lock()   { d <- struct{}{} }
func (d door) Unlock() { <-d }

// paced is a pacer that hands out one message of each topic a second.
type paced struct {
	*pacer[int]
	got []int
}

func newPaced() *paced {
	p := &paced{}
	p.pacer = newPacer(time.Second, make(door, 1), func(m *Message[int]) { p.got = append(p.got, *m.Value) })
	return p
}

func (p *paced) take(name string, i int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pacer.take(&Message[int]{Value: &i, Name: name})
}

// handed returns what has been handed out since the last time it was asked, and how
// many topics are known.
func (p *paced) handed() (got []int, known int) {
	synctest.Wait()
	p.mu.Lock()
	defer p.mu.Unlock()
	got, p.got = p.got, nil
	return got, len(p.paces)
}

// What readers get of it is tested by TestEvery, through a node.
func TestPacer(t *testing.T) {
	bubble := func(name string, f func(x *require.Assertions, p *paced)) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { f(require.New(t), newPaced()) })
		})
	}

	bubble("a topic is known for as long as a message of it can be too soon", func(x *require.Assertions, p *paced) {
		for i := range 1000 {
			p.take(fmt.Sprint(i), i)
		}
		got, known := p.handed()
		x.Len(got, 1000)
		x.Equal(1000, known)

		time.Sleep(500 * time.Millisecond)
		p.take("busy", 1)
		p.take("busy", 2)
		time.Sleep(500 * time.Millisecond)
		got, known = p.handed()
		x.Equal([]int{1, 2}, got)
		x.Equal(1, known, "those that have gone quiet are forgotten")

		time.Sleep(time.Hour)
		got, known = p.handed()
		x.Empty(got)
		x.Zero(known)
	})
	bubble("one that was handed out late does not bring the next one forward", func(x *require.Assertions, p *paced) {
		p.take("a", 1)
		p.take("a", 2)
		p.mu.Lock()
		time.Sleep(time.Minute) // before its timer gets the lock
		p.mu.Unlock()
		got, _ := p.handed()
		x.Equal([]int{1, 2}, got)
		p.take("a", 3)
		got, _ = p.handed()
		x.Empty(got)
		time.Sleep(time.Second)
		got, _ = p.handed()
		x.Equal([]int{3}, got)
	})
	bubble("a timer that goes off for nothing changes nothing", func(x *require.Assertions, p *paced) {
		p.take("a", 1)
		goesOff := func() {
			p.mu.Lock()
			defer p.mu.Unlock()
			p.advance("a", p.paces["a"])
		}
		goesOff() // when the next is not due yet
		p.take("a", 2)
		goesOff() // when it is not the turn of what waits
		got, known := p.handed()
		x.Equal([]int{1}, got)
		x.Equal(1, known)

		time.Sleep(time.Second)
		got, _ = p.handed()
		x.Equal([]int{2}, got)
		time.Sleep(time.Second)
		got, known = p.handed()
		x.Empty(got)
		x.Zero(known)
	})
	bubble("nor does one that goes off just as everything is forgotten", func(x *require.Assertions, p *paced) {
		p.take("a", 1)
		p.take("a", 2)
		p.mu.Lock()
		time.Sleep(time.Second) // it has gone off, and waits for the lock
		p.forget()
		three := 3
		p.pacer.take(&Message[int]{Value: &three, Name: "a"})
		p.mu.Unlock()
		got, known := p.handed()
		x.Equal([]int{1, 3}, got)
		x.Equal(1, known, "what has begun since is not its business")
	})
}
