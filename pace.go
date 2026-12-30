package threepio

import (
	"sync"
	"time"
)

// pacer hands messages to the readers of a feed no more often than they asked for
// with [Every]. One that comes too soon after the last waits for its turn, and makes
// way for any that is newer.
//
// It works under the lock of its feed: what it hands out later has to be in order
// with what the feed does meanwhile.
type pacer[T any] struct {
	every time.Duration       // 0 if every message counts
	mu    sync.Locker         // the feed's, held by whoever calls a method
	hand  func(m *Message[T]) // takes a message whose turn it is, with mu held

	// paces has the topics that the next message may be too soon for, by name. All
	// others are forgotten, so a pattern can go on finding new ones.
	paces map[string]*pace[T]
}

// pace is how far one topic is with that.
type pace[T any] struct {
	due     time.Time   // when the next message is, going by every
	waiting *Message[T] // the newest that came too soon for that
	timer   *time.Timer // goes off when there is something to do about either
}

func newPacer[T any](every time.Duration, mu sync.Locker, hand func(m *Message[T])) *pacer[T] {
	return &pacer[T]{every: every, mu: mu, hand: hand, paces: map[string]*pace[T]{}}
}

// take hands out m, now or when it is its turn.
func (p *pacer[T]) take(m *Message[T]) {
	if p.every == 0 {
		p.hand(m)
		return
	}
	one := p.paces[m.Name]
	if one == nil {
		one = p.begin(m.Name)
	}
	first := one.waiting == nil
	one.waiting = m
	if first { // if not, the timer is set for its turn already
		p.advance(m.Name, one)
	}
}

// begin adds a topic of which there has been no message lately.
func (p *pacer[T]) begin(name string) *pace[T] {
	one := &pace[T]{due: time.Now()}
	one.timer = time.AfterFunc(p.every, func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.paces[name] == one { // it may have been forgotten just as the timer went off
			p.advance(name, one)
		}
	})
	p.paces[name] = one
	return one
}

// advance does what there is to do about one by now, and sets the timer for what comes
// next. It makes no difference how often it is called.
func (p *pacer[T]) advance(name string, one *pace[T]) {
	now := time.Now()
	if m := one.waiting; m != nil {
		// What is sent just as often as it is wanted comes a little sooner or later than
		// it is due, and is not to wait for that.
		if turn := one.due.Add(-p.every / 2); now.Before(turn) {
			one.timer.Reset(turn.Sub(now))
			return
		}
		one.waiting = nil
		if one.due.Before(now) {
			one.due = now
		}
		one.due = one.due.Add(p.every)
		p.hand(m)
	}
	if now.Before(one.due) {
		one.timer.Reset(one.due.Sub(now))
		return
	}
	delete(p.paces, name)
}

// drop has the message of a topic that waits not be handed out any more. The next one still comes no
// sooner than it would have.
func (p *pacer[T]) drop(name string) {
	if one := p.paces[name]; one != nil {
		one.waiting = nil
	}
}

// forget drops whatever waits, and all that is known of the topics.
func (p *pacer[T]) forget() {
	for _, one := range p.paces {
		one.timer.Stop()
		one.waiting = nil // the runtime may hold on to a timer that is stopped, and so to one
	}
	clear(p.paces)
}
