package drivertest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/heojeongbo/threepio/driver"
)

// trouble keeps the last thing a driver reported to have gone wrong, until it
// reports that all is well.
type trouble struct {
	mu   sync.Mutex
	last error
}

// Fail implements [driver.Sink] and [driver.Handler].
func (t *trouble) Fail(err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.last = err
}

// Recover implements [driver.Sink] and [driver.Handler].
func (t *trouble) Recover() { t.Fail(nil) }

func (t *trouble) failing() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.last != nil
}

// why ends the message of a failure with what went wrong on the way.
func (t *trouble) why() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.last == nil {
		return ""
	}
	return fmt.Sprintf("; what was reported last: %v", t.last)
}

// servant is a handler that answers with f.
type servant[Req, Res any] struct {
	*trouble
	handling *atomic.Int32
	f        func(req *Req) (*Res, error)
	handled  atomic.Int32 // requests, whatever became of them
	name     atomic.Value // under which the last one arrived

	unsaid atomic.Int32 // answers that did not get out, as Answer said

	// tooLate has it give up each answer before it leaves.
	tooLate atomic.Bool
	gaveUp  atomic.Int32 // how many it has
	taken   atomic.Int32 // how many of those were taken all the same
}

func (s *servant[Req, Res]) Handle(ctx context.Context, m driver.Message, answer driver.Answer) {
	s.handling.Add(1)
	defer s.handling.Add(-1)
	s.handled.Add(1)
	s.name.Store(m.Name())
	var res any
	req := new(Req)
	err := m.Decode(req)
	if err == nil {
		var v *Res
		if v, err = s.f(req); err == nil {
			res = v
		}
	}
	ctx = context.WithoutCancel(ctx)
	if s.tooLate.Load() {
		ended, cancel := context.WithCancel(ctx)
		cancel()
		if answer(ended, res, err) == nil {
			s.taken.Add(1)
		}
		s.gaveUp.Add(1)
		return
	}
	if err := answer(ctx, res, err); err != nil {
		s.unsaid.Add(1)
		s.Fail(fmt.Errorf("answer: %w", err))
	}
}

// recorder is a sink that keeps what it is given.
type recorder[M any] struct {
	trouble

	// ignore says which message only says that the sender is connected, if any
	// does.
	ignore    func(m *M) bool
	connected atomic.Bool

	// pause has each Deliver take long enough for another to run into it.
	pause atomic.Bool

	// within is what the next Deliver does besides.
	within atomic.Pointer[func()]

	busy       atomic.Bool
	overlapped atomic.Bool
	stopped    atomic.Bool
	late       atomic.Bool
	deleted    atomic.Bool  // whether it has heard that what it had was
	delivered  atomic.Int32 // messages, whatever they are
	name       atomic.Value // under which the last one arrived

	received sync.Mutex
	got      []*M
}

func (r *recorder[M]) Deliver(m driver.Message) {
	r.delivered.Add(1)
	if r.busy.Swap(true) {
		r.overlapped.Store(true)
	}
	defer r.busy.Store(false)
	if r.pause.Load() {
		time.Sleep(time.Millisecond)
	}
	if f := r.within.Swap(nil); f != nil {
		(*f)()
	}
	if r.stopped.Load() {
		r.late.Store(true)
	}

	v := new(M)
	if err := m.Decode(v); errors.Is(err, driver.ErrDeleted) {
		r.forget()
		r.deleted.Store(true)
		return
	} else if err != nil {
		r.Fail(fmt.Errorf("decode a message: %w", err))
		return
	}
	r.name.Store(m.Name())
	if r.ignore != nil && r.ignore(v) {
		r.connected.Store(true)
		return
	}
	r.received.Lock()
	defer r.received.Unlock()
	r.got = append(r.got, v)
}

// forget has the recorder start again.
func (r *recorder[M]) forget() {
	r.connected.Store(false)
	r.Recover()
	r.received.Lock()
	defer r.received.Unlock()
	r.got = nil
}

func (r *recorder[M]) messages() []*M {
	r.received.Lock()
	defer r.received.Unlock()
	return slices.Clone(r.got)
}

func (r *recorder[M]) newest() *M {
	got := r.messages()
	if len(got) == 0 {
		return nil
	}
	return got[len(got)-1]
}

// event is one call of a sink.
type event struct {
	what string // "message", "deleted", "Fail" or "Recover"
	name string // under which the message came
	n    int    // which one it is, or -1
}

func (e event) String() string {
	switch e.what {
	case "message":
		return fmt.Sprintf("message %d of %q", e.n, e.name)
	case "deleted":
		return fmt.Sprintf("%q deleted", e.name)
	default:
		return e.what
	}
}

// history is a sink that keeps every call of it, in the order they come, and the messages by their
// numbers. A [recorder] keeps the messages themselves.
type history[M any] struct {
	number func(m *M) int
	pause  time.Duration          // before it decodes a message
	within atomic.Pointer[func()] // what the next Deliver does besides

	busy    atomic.Bool
	stopped atomic.Bool

	mu         sync.Mutex
	events     []event
	connected  bool   // message 0 has arrived, which is none of the events
	overlapped string // see cameWithin
	late       string // see cameLate
	markers    int    // see allThere, which alone uses it
}

func (h *history[M]) Deliver(m driver.Message) {
	h.call(func() event {
		time.Sleep(h.pause)
		if f := h.within.Swap(nil); f != nil {
			(*f)()
		}
		e, v := event{what: "message", name: m.Name(), n: -1}, new(M)
		if err := m.Decode(v); errors.Is(err, driver.ErrDeleted) {
			e.what = "deleted"
		} else if err == nil {
			e.n = h.number(v)
		}
		return e
	})
}

func (h *history[M]) Fail(error) { h.call(func() event { return event{what: "Fail"} }) }
func (h *history[M]) Recover()   { h.call(func() event { return event{what: "Recover"} }) }

func (h *history[M]) call(f func() event) {
	overlaps, late := h.busy.Swap(true), h.stopped.Load()
	defer h.busy.Store(false)
	e := f()
	h.mu.Lock()
	defer h.mu.Unlock()
	if overlaps {
		h.overlapped = e.what
	}
	if late {
		h.late = e.what
	}
	if e.what == "message" && e.n == 0 {
		h.connected = true
		return
	}
	h.events = append(h.events, e)
}

// forget has it start again.
func (h *history[M]) forget() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events, h.connected = nil, false
}

func (h *history[M]) heard() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.connected
}

// cameWithin returns what came while another call was running, or "".
func (h *history[M]) cameWithin() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.overlapped
}

// cameLate returns what came once it was stopped, or "".
func (h *history[M]) cameLate() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.late
}

// of returns the calls of one kind.
func (h *history[M]) of(what string) (es []event) {
	for _, e := range h.all() {
		if e.what == what {
			es = append(es, e)
		}
	}
	return es
}

// all returns the calls of every kind.
func (h *history[M]) all() []event {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.events)
}

// messages returns the numbers of those that came.
func (h *history[M]) messages() (ns []int) {
	for _, e := range h.of("message") {
		ns = append(ns, e.n)
	}
	return ns
}

// newest returns the number of the last one that came, or 0.
func (h *history[M]) newest() int {
	if ns := h.messages(); len(ns) > 0 {
		return ns[len(ns)-1]
	}
	return 0
}

// tally counts how often what has a number has come.
type tally struct {
	mu sync.Mutex
	n  map[int]int
}

func (t *tally) add(i int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.n == nil {
		t.n = map[int]int{}
	}
	t.n[i]++
}

func (t *tally) of(i int) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.n[i]
}

func (t *tally) forget() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.n = nil
}

// byHand is a handler that sees to the answer itself, where a [servant] does what most do.
type byHand struct {
	*trouble
	handling *atomic.Int32
	handle   func(m driver.Message, answer driver.Answer)
}

func (h byHand) Handle(_ context.Context, m driver.Message, answer driver.Answer) {
	h.handling.Add(1)
	defer h.handling.Add(-1)
	h.handle(m, answer)
}

// gate holds up whoever waits at it until it is opened, and says when somebody does.
type gate struct {
	reached, opened chan struct{}
	reach, open     func()
}

func newGate() *gate {
	g := &gate{reached: make(chan struct{}), opened: make(chan struct{})}
	g.reach = sync.OnceFunc(func() { close(g.reached) })
	g.open = sync.OnceFunc(func() { close(g.opened) })
	return g
}

func (g *gate) wait() {
	g.reach()
	<-g.opened
}

// texts is what a failure shows of several messages.
func texts[T any](ps []*T) []string {
	var ts []string
	for _, p := range ps {
		ts = append(ts, fmt.Sprintf("%+v", p))
	}
	return ts
}
