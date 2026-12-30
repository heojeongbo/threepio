package threepio

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/heojeongbo/threepio/driver"
)

// Node is one program's end of a transport. Everything the program reads,
// sends, calls and serves is declared on it, then it is opened, and closing it
// ends all of that.
//
//	n := threepio.New(d)
//	defer n.Close()
//
//	temperature := threepio.NewState(n, Temperature, 2*time.Second)
//	valve := threepio.NewClient(n, SetValve, 3*time.Second)
//	if err := n.Open(ctx); err != nil {
//		return err
//	}
//
// Declaring first is what lets a transport that fixes its endpoints as it
// starts be used like one that does not, and what puts everything that the transport
// cannot do in the error of one call at startup. Several goroutines may declare at once,
// and have to be done before Open is called: what comes after that is too late.
type Node struct {
	// Hooks observe the node. Set them before Open.
	Hooks Hooks

	d driver.Driver

	// ctx ends when the node closes, and every send, call and handler with it.
	ctx    context.Context
	cancel context.CancelCauseFunc

	// opening counts the Open in progress, and whoever declares something too late, with
	// what each of them tells the hooks, for Close to wait for. It grows only under mu,
	// and not once the node has been closed.
	opening sync.WaitGroup

	// mu guards what follows it. It is held while an endpoint is declared, which
	// makes declarations one at a time, and never while anything is sent,
	// received, called or served.
	mu      sync.Mutex
	phase   phase
	feeds   []opener
	served  []string    // the procedures that have a handler
	refused []*endpoint // what cannot be used; once Open runs, it alone adds to it
	unsaid  []error     // what has gone wrong since the node began to close, for Close to tell

	ready chan struct{} // closed once Open has succeeded

	// busy counts the sends, calls and handlers in progress. It grows only
	// under mu and while the phase is open, so Close can wait for it.
	busy sync.WaitGroup

	closed   chan struct{} // closed once Close has done all it does
	closeErr error         // written before that
}

// opener is a [feed], of whatever message type.
type opener interface {
	open()
	close() error
}

// phase is how far a node has come. It only moves forward, and is phaseClosed if and
// only if the ctx of the node has ended.
type phase uint8

const (
	phaseDeclaring phase = iota
	phaseOpening
	phaseOpen
	phaseClosed
)

// declarable says why nothing can be declared, if nothing can.
func (p phase) declarable() error {
	switch p {
	case phaseDeclaring:
		return nil
	case phaseClosed:
		return ErrClosed
	default:
		return ErrOpened
	}
}

// usable says why nothing that is declared can be used, if nothing can.
func (p phase) usable() error {
	switch p {
	case phaseOpen:
		return nil
	case phaseClosed:
		return ErrClosed
	default:
		return ErrNotOpen
	}
}

// Hooks are told what has no caller to return an error to. Any of them may be
// nil. They are called on the goroutine that found out, which can be the one
// that receives messages and hold a lock of the driver, so they return quickly and
// use no node on that transport. Several goroutines can call one at once, but what is
// said of one endpoint is said in the order in which it happened.
//
// Close waits for those that are being called. Once it has returned there are no more,
// unless the program declares something after Close has begun: Unavailable is told of
// that where it is declared, and nobody waits for it.
//
// A topic that a pattern has found counts as an endpoint of its own when its messages
// cannot be decoded, so what is wrong with one is not said of the others. A topic and a
// procedure of the same name are two as well, and Endpoint.Procedure says which it is.
type Hooks struct {
	// Unavailable is called once for each endpoint the program has to do
	// without: by Open for an [Optional] one that cannot be used, whatever else
	// comes of Open, and at once for one that is declared after it.
	Unavailable func(ep Endpoint, err error)

	// Failing is called when an endpoint starts to fail: its messages or
	// requests cannot be decoded, the transport reports an error receiving them,
	// such as a lost connection or a broker that lets this program have none, its
	// handler returns one, or an answer does not get out. It is not called again for
	// that endpoint until it has recovered, so what fails a hundred times a second is
	// said once. What ends because the node closes has not failed.
	//
	// What is only sent on or called does not, as whoever does that gets the error.
	Failing func(ep Endpoint, err error)

	// Recovered is called when an endpoint that Failing was called for works again:
	// the next message or request has come through, or the transport reports that
	// they will. In that case nothing need have arrived yet, and what is known of a
	// topic can still be from before. Of a [Stream] that nobody is subscribed to any
	// more neither can be known, so it is not called before somebody is.
	Recovered func(ep Endpoint)
}

// listen says whether anybody wants to hear what fails and what works again.
func (h Hooks) listen() bool { return h.Failing != nil || h.Recovered != nil }

// New returns a node on the transport of d. The node owns d and closes it. For
// several transports at once, see [Mux].
func New(d driver.Driver) *Node {
	ctx, cancel := context.WithCancelCause(context.Background())
	return &Node{d: d, ctx: ctx, cancel: cancel, ready: make(chan struct{}), closed: make(chan struct{})}
}

// Open connects to the transport and starts receiving what the node's states
// need.
//
// It fails if the transport cannot be opened, if any endpoint is declared wrongly,
// and if any that is not [Optional] cannot be used, with an error that names all
// of those. Only that a state cannot be received is found later than the rest, and so not
// if there is any other. The node is closed then.
//
// What only the other side knows is no error of Open, but told to [Hooks.Failing]: that a
// broker refuses something, or that there is no connection yet, for which the program need
// not wait.
//
// ctx bounds opening and nothing after it: if it ends before all of that is done, that is
// an error too. Then the hooks are told, and if it ends as late as that it makes no
// difference.
func (n *Node) Open(ctx context.Context) error {
	if err := n.begin(); err != nil {
		return err
	}
	if err := n.start(ctx); err != nil {
		return errors.Join(err, n.Close())
	}
	return nil
}

// begin ends declaring. From then on Close waits for start to return.
func (n *Node) begin() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.phase.declarable(); err != nil {
		return err
	}
	n.phase = phaseOpening
	n.opening.Add(1)
	return nil
}

// start opens the node, and tells the hook what the program has to do without,
// whatever comes of it.
func (n *Node) start(ctx context.Context) error {
	defer n.opening.Done()
	err := n.connect(ctx)
	for _, e := range n.refused {
		if e.optional {
			e.unavailable()
		}
	}
	return err
}

// missing returns an error that names every endpoint the program needs and
// cannot use, or nil.
func (n *Node) missing() error {
	var errs []error
	for _, e := range n.refused {
		if !e.optional {
			errs = append(errs, e.Err())
		}
	}
	return errors.Join(errs...)
}

// connect opens the transport and starts to receive. It looks at ctx before every step
// and after the last one, so that a driver has to do so only while it waits.
func (n *Node) connect(ctx context.Context) error {
	if err := n.missing(); err != nil {
		return err
	}
	ctx, cancel := n.bind(ctx)
	defer cancel()
	err := ctx.Err()
	if err == nil {
		err = n.d.Open(ctx)
	}
	if err != nil {
		return fmt.Errorf("threepio: open the transport: %w", n.because(err))
	}
	for _, f := range n.feeds {
		if ctx.Err() == nil {
			f.open()
		}
	}
	err = n.missing()

	n.mu.Lock()
	defer n.mu.Unlock()
	if over := cmp.Or(n.ctx.Err(), ctx.Err()); over != nil {
		err = errors.Join(err, fmt.Errorf("threepio: open: %w", n.because(over)))
	}
	if err != nil {
		return err
	}
	n.phase = phaseOpen
	close(n.ready)
	return nil
}

// Close ends every subscription, send, call and handler, waits for them, and
// closes the transport. An Open in progress is given up.
//
// It returns what went wrong on the way, such as that what was sent last may not have
// arrived, that the answer of a handler did not get out, or that the connection was lost
// while it waited for one. It returns the same error every time it is called. It waits for
// handlers, so it must not be called from one, nor from a hook, and a handler that takes no
// notice of its ctx keeps it waiting.
func (n *Node) Close() error {
	if n.end() {
		defer close(n.closed)
		n.closeErr = n.shut()
		return n.closeErr
	}
	<-n.closed
	return n.closeErr
}

// end has whatever is in progress end, and says whether nobody has before.
func (n *Node) end() (first bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	first = n.phase != phaseClosed
	n.phase = phaseClosed
	n.cancel(ErrClosed)
	return first
}

// shut waits until all of that has ended, and closes the transport.
func (n *Node) shut() error {
	n.opening.Wait()
	var errs []error
	for _, f := range slices.Backward(n.feeds) {
		errs = append(errs, f.close())
	}
	n.busy.Wait()
	n.mu.Lock()
	errs = append(errs, n.unsaid...)
	n.mu.Unlock()
	return errors.Join(append(errs, n.d.Close())...)
}

// lose has Close return err, unless it is past that and the driver closes, which then says so itself.
func (n *Node) lose(err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.unsaid = append(n.unsaid, err)
}

// enter counts one use of the node, which Close waits for. Unless it fails,
// n.busy.Done ends that.
func (n *Node) enter() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.phase.usable(); err != nil {
		return err
	}
	n.busy.Add(1)
	return nil
}

// firstWord is how long a request that arrives before the node is open waits for that. There
// can be some as soon as the transport is, which is hardly a moment sooner, unless another
// transport of the program takes its time.
const firstWord = time.Second

// admit is enter for a request, which it has wait for that long.
func (n *Node) admit() error {
	err := n.enter()
	if !errors.Is(err, ErrNotOpen) {
		return err
	}
	select {
	case <-n.ready:
	case <-n.ctx.Done():
	case <-time.After(firstWord):
	}
	return n.enter()
}

// bind returns a ctx for the driver, which also ends with the node.
func (n *Node) bind(ctx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	unhook := context.AfterFunc(n.ctx, func() { cancel(context.Cause(n.ctx)) })
	return ctx, func() {
		unhook()
		cancel(nil)
	}
}

// lastWord is how long an answer may take to leave once the node closes. It only
// takes any time if the transport has stopped taking messages.
const lastWord = time.Second

// outlast returns a ctx for what the closing node still waits for, if not for
// longer than lastWord.
func (n *Node) outlast(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	unhook := context.AfterFunc(n.ctx, func() {
		select {
		case <-time.After(lastWord):
			cancel()
		case <-ctx.Done():
		}
	})
	return ctx, func() {
		unhook()
		cancel()
	}
}

// because adds to err that the node is closed, if it is. The driver only saw its
// ctx end.
func (n *Node) because(err error) error {
	if n.ctx.Err() != nil {
		return fmt.Errorf("%w: %w", ErrClosed, err)
	}
	return err
}
