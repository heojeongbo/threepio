package threepio

import (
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
// starts be used like one that does not, and what puts every endpoint that
// cannot work in the error of one call at startup. Several goroutines may declare at
// once, and have to be done before Open is called: what comes after that is too late.
type Node struct {
	// Hooks observe the node. Set them before Open.
	Hooks Hooks

	d driver.Driver

	// ctx ends when the node closes, and every send, call and handler with it.
	ctx    context.Context
	cancel context.CancelCauseFunc

	// ready is closed once Open has succeeded. A request that arrives while
	// Open is still at it waits for that.
	ready chan struct{}

	// opening is held by Open, for Close to wait for.
	opening sync.Mutex

	// mu guards what follows it. It is held while an endpoint is declared, which
	// makes declarations one at a time, and never while anything is sent,
	// received, called or served.
	mu      sync.Mutex
	phase   phase
	feeds   []opener
	served  []string    // the procedures that have a handler
	refused []*endpoint // what cannot be used; once Open runs, it alone adds to it

	// busy counts the sends, calls and handlers in progress. It grows only
	// under mu and while the phase is open, so Close can wait for it.
	busy sync.WaitGroup

	closeOnce sync.Once
	closeErr  error
}

// opener is a [feed], of whatever message type.
type opener interface {
	open()
	close() error
}

// phase is how far a node has come. It only moves forward.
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
// A topic that a pattern has found counts as an endpoint of its own when its messages
// cannot be decoded, so what is wrong with one is not said of the others.
type Hooks struct {
	// Unavailable is called once for each endpoint the program has to do
	// without: by Open for an [Optional] one that cannot be used, whatever else
	// comes of Open, and at once for one that is declared after it.
	Unavailable func(ep Endpoint, err error)

	// Failing is called when an endpoint starts to fail: its messages or
	// requests cannot be decoded, the transport reports an error receiving them,
	// such as a lost connection, its handler returns one, or an answer does not get
	// out. It is not called again for that endpoint until it has recovered, so what
	// fails a hundred times a second is said once. What ends because the node
	// closes has not failed.
	Failing func(ep Endpoint, err error)

	// Recovered is called when an endpoint that Failing was called for works again:
	// the next message or request has come through, or the transport reports that
	// they will. Of a [Stream] that nobody is subscribed to any more neither can be
	// known, so it is not called before somebody is.
	Recovered func(ep Endpoint)
}

// New returns a node on the transport of d. The node owns d and closes it. For
// several transports at once, see [Mux].
func New(d driver.Driver) *Node {
	ctx, cancel := context.WithCancelCause(context.Background())
	return &Node{d: d, ctx: ctx, cancel: cancel, ready: make(chan struct{})}
}

// Open connects to the transport and starts receiving what the node's states
// need.
//
// It fails if the transport cannot be opened, if any endpoint is declared wrongly,
// and if any that is not [Optional] cannot be used, with an error that names all
// of those. The node is closed then. ctx bounds opening and nothing after it.
func (n *Node) Open(ctx context.Context) error {
	begun, err := n.open(ctx)
	if !begun {
		return err
	}
	for _, e := range n.refused {
		if e.optional {
			e.unavailable()
		}
	}
	if err != nil {
		return errors.Join(err, n.Close())
	}
	return nil
}

// open does the part of Open that Close waits for. begun is false if there is
// nothing to do, because the node has been opened or closed before.
func (n *Node) open(ctx context.Context) (begun bool, err error) {
	n.opening.Lock()
	defer n.opening.Unlock()
	if err := n.begin(); err != nil {
		return false, err
	}
	return true, n.start(ctx)
}

// begin ends declaring.
func (n *Node) begin() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.phase.declarable(); err != nil {
		return err
	}
	n.phase = phaseOpening
	return nil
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

func (n *Node) start(ctx context.Context) error {
	if err := n.missing(); err != nil {
		return err
	}
	ctx, cancel := n.bind(ctx)
	defer cancel()
	if err := n.d.Open(ctx); err != nil {
		return fmt.Errorf("threepio: open the transport: %w", n.because(err))
	}
	for _, f := range n.feeds {
		f.open()
	}
	if err := n.missing(); err != nil {
		return err
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.phase == phaseClosed {
		return ErrClosed
	}
	n.phase = phaseOpen
	close(n.ready)
	return nil
}

// Close ends every subscription, send, call and handler, waits for them, and
// closes the transport. An Open in progress is given up.
//
// It returns what went wrong on the way, and the same error every time it is
// called. It waits for handlers, so it must not be called from one, and one that
// takes no notice of its ctx keeps it waiting.
func (n *Node) Close() error {
	n.closeOnce.Do(func() {
		n.mu.Lock()
		n.phase = phaseClosed
		n.mu.Unlock()
		n.cancel(ErrClosed)

		n.opening.Lock()
		defer n.opening.Unlock()

		var errs []error
		for _, f := range slices.Backward(n.feeds) {
			errs = append(errs, f.close())
		}
		n.busy.Wait()
		n.closeErr = errors.Join(append(errs, n.d.Close())...)
	})
	return n.closeErr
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
