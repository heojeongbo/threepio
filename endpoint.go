package threepio

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/heojeongbo/threepio/driver"
)

// part is what may stand between two slashes of a name: a text, or a word in
// braces. See [driver.Match].
var part = regexp.MustCompile(`^([^{}]*|\{[^{}.]+(\.\.\.)?\})$`)

var (
	errNoName     = errors.New("it has no name")
	errPattern    = errors.New("a pattern stands for several names, and can only be read as a stream")
	errEvery      = errors.New("only a topic that is read has a use for Every")
	errNoLast     = errors.New("a procedure has no last message to keep, so it cannot be Retained")
	errProcedure  = errors.New("it says that it is a procedure, and is declared as a topic")
	errNilMessage = errors.New("there is no message")
)

// endpoint is what everything declared on a node has in common.
type endpoint struct {
	n  *Node
	op string
	ep Endpoint
	options

	// cause is why the endpoint cannot be used, nil while it can.
	cause atomic.Pointer[error]

	// lost is the transport's trouble: nothing arrives. wrong is the program's: it can make
	// nothing of what arrives. mute is that of a handler whose answer has not got out, which
	// can be the fault of either: it ends with the next response that does, and once the
	// transport works again. Otherwise they end without each other, since a request handled
	// well does not bring a connection back.
	lost, wrong, mute trouble

	// telling is held while one of them changes and the hook for that is told, so that
	// what the hooks hear of one endpoint is in the order in which it happened.
	telling sync.Mutex
}

// trouble is what was said last of something that goes wrong, or nil while
// nothing does.
type trouble = atomic.Pointer[error]

func newEndpoint(n *Node, op string, ep Endpoint, opts []Option) *endpoint {
	e := &endpoint{n: n, op: op, ep: ep}
	for _, opt := range opts {
		opt(&e.options)
	}
	return e
}

// declare has do declare e on the driver, if check finds nothing wrong with what
// the program asks for. What goes wrong is for Open to tell, and only after Open
// there is nobody but the hook to tell it.
//
// Whatever has e has to be complete before that: once it is declared, an Open that
// runs at the same time may start to use it.
func (e *endpoint) declare(check, do func() error) {
	late := e.n.add(e, check, do)
	if errors.Is(late, ErrOpened) {
		defer e.n.opening.Done()
	}
	if late != nil {
		e.unavailable()
	}
}

// add does what declare says, with n.mu held, or returns why it is too late for that.
// Then the hook is still to be told, which it has Close wait for unless that has begun.
func (n *Node) add(e *endpoint, check, do func() error) (late error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if late := n.phase.declarable(); late != nil {
		e.cause.Store(&late)
		if errors.Is(late, ErrOpened) {
			n.opening.Add(1)
		}
		return late
	}
	err := cmp.Or(wellFormed(e.ep.Name), check())
	if err != nil {
		e.optional = false // it would be as wrong on any other transport
	} else {
		err = do()
	}
	if err != nil {
		e.refuse(err)
	}
	return nil
}

// wellFormed refuses a name that looks like a pattern and is none. It would match
// nothing, or something else than it says.
func wellFormed(name string) error {
	if name == "" {
		return errNoName
	}
	parts := strings.Split(name, "/")
	for i, p := range parts {
		switch {
		case !part.MatchString(p):
			return fmt.Errorf("%q in it is neither a text nor a {word}", p)
		case strings.HasSuffix(p, "...}") && i < len(parts)-1:
			return fmt.Errorf("%q in it is not the last part", p)
		}
	}
	return nil
}

// refuse records why e cannot be used, for Open to tell.
func (e *endpoint) refuse(err error) {
	e.cause.Store(&err)
	e.n.refused = append(e.n.refused, e)
}

// Err returns why the endpoint cannot be used, or nil if nothing is known that is wrong
// with it. It says nothing of the node, which may not be open, nor of whether anybody is
// at the other end.
func (e *endpoint) Err() error {
	if cause := e.cause.Load(); cause != nil {
		return e.wrap(*cause)
	}
	return nil
}

func (e *endpoint) wrap(err error) error {
	return fmt.Errorf("threepio: %s %q: %w", e.op, e.ep.Name, err)
}

func (e *endpoint) unavailable() {
	if h := e.n.Hooks.Unavailable; h != nil {
		h(e.ep, e.Err())
	}
}

func (e *endpoint) failing() bool {
	return e.lost.Load() != nil || e.wrong.Load() != nil || e.mute.Load() != nil
}

// fails records err as the trouble t of e, and tells the hook unless e was
// failing already. It returns what is said of t now, for works to end that. A node that
// closes ends whatever is still in progress, which has not failed: then nothing is said, and
// it returns nil.
func (e *endpoint) fails(t *trouble, err error) (said *error) {
	e.telling.Lock()
	defer e.telling.Unlock()
	if e.n.ctx.Err() != nil {
		return nil
	}
	known := e.failing()
	t.Store(&err)
	if h := e.n.Hooks.Failing; h != nil && !known {
		h(e.ep, e.wrap(err))
	}
	return &err
}

// works ends the trouble t of e, if said still is the last that was said of it,
// and tells the hook if e does not fail in the other way either.
func (e *endpoint) works(t *trouble, said *error) {
	if said == nil {
		return // as nearly always, which makes this all that it costs a message
	}
	e.telling.Lock()
	defer e.telling.Unlock()
	if !t.CompareAndSwap(said, nil) || e.failing() || e.n.ctx.Err() != nil {
		return
	}
	if h := e.n.Hooks.Recovered; h != nil {
		h(e.ep)
	}
}

// enter counts a use of the endpoint that sends something, as [Node.enter]
// does. If it fails, nothing has been sent.
func (e *endpoint) enter(ctx context.Context, empty bool) error {
	var err error
	cause := e.cause.Load()
	switch {
	case cause != nil:
		err = *cause
	case empty:
		err = errNilMessage
	default:
		if err = ctx.Err(); err == nil {
			err = e.n.enter()
		}
	}
	if err != nil {
		return e.wrap(outcome{fmt.Errorf("%w: %w", ErrNotSent, err), ErrNotSent})
	}
	return nil
}

// concrete refuses a pattern, for an operation that needs one name.
func (e *endpoint) concrete() error {
	if driver.IsPattern(e.ep.Name) {
		return errPattern
	}
	return nil
}

// unread refuses what only a topic that is read can have.
func (e *endpoint) unread() error {
	if e.reading != (driver.Reading{}) {
		return errEvery
	}
	return e.concrete()
}

// topic refuses what is a procedure, such as one that a hook was told of.
func (e *endpoint) topic() error {
	if e.ep.Procedure {
		return errProcedure
	}
	return nil
}

// procedure refuses what only a topic can have.
func (e *endpoint) procedure() error {
	if e.ep.Retained {
		return errNoLast
	}
	return e.unread()
}
