package threepio

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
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

	// failing is set from the time Hooks.Failing is told until something works.
	failing atomic.Bool
}

// declare has do declare ep on the driver, if check finds nothing wrong with what
// the program asks for. What goes wrong is for Open to tell, and only after Open
// there is nobody but the hook to tell it.
func (n *Node) declare(op string, ep Endpoint, opts []Option, check, do func(e *endpoint) error) *endpoint {
	e := &endpoint{n: n, op: op, ep: ep}
	for _, opt := range opts {
		opt(&e.options)
	}
	if inTime := n.add(e, check, do); !inTime {
		e.unavailable()
	}
	return e
}

// add does what declare says, with n.mu held. inTime is false if that is not
// possible any more.
func (n *Node) add(e *endpoint, check, do func(e *endpoint) error) (inTime bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.phase.declarable(); err != nil {
		e.cause.Store(&err)
		return false
	}
	err := cmp.Or(wellFormed(e.ep.Name), check(e))
	if err != nil {
		e.optional = false // it would be as wrong on any other transport
	} else {
		err = do(e)
	}
	if err != nil {
		e.refuse(err)
	}
	return true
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

// Err returns why the endpoint cannot be used, or nil if it can. It says
// nothing about whether anybody is at the other end.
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

// fails tells the hook, unless the endpoint was failing already, or the node is
// closing, which ends whatever is still in progress.
func (e *endpoint) fails(err error) {
	if e.n.ctx.Err() != nil || e.failing.Swap(true) {
		return
	}
	if h := e.n.Hooks.Failing; h != nil {
		h(e.ep, e.wrap(err))
	}
}

func (e *endpoint) works() { e.failing.Store(false) }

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
		return e.wrap(fmt.Errorf("%w: %w", driver.ErrNotSent, err))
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
