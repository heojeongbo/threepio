package driver

import (
	"errors"
	"fmt"
)

var (
	// ErrNotSent says that what was to be sent has reached nobody, and will not,
	// so that sending it again repeats nothing.
	//
	// Report it only when that is certain, with [NotSent] if there is more to say. A
	// request whose fate is unknown is reported with any other error, because a program
	// that is told it was not sent is entitled to send it again.
	ErrNotSent = errors.New("not sent")

	// ErrUnserved is why a request was not sent if nobody serves the procedure. Report it with [NotSent], and
	// nothing else that keeps a request from leaving, because a program can take it that the other side has
	// no such procedure. A transport that does not know has nothing to report: nobody answers then.
	ErrUnserved = errors.New("nobody serves it")

	// ErrRefused says that the other side answered a request with an error. It may
	// have done some of what it was asked for, or all of it.
	ErrRefused = errors.New("refused")

	// ErrDeleted is what decoding a [Deleted] comes to: a retained topic has no last message any more.
	// A program whose messages have a way of their own to say so can return it from its decoder.
	ErrDeleted = errors.New("deleted")
)

// NotSent returns [ErrNotSent] with the reason for it. It matches whatever why does,
// but for [ErrRefused].
//
// Why can come from the program, as when a message of its own cannot be encoded, and can
// then be what became of another request. That one was refused, and this one was not sent.
func NotSent(why error) error { return notSent{why} }

type notSent struct{ why error }

func (e notSent) Error() string { return fmt.Sprintf("%v: %v", ErrNotSent, e.why) }

func (e notSent) Is(target error) bool {
	return target == ErrNotSent || target != ErrRefused && errors.Is(e.why, target)
}

func (e notSent) As(target any) bool { return errors.As(e.why, target) }
