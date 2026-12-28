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

	// ErrRefused says that the other side answered a request with an error. It may
	// have done some of what it was asked for, or all of it.
	ErrRefused = errors.New("refused")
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
