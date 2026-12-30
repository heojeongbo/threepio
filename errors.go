package threepio

import (
	"errors"

	"github.com/heojeongbo/threepio/driver"
)

var (
	// ErrNotSent says that what was to be sent has reached nobody, and will not,
	// so that sending it again repeats nothing.
	ErrNotSent = driver.ErrNotSent

	// ErrUnserved is why a request was not sent if nobody serves the procedure, so it is
	// [ErrNotSent] as well. Whoever does may only have yet to come. Not every transport can tell
	// a caller. On the others nobody answers, which is [ErrNoAnswer].
	ErrUnserved = driver.ErrUnserved

	// ErrNoAnswer says that a request was sent and no answer came in time. The
	// other side may have acted on it, so sending it again is only safe if doing
	// it twice is. A layer that does not wait as long as the program would returns it
	// as well.
	ErrNoAnswer = errors.New("no answer")

	// ErrRefused says that the other side answered a request with an error. It may
	// have done some of what it was asked for, or all of it, which only that error can
	// say. Not every transport can tell a caller of one. On the others the caller gets
	// [ErrNoAnswer].
	ErrRefused = driver.ErrRefused

	// ErrNotOpen is why something declared cannot be used before [Node.Open] has
	// returned.
	ErrNotOpen = errors.New("the node is not open")

	// ErrOpened is why nothing can be declared, and why a node cannot be opened
	// again, from [Node.Open] until [Node.Close].
	ErrOpened = errors.New("the node has already been opened")

	// ErrClosed is why nothing can be used after [Node.Close].
	ErrClosed = errors.New("the node is closed")
)

// outcome is an error that says what became of one request: is, which is one of
// [ErrNotSent], [ErrNoAnswer] and [ErrRefused], or nil if none of them is known.
//
// Nothing that is in it can say so in its place. Some of that comes from the program,
// such as why it gave up on a request, or why a message of its own could not be
// encoded or decoded. That can be what became of another request, and says nothing
// about this one. For everything else it matches whatever the error in it does.
type outcome struct {
	error
	is error
}

func (o outcome) Is(target error) bool {
	switch target {
	case ErrNotSent, ErrNoAnswer, ErrRefused:
		return target == o.is
	}
	return errors.Is(o.error, target)
}

func (o outcome) As(target any) bool { return errors.As(o.error, target) }
