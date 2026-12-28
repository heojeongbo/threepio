package threepio

import (
	"errors"

	"github.com/heojeongbo/threepio/driver"
)

var (
	// ErrNotSent says that what was to be sent has reached nobody, and will not,
	// so that sending it again repeats nothing.
	ErrNotSent = driver.ErrNotSent

	// ErrNoAnswer says that a request was sent and no answer came in time. The
	// other side may have acted on it, so sending it again is only safe if doing
	// it twice is.
	ErrNoAnswer = errors.New("no answer")

	// ErrRefused says that the other side answered a request with an error. Only
	// some transports can tell a caller that. On the others the caller gets
	// [ErrNoAnswer].
	ErrRefused = driver.ErrRefused

	// ErrNotOpen is why something declared cannot be used before [Node.Open] has
	// returned.
	ErrNotOpen = errors.New("the node is not open")

	// ErrOpened is why nothing can be declared, and why a node cannot be opened
	// again, once [Node.Open] has been called.
	ErrOpened = errors.New("the node has already been opened")

	// ErrClosed is why nothing can be used after [Node.Close].
	ErrClosed = errors.New("the node is closed")
)
