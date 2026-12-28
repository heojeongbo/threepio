package driver

import "errors"

var (
	// ErrNotSent says that what was to be sent has reached nobody, and will not,
	// so that sending it again repeats nothing.
	//
	// Report it only when that is certain. A request whose fate is unknown is
	// reported with any other error, because a program that is told it was not
	// sent is entitled to send it again.
	ErrNotSent = errors.New("not sent")

	// ErrRefused says that the other side answered a request with an error.
	ErrRefused = errors.New("refused")
)
