package threepio

import (
	"time"

	"github.com/heojeongbo/threepio/driver"
)

// Option adjusts one declaration.
type Option func(*options)

type options struct {
	optional bool
	reading  driver.Reading
}

// Optional lets the program run without the endpoint. If the transport refuses
// it, [Node.Open] succeeds all the same, [Hooks.Unavailable] is told, and whatever
// uses it gets an error or finds nothing.
//
// Without it, an endpoint that cannot be used makes Open fail. So does, with it
// too, a mistake in the declaration, such as a call without a timeout. That is one
// on every transport, and not to be taken for something this one does not have.
func Optional() Option {
	return func(o *options) { o.optional = true }
}

// Every says that the newest message each d is enough, for a topic published
// more often than the program looks at it. Whoever subscribes gets no more than
// that over time, whatever the transport delivers: a message is left out if a
// newer one replaces it before its turn. Two may still come within half of d, since what is
// sent just as often as it is wanted comes a little sooner or later. The last one always
// arrives, unless the subscription ends before that, or the node. Topics that a pattern
// stands for do not hold up each other.
//
// It also lets a driver do less, such as look only that often, so that what
// [State.Get] returns may be d behind too. It applies to a [State] and a [Stream].
func Every(d time.Duration) Option {
	return func(o *options) { o.reading.Every = max(d, 0) }
}
