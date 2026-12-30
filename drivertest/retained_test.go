package drivertest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/internal/faulty"
)

// wrongRetained are the faults that the checks in retained.go find.
func wrongRetained(l *line) []fault {
	// deletion has f deliver what says that the last message is deleted.
	deletion := func(f func(s driver.Sink, deleted, last driver.Message)) faulty.Driver {
		var last atomic.Pointer[driver.Encoded]
		return faulty.Driver{OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
			if _, ok := m.(driver.Deleted); ok {
				f(s, m, *last.Load())
				return
			}
			last.Store(new(copyOf(m)))
			s.Deliver(m)
		})}
	}
	// first has f deliver what each subscription receives first, which is what the topic has kept.
	first := func(f func(s driver.Sink, m driver.Message)) func(driver.Receive) driver.Receive {
		return func(next driver.Receive) driver.Receive {
			return func(s driver.Sink) (func() error, error) {
				var later atomic.Bool
				return faulty.Deliver(func(s driver.Sink, m driver.Message) {
					if later.Swap(true) {
						s.Deliver(m)
					} else {
						f(s, m)
					}
				})(next)(s)
			}
		}
	}
	return []fault{
		{
			"a late subscriber to a retained topic hears the last message",
			"nothing can be sent",
			mute,
			"send: fault",
		},
		{
			"it comes under the name of the topic",
			"what is kept does not",
			faulty.Driver{OnReceive: first(func(s driver.Sink, m driver.Message) { s.Deliver(renamed{m, "door"}) })},
			`message 1 was sent to "greenhouse/door", and a late subscriber received [Recover message 1 of "door"]`,
		},
		{
			"whoever reads a retained topic receives every message",
			"it receives the newest now and then",
			faulty.Driver{OnReceive: newestOnly},
			"who asked for every message of a retained topic received the messages [20], and [1 2 ",
		},
		{
			"who joins while messages are sent hears them in order",
			"what is kept is asked for by itself, and comes later",
			faulty.Driver{OnReceive: first(func(s driver.Sink, m driver.Message) {
				kept := copyOf(m)
				time.AfterFunc(3*time.Millisecond, func() { s.Deliver(kept) })
			})},
			"message 20 was the last as somebody subscribed, and 1 to 19 were sent after that. They arrived as [1 2 ",
		},
		{
			"each of two retained topics keeps its own last message",
			"one message is kept for all",
			func() faulty.Driver {
				var last atomic.Int64
				return faulty.Driver{
					OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
						last.Store(int64(m.Celsius))
						return next(ctx, m)
					}),
					OnReceive: first(func(s driver.Sink, m driver.Message) { s.Deliver(arriving(m.Name(), int(last.Load()))) }),
				}
			}(),
			"a late subscriber to one of two retained topics received the messages [2], and [1] were sent",
		},
		{
			"each of two retained topics keeps its own last message",
			"one message is kept for all while there is no connection",
			func() faulty.Driver {
				var kept atomic.Pointer[func()]
				return faulty.Driver{
					OnOpen: func(ctx context.Context, next func(context.Context) error) error {
						l.onBack(func() {
							if send := kept.Swap(nil); send != nil {
								(*send)()
							}
						})
						return next(ctx)
					},
					OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
						if !l.down() {
							return next(ctx, m)
						}
						m = new(*m)
						kept.Store(new(func() { _ = next(context.Background(), m) }))
						return nil
					}),
				}
			}(),
			"6 was the last message while there was no connection, and a subscriber to one of two retained topics received [1",
		},
		{
			"a retained message is the sender's again when Send returns",
			"it is encoded for whoever subscribes",
			func() faulty.Driver {
				var kept atomic.Pointer[reading]
				return faulty.Driver{
					OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
						kept.Store(m)
						return next(ctx, m)
					}),
					OnReceive: first(func(s driver.Sink, m driver.Message) { s.Deliver(arriving(m.Name(), peek(kept.Load()))) }),
				}
			}(),
			"a late subscriber has &{Celsius:2}, not &{Celsius:1}, which was sent and changed by the sender once Send had returned",
		},
		{
			"a retained message is the sender's again when Send returns",
			"it is encoded again when the connection is back",
			faulty.Driver{OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
				l.onBack(func() { _ = next(context.Background(), &reading{Celsius: peek(m)}) })
				return next(ctx, m)
			})},
			"a late subscriber has &{Celsius:2}, not &{Celsius:1}, which was sent before the connection was lost, and changed by",
		},
		{
			"the last message of a retained topic arrives although the driver closes",
			"it closes before it has sent it",
			func() faulty.Driver {
				later, onClose := untilClosed()
				return faulty.Driver{
					OnSend: sending(func(_ context.Context, m *reading, next driver.Send) error {
						m = new(*m)
						later(func() { _ = next(context.Background(), m) })
						return nil
					}),
					OnClose: onClose,
				}
			}(),
			"a subscriber has received nothing, and &{Celsius:20} was sent just before the driver closed and said nothing",
		},
		{
			"the last message of a retained topic arrives although the driver closes",
			"it says that something may be lost, whatever has become of it",
			faulty.Driver{OnClose: func(next func() error) error { return errors.Join(next(), errFault) }},
			"there is a connection, and Close: fault",
		},
		{
			"everybody who had it hears that, and of which topic",
			"one subscription of a program does",
			func() faulty.Driver {
				var n atomic.Int32
				return deletion(func(s driver.Sink, deleted, _ driver.Message) {
					if n.Add(1) == 1 {
						s.Deliver(deleted)
					}
				})
			}(),
			`in one program did not hear that within 250ms. It received [Recover message 1 of "greenhouse/door"]`,
		},
		{
			"everybody who had it hears that, and of which topic",
			"what is deleted is another topic",
			deletion(func(s driver.Sink, _, _ driver.Message) { s.Deliver(driver.Deleted{Topic: "door"}) }),
			`subscription 1 of 3 in one program did not hear that within 250ms. It received [Recover message 1 of "greenhouse/door" "door" deleted]`,
		},
		{
			"a pattern of retained topics hears what they keep, or is refused",
			"it does not, and is accepted",
			faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error {
				if driver.IsPattern(ep.Name) {
					ep.Retained = false
				}
				return nil
			}},
			`message 1 is the last one of "greenhouse/door". The driver accepts the pattern "{one}/door", and who subscribes to it received [Recover] within 250ms`,
		},
		{
			"a pattern of retained topics hears what they keep, or is refused",
			"it does not say that it cannot do so",
			faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error {
				if driver.IsPattern(ep.Name) {
					return errFault
				}
				return nil
			}},
			"subscribing to {Name:{one}/door Type: Retained:true Procedure:false} returned fault, not an error that wraps errors.ErrUnsupported",
		},
		{
			"a retained topic does not keep what is given up before it leaves",
			"it does",
			faulty.Driver{OnSend: allTheSame},
			"received 1 messages, [&{Celsius:20}], not the 1 that were sent, [&{Celsius:1}]",
		},
		{
			"a retained topic does not keep what is given up before it leaves",
			"nothing is sent any more after that",
			faulty.Driver{OnSend: jams},
			"send: not sent: it is held up",
		},
		{
			"a retained topic does not keep what is given up before it leaves",
			"nothing is kept any more after that",
			faulty.Driver{OnSend: func(next driver.Send) driver.Send {
				var over atomic.Bool
				return func(ctx context.Context, v any) error {
					if ctx.Err() != nil {
						over.Store(true)
					} else if over.Load() {
						return nil
					}
					return next(ctx, v)
				}
			}},
			"a subscriber has &{Celsius:1}, not &{Celsius:2}, which was sent after those",
		},
		{
			"a late subscriber to a retained topic hears the last message",
			"the topic is quietly taken for one that is not retained",
			faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error {
				ep.Retained = false
				return nil
			}},
			"a late subscriber has received nothing, and &{Celsius:20} was sent before it subscribed",
		},
		{
			"a late subscriber to a retained topic hears the last message",
			"only the first time",
			func() faulty.Driver {
				var n atomic.Int32
				return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
					return func(s driver.Sink) (func() error, error) {
						if n.Add(1) > 1 {
							return func() error { return nil }, nil
						}
						return next(s)
					}
				}}
			}(),
			"received 0 messages",
		},
		{
			"a late subscriber to a retained topic hears the last message",
			"only if nobody else is subscribed",
			func() faulty.Driver {
				var n atomic.Int32
				return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
					return func(s driver.Sink) (func() error, error) {
						if n.Add(1) > 1 {
							return func() error { n.Add(-1); return nil }, nil
						}
						stop, err := next(s)
						return func() error { n.Add(-1); return stop() }, err
					}
				}}
			}(),
			"received 0 messages",
		},
		{
			"a late subscriber to a retained topic hears the last message",
			"only until somebody else has heard it, who is still subscribed",
			func() faulty.Driver {
				var heard atomic.Int32 // how many of those who are subscribed have
				return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
					return func(s driver.Sink) (func() error, error) {
						if heard.Load() > 0 {
							return func() error { return nil }, nil
						}
						hears := sync.OnceFunc(func() { heard.Add(1) })
						stop, err := faulty.Deliver(func(s driver.Sink, m driver.Message) {
							s.Deliver(m)
							hears()
						})(next)(s)
						return func() error {
							err := stop()
							hears() // if it has not
							heard.Add(-1)
							return err
						}, err
					}
				}}
			}(),
			"received 0 messages",
		},
		{
			"a late subscriber to a retained topic hears the last message",
			"an older one comes with it",
			faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
				return func(s driver.Sink) (func() error, error) {
					s.Deliver(driver.Encoded{Data: []byte(`{"Celsius":19}`), Codec: driver.JSON})
					return next(s)
				}
			}},
			"received 2 messages",
		},
		{
			"a retained topic keeps a message with nothing set",
			"the broker takes no bytes for a wish to forget the topic",
			faulty.Driver{OnSend: func(next driver.Send) driver.Send {
				return func(ctx context.Context, v any) error {
					if celsius(v) == 0 {
						return nil
					}
					return next(ctx, v)
				}
			}},
			"a late subscriber has &{Celsius:1}, not &{Celsius:0}, which was sent before it subscribed",
		},
		{
			"nobody has the last message of a retained topic any more once it is deleted",
			"whoever receives the topic is not told",
			deletion(func(driver.Sink, driver.Message, driver.Message) {}),
			"a subscriber did not hear within 250ms that the last message was deleted",
		},
		{
			"nobody has the last message of a retained topic any more once it is deleted",
			"it arrives once more after that",
			deletion(func(s driver.Sink, deleted, last driver.Message) {
				s.Deliver(deleted)
				s.Deliver(last)
			}),
			"received 1 messages, [&{Celsius:1}], not the 0 that were sent",
		},
		{
			"nobody has the last message of a retained topic any more once it is deleted",
			"the driver still has it for whoever joins",
			func() faulty.Driver {
				var last atomic.Pointer[driver.Message]
				return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
					return func(s driver.Sink) (func() error, error) {
						if m := last.Load(); m != nil {
							s.Deliver(*m)
						}
						return faulty.Deliver(func(s driver.Sink, m driver.Message) {
							if _, deleted := m.(driver.Deleted); !deleted {
								copied := driver.Message(copyOf(m))
								last.Store(&copied)
							}
							s.Deliver(m)
						})(next)(s)
					}
				}}
			}(),
			"received 1 messages, [&{Celsius:1}], not the 0 that were sent",
		},
		{
			"nobody has the last message of a retained topic any more once it is deleted",
			"it is taken for the end of the topic",
			func() faulty.Driver {
				var over atomic.Bool
				return faulty.Driver{OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
					if over.Load() {
						return
					}
					s.Deliver(m)
					if _, deleted := m.(driver.Deleted); deleted {
						over.Store(true)
					}
				})}
			}(),
			"the subscriber from before has received nothing, and &{Celsius:2} was sent after the one before was deleted",
		},
	}
}
