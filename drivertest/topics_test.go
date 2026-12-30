package drivertest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/internal/faulty"
)

// wrongTopics are the faults that the checks in topics.go find.
func wrongTopics() []fault {
	twice := func(name string) faulty.Driver { // whoever reads that gets everything twice
		var declared string
		return faulty.Driver{
			OnDeclare: func(ep *driver.Endpoint) error {
				declared = ep.Name
				return nil
			},
			OnReceive: func(next driver.Receive) driver.Receive {
				if declared != name {
					return next
				}
				return faulty.Deliver(func(s driver.Sink, m driver.Message) {
					s.Deliver(m)
					s.Deliver(m)
				})(next)
			},
		}
	}
	// endsAll has whoever stops end every subscription of the topic, at once or a while later.
	endsAll := func(later time.Duration) faulty.Driver {
		var subscribed atomic.Bool
		return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
			return func(s driver.Sink) (func() error, error) {
				subscribed.Store(true)
				stop, err := faulty.Deliver(func(s driver.Sink, m driver.Message) {
					if subscribed.Load() {
						s.Deliver(m)
					}
				})(next)(s)
				return func() error {
					if later == 0 {
						subscribed.Store(false)
					} else {
						time.AfterFunc(later, func() { subscribed.Store(false) })
					}
					return stop()
				}, err
			}
		}}
	}
	// few has the nth subscription get every other message, as one does that asks for few.
	few := func(nth int32) faulty.Driver {
		var n atomic.Int32
		return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
			if n.Add(1) != nth {
				return next
			}
			return faulty.Deliver(func(s driver.Sink, m driver.Message) {
				if number(m)%2 == 0 {
					s.Deliver(m)
				}
			})(next)
		}}
	}
	// theOtherGone returns a driver on which wait takes its time once a program has closed.
	theOtherGone := func(f func(wait func()) faulty.Driver) faulty.Driver {
		var gone atomic.Bool
		d := f(func() {
			if gone.Load() {
				time.Sleep(100 * time.Millisecond)
			}
		})
		d.OnClose = func(next func() error) error { gone.Store(true); return next() }
		return d
	}
	asRetained := faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error { ep.Retained = true; return nil }}
	return []fault{
		{
			"messages arrive in the order they were sent",
			"nothing can be sent",
			mute,
			"nothing could be sent within 250ms: fault",
		},
		{
			"messages arrive in the order they were sent",
			"one with nothing set is no bytes, and gets lost",
			faulty.Driver{OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
				if m.Celsius == 0 {
					return nil
				}
				return next(ctx, m)
			})},
			"message 1 arrived, and none that has nothing set did within 250ms",
		},
		{
			"the same message arrives as often as it is sent",
			"one that is the same as the last one is left out",
			faulty.Driver{OnSend: func(next driver.Send) driver.Send {
				var last atomic.Int64
				return func(ctx context.Context, v any) error {
					if n := int64(celsius(v)); last.Swap(n) == n && n > 0 {
						return nil
					}
					return next(ctx, v)
				}
			}},
			"received the messages [1], and [1 1 1] were sent",
		},
		{
			"the same message arrives as often as it is sent",
			"what arrives is another one",
			faulty.Driver{OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
				if number(m) > 0 {
					m = arriving(m.Name(), 999)
				}
				s.Deliver(m)
			})},
			"received the messages [-1 -1 -1], and [1 1 1] were sent",
		},
		{
			"messages that are sent at once all arrive, those of each sender in order",
			"there is room for one on the way out",
			func() faulty.Driver {
				var leaves atomic.Pointer[reading]
				return faulty.Driver{OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
					leaves.Store(new(*m))
					time.Sleep(aWhile)
					return next(ctx, leaves.Load())
				})}
			}(),
			"4 goroutines sent 20 messages at once, Send returned nil for each, and 20 arrived: [",
		},
		{
			"messages that are sent at once all arrive, those of each sender in order",
			"each leaves on a goroutine of its own",
			faulty.Driver{OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
				if m.Celsius == 0 {
					return next(ctx, m)
				}
				m = new(*m)
				time.AfterFunc(time.Duration(messages+1-m.Celsius)*aWhile, func() { _ = next(context.Background(), m) })
				return nil
			})},
			"one of several goroutines sent message 13 before 17, and they arrived the other way round: [20 19 18 ",
		},
		{
			"so do those that two programs send on one topic at once",
			"one whose number has come is left out, and each program counts for itself",
			faulty.Driver{
				OnSend: func(next driver.Send) driver.Send {
					var n atomic.Int64
					return func(ctx context.Context, v any) error {
						return next(ctx, json.RawMessage(fmt.Sprintf(`{"Celsius":%d,"N":%d}`, celsius(v), n.Add(1))))
					}
				},
				OnReceive: func(next driver.Receive) driver.Receive {
					var last atomic.Int64
					return faulty.Deliver(func(s driver.Sink, m driver.Message) {
						var v struct{ N int64 }
						if _ = m.Decode(&v); v.N > last.Load() {
							last.Store(v.N)
							s.Deliver(m)
						}
					})(next)
				},
			},
			"two programs sent on one topic at once, and of the messages [1 2 3 4 5 6 7 8 9 10] of one the other received [",
		},
		{
			"two publishers of a topic in one program both work",
			"only the last one does",
			func() faulty.Driver {
				var n atomic.Int32
				return faulty.Driver{OnSend: func(next driver.Send) driver.Send {
					nth := n.Add(1)
					return func(ctx context.Context, v any) error {
						if nth < n.Load() {
							return nil
						}
						return next(ctx, v)
					}
				}}
			}(),
			"the first publisher of a topic in a program: nothing arrives within 250ms",
		},
		{
			"names that differ are kept apart, or refused",
			"the transport has slashes where others have dots",
			faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error {
				ep.Name = strings.ReplaceAll(ep.Name, ".", "/")
				return nil
			}},
			`and who reads "greenhouse/temperature", which was sent 1, received [1 2]`,
		},
		{
			"a sink that takes its time gets each message as it was sent",
			"there are 64 buffers, which are filled again",
			func() faulty.Driver {
				var buffers [64]reused
				var n atomic.Int32
				return faulty.Driver{OnReceive: queued(1000, func(m driver.Message) driver.Message {
					buffer := &buffers[int(n.Add(1))%len(buffers)]
					buffer.Store(&m)
					return buffer
				})}
			}(),
			"messages were sent faster than they are decoded, and after message 200 came ",
		},
		{
			"a sink that takes its time gets each message as it was sent",
			"there is room for 100, and what finds none is left out",
			faulty.Driver{OnReceive: queued(100, asItIs)},
			"messages were sent faster than they are decoded, and of 200 the last to arrive is 10",
		},
		{
			"the end of one subscription is not that of another",
			"it is that of all",
			endsAll(0),
			"whoever goes on when another subscription has ended received the messages [], and [1 2 ",
		},
		{
			"a subscription works that starts as soon as another has stopped",
			"the end of the one before comes later, and ends it",
			endsAll(time.Millisecond),
			"a subscription that started as soon as the one before it had stopped: nothing arrives within 250ms",
		},
		{
			"a message nobody takes is not kept for later",
			"it is, as if the topic were retained",
			asRetained,
			"it received 1 messages that were sent while nobody was there to take them",
		},
		{
			"nor is one for a program that has yet to open",
			"it is, as if the topic were retained",
			asRetained,
			"it received 1 messages that were sent while nobody was there to take them",
		},
		{
			"and it stays the last",
			"one that came before it is delivered after it",
			faulty.Driver{OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
				late := copyOf(m)
				s.Deliver(m)
				if number(late) == messages-1 {
					time.AfterFunc(time.Millisecond, func() { s.Deliver(late) })
				}
			})},
			"who asked for the newest now and then received [1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 19]",
		},
		{
			"how seldom one reader looks makes no difference to another",
			"whoever subscribes after one that asks for few gets few",
			few(3),
			"who asked for every message, after somebody who did not, received the messages [2 4 ",
		},
		{
			"how seldom one reader looks makes no difference to another",
			"whoever has subscribed before that does",
			few(1),
			"who asked for every message, before somebody who did not, received the messages [2 4 ",
		},
		{
			"one that is given up at any moment arrives, or was not sent, and not both",
			"whoever gives it up while it leaves hears that it has not",
			faulty.Driver{OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
				err := next(ctx, m)
				if time.Sleep(aWhile); ctx.Err() != nil {
					return driver.NotSent(ctx.Err())
				}
				return err
			})},
			`a message was given up and Send said "not sent: context canceled", and it arrived`,
		},
		{
			"one that is given up at any moment arrives, or was not sent, and not both",
			"nothing is sent any more after that",
			func() faulty.Driver {
				var over atomic.Bool
				return faulty.Driver{OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
					if time.Sleep(aWhile); ctx.Err() != nil {
						over.Store(true)
					}
					if over.Load() {
						return driver.ErrNotSent
					}
					return next(ctx, m)
				})}
			}(),
			"nothing arrives any more within 250ms",
		},
		{
			"what is sent or called when the other program has closed ends with its context",
			"a Send waits for somebody to take it",
			theOtherGone(func(wait func()) faulty.Driver {
				return faulty.Driver{OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
					wait()
					return next(ctx, m)
				})}
			}),
			"the other program has closed, and Send returned 95ms after its context had ended",
		},
		{
			"what is sent or called when the other program has closed ends with its context",
			"a call waits for somebody to answer it",
			theOtherGone(func(wait func()) faulty.Driver {
				return faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
					wait()
					return next(ctx, req)
				})}
			}),
			"the other program has closed, and a call returned 95ms after its context had ended",
		},
		{
			"nothing of a driver goes on once Close has returned",
			"it leaves the rest to a goroutine",
			faulty.Driver{OnClose: func(next func() error) error {
				go time.Sleep(60 * time.Millisecond)
				return next()
			}},
			"Close returned 25ms ago, and this is still running:",
		},
		{
			"any pattern receives what driver.Match says, or is refused",
			"each is taken for one that matches everything",
			faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error {
				if driver.IsPattern(ep.Name) {
					ep.Name = "{any...}"
				}
				return nil
			}},
			`the pattern "{one}" matches "greenhouse/temperature": false. A message on that arrived under this name: true`,
		},
		{
			"a pattern receives a topic that is published only later",
			"it looks for topics once",
			func() faulty.Driver {
				var programs atomic.Int32 // that are open, and publish
				return faulty.Driver{
					OnOpen: func(ctx context.Context, next func(context.Context) error) error {
						programs.Add(1)
						return next(ctx)
					},
					OnReceive: func(next driver.Receive) driver.Receive {
						return func(s driver.Sink) (func() error, error) {
							if programs.Load() < 2 {
								return func() error { return nil }, nil
							}
							return next(s)
						}
					},
				}
			}(),
			"who subscribed to a pattern before anybody published a topic that it matches: nothing arrives within 250ms",
		},
		{
			"a pattern receives neither requests nor answers",
			"it receives the answers",
			overhear(isPattern),
			"3 calls were made, and who reads the pattern {any...} received 6 messages more",
		},
		{
			"the last message of each topic of a pattern arrives however seldom the reader looks",
			"the newest of all of them is kept for a reader that does not look often",
			faulty.Driver{OnReceive: newestOnly},
			`and who reads "greenhouse/{one}" now and then received [message 4 of "greenhouse/temperature2"]`,
		},
		{
			"messages arrive in the order they were sent",
			"a message is lost",
			faulty.Driver{OnSend: func(next driver.Send) driver.Send {
				return func(ctx context.Context, v any) error {
					if celsius(v) == 3 {
						return nil
					}
					return next(ctx, v)
				}
			}},
			"received 19 messages",
		},
		{
			"messages arrive in the order they were sent",
			"the last one comes again, since nobody has acknowledged it in time",
			faulty.Driver{OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
				var v reading
				_ = m.Decode(&v)
				data, _ := driver.JSON.Marshal(&v)
				s.Deliver(driver.Encoded{Topic: m.Name(), Data: data, Codec: driver.JSON})
				if v.Celsius == messages {
					time.AfterFunc(time.Millisecond, func() {
						s.Deliver(driver.Encoded{Topic: m.Name(), Data: data, Codec: driver.JSON})
					})
				}
			})},
			"received 21 messages",
		},
		{
			"messages arrive in the order they were sent",
			"a message cannot be decoded",
			faulty.Driver{OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
				var v reading
				if _ = m.Decode(&v); v.Celsius == 3 {
					m = driver.Encoded{Data: []byte("{"), Codec: driver.JSON}
				}
				s.Deliver(m)
			})},
			"what was reported last: decode a message: unexpected end of JSON input",
		},
		{
			"messages arrive in the order they were sent",
			"none can be decoded",
			faulty.Driver{OnReceive: faulty.Deliver(func(s driver.Sink, _ driver.Message) {
				s.Deliver(driver.Encoded{Data: []byte("{"), Codec: driver.JSON})
			})},
			"no message arrived within 250ms; what was reported last: decode a message: unexpected end of JSON input",
		},
		{
			"a message is the sender's again when Send returns",
			"it is looked at only after that",
			faulty.Driver{OnSend: func(next driver.Send) driver.Send {
				return func(ctx context.Context, v any) error {
					if celsius(v) == 0 {
						return next(ctx, v)
					}
					time.AfterFunc(time.Millisecond, func() {
						_ = next(context.Background(), &reading{Celsius: peek(v.(*reading))})
					})
					return nil
				}
			}},
			"[&{Celsius:2}], not the 1 that were sent, [&{Celsius:1}]",
		},
		{
			"every subscription of a topic receives it",
			"only the first one does",
			func() faulty.Driver {
				var n atomic.Int32
				return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
					if n.Add(1) == 1 {
						return next
					}
					return func(driver.Sink) (func() error, error) { return func() error { return nil }, nil }
				}}
			}(),
			"no message arrived within 250ms",
		},
		{
			"every subscription of a topic receives it",
			"they share its messages",
			func() faulty.Driver {
				var n atomic.Int32
				var sinks []driver.Sink
				return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
					return func(s driver.Sink) (func() error, error) {
						if sinks = append(sinks, s); len(sinks) > 1 {
							return func() error { return nil }, nil
						}
						return faulty.Deliver(func(_ driver.Sink, m driver.Message) {
							sinks[int(n.Add(1))%len(sinks)].Deliver(m)
						})(next)(s)
					}
				}}
			}(),
			"not the 20 that were sent",
		},
		{
			"every subscription of a topic receives it",
			"the transport loses the topic and says so",
			faulty.Driver{OnReceive: faulty.Deliver(func(s driver.Sink, _ driver.Message) { s.Fail(errFault) })},
			"no message arrived within 250ms; what was reported last: fault",
		},
		{
			"a subscription receives its own topic only",
			"it receives whatever arrives",
			faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error {
				ep.Name = "greenhouse/temperature"
				return nil
			}},
			"received 2 messages, [&{Celsius:1} &{Celsius:2}], not the 1 that were sent",
		},
		{
			"a subscription receives its own topic only",
			"it receives whatever has a name that begins with that of its topic",
			func() faulty.Driver {
				var name string // of what is declared
				sinks := map[string]driver.Sink{}
				return faulty.Driver{
					OnDeclare: func(ep *driver.Endpoint) error {
						name = ep.Name
						return nil
					},
					OnReceive: func(next driver.Receive) driver.Receive {
						topic := name
						return func(s driver.Sink) (func() error, error) {
							sinks[topic] = s
							return faulty.Deliver(func(_ driver.Sink, m driver.Message) {
								for topic, s := range sinks {
									if strings.HasPrefix(m.Name(), topic) {
										s.Deliver(m)
									}
								}
							})(next)(s)
						}
					},
				}
			}(),
			"received 2 messages, [&{Celsius:1} &{Celsius:2}], not the 1 that were sent",
		},
		{
			"a subscription receives its own topic only",
			"what the driver calls it is not its name",
			faulty.Driver{OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
				s.Deliver(renamed{m, strings.TrimSuffix(m.Name(), "2")})
			})},
			`what was sent to "greenhouse/temperature2" arrived under the name "greenhouse/temperature"`,
		},
		{
			"subscriptions start and stop all at once",
			"one waits for another to stop",
			func() faulty.Driver {
				one := room(1)
				return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
					return func(s driver.Sink) (func() error, error) {
						one() // and leaves it to nobody
						return next(s)
					}
				}}
			}(),
			"one of several subscriptions did not return within 250ms",
		},
		{
			"subscriptions start and stop all at once",
			"only one can start",
			func() faulty.Driver {
				var started atomic.Bool
				return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
					return func(s driver.Sink) (func() error, error) {
						if started.Swap(true) {
							return nil, errFault
						}
						return next(s)
					}
				}}
			}(),
			"start and stop receiving: fault",
		},
		{
			"subscriptions start and stop all at once",
			"only one can stop",
			func() faulty.Driver {
				var stopped atomic.Bool
				return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
					return func(s driver.Sink) (func() error, error) {
						stop, err := next(s)
						return func() error {
							if stopped.Swap(true) {
								return errFault
							}
							return stop()
						}, err
					}
				}}
			}(),
			"start and stop receiving: fault",
		},
		{
			"a sink is called by one goroutine at a time",
			"every message is delivered on its own goroutine",
			func() faulty.Driver {
				var n atomic.Int64
				return faulty.Driver{OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
					var v reading
					_ = m.Decode(&v) // which it cannot leave for later
					data, _ := driver.JSON.Marshal(&v)
					// They seldom meet if none of them takes its time.
					time.AfterFunc(time.Duration(n.Add(1))*time.Microsecond, func() {
						s.Deliver(driver.Encoded{Data: data, Codec: driver.JSON})
					})
				})}
			}(),
			"while another call of it was running",
		},
		{
			"nothing arrives once stop has returned, or is still arriving",
			"stop waits for a message being delivered, and stops nothing",
			func() faulty.Driver {
				one := room(1)
				inTurn := faulty.Deliver(func(s driver.Sink, m driver.Message) {
					defer one()()
					s.Deliver(m)
				})
				return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
					return func(s driver.Sink) (func() error, error) {
						_, err := inTurn(next)(s)
						return func() error { one()(); return nil }, err
					}
				}}
			}(),
			"the sink was called after stop had returned",
		},
		{
			"nothing arrives once stop has returned, or is still arriving",
			"nothing arrives before that either",
			faulty.Driver{OnSend: func(next driver.Send) driver.Send {
				return func(ctx context.Context, v any) error {
					if celsius(v) == 0 {
						return next(ctx, v)
					}
					time.Sleep(time.Millisecond)
					return nil
				}
			}},
			"no message arrived within 250ms",
		},
		{
			"nothing arrives once stop has returned, or is still arriving",
			"stop does not wait for a message being delivered",
			faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
				return func(s driver.Sink) (func() error, error) {
					stop, err := next(s)
					return func() error {
						go func() { _ = stop() }()
						return nil
					}, err
				}
			}},
			"stop returned while a message was being delivered",
		},
		{
			"nothing arrives once stop has returned, or is still arriving",
			"what it has queued does, one after the other",
			faulty.Driver{
				OnReceive: func(next driver.Receive) driver.Receive {
					return func(s driver.Sink) (func() error, error) {
						one := room(1)
						queue := make(chan driver.Message, 100)
						go func() {
							for m := range queue {
								leave := one()
								s.Deliver(m)
								leave()
							}
						}()
						stop, err := faulty.Deliver(func(_ driver.Sink, m driver.Message) {
							var v reading
							_ = m.Decode(&v)
							data, _ := driver.JSON.Marshal(&v)
							select {
							case queue <- driver.Encoded{Topic: m.Name(), Data: data, Codec: driver.JSON}:
							default: // it has no room for more
							}
						})(next)(s)
						return func() error {
							defer close(queue)
							defer one()()
							return stop()
						}, err
					}
				},
				OnSend: func(next driver.Send) driver.Send {
					return func(ctx context.Context, v any) error {
						time.Sleep(10 * time.Microsecond) // or no time passes for the queue
						return next(ctx, v)
					}
				},
			},
			"the sink was called after stop had returned",
		},
		{
			"nothing arrives once stop has returned, or is still arriving",
			"nothing ever does after that, although somebody receives again",
			faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
				var before atomic.Bool
				return func(s driver.Sink) (func() error, error) {
					if before.Swap(true) {
						return func() error { return nil }, nil
					}
					return next(s)
				}
			}},
			"no message arrived within 250ms",
		},
		{
			"a late subscriber hears nothing old",
			"the topic is quietly taken for one that is retained",
			faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error {
				ep.Retained = true
				return nil
			}},
			"received 1 messages from before it subscribed",
		},
		{
			"a late subscriber hears nothing old",
			"it does, once there is a new one",
			func() faulty.Driver {
				var subscribed atomic.Bool
				return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
					return func(s driver.Sink) (func() error, error) {
						var once sync.Once
						late := subscribed.Swap(true)
						return faulty.Deliver(func(s driver.Sink, m driver.Message) {
							once.Do(func() {
								if late {
									s.Deliver(driver.Encoded{Data: []byte(`{"Celsius":20}`), Codec: driver.JSON})
								}
							})
							s.Deliver(m)
						})(next)(s)
					}
				}}
			}(),
			"received 1 messages from before it subscribed",
		},
		{
			"the last message arrives however seldom the reader looks",
			"the last message is left out",
			faulty.Driver{OnSend: func(next driver.Send) driver.Send {
				return func(ctx context.Context, v any) error {
					if celsius(v) == messages {
						return nil
					}
					return next(ctx, v)
				}
			}},
			"the subscriber has &{Celsius:19}, not &{Celsius:20}, which was sent last",
		},
		{
			"the last message arrives however seldom the reader looks",
			"nothing but the first one arrives",
			faulty.Driver{OnSend: func(next driver.Send) driver.Send {
				return func(ctx context.Context, v any) error {
					if celsius(v) > 0 {
						return nil
					}
					return next(ctx, v)
				}
			}},
			"the subscriber has received nothing, and &{Celsius:20} was sent last",
		},
		{
			"what Send has taken arrives although the driver closes",
			"it closes before it has sent it",
			func() faulty.Driver {
				later, onClose := untilClosed()
				return faulty.Driver{
					OnSend: func(next driver.Send) driver.Send {
						return func(_ context.Context, v any) error {
							m := *v.(*reading)
							later(func() { _ = next(context.Background(), &m) })
							return nil // which is too early
						}
					},
					OnClose: onClose,
				}
			}(),
			"received 0 messages",
		},
		{
			"a message that is given up before it leaves does not arrive",
			"it takes no notice of its context",
			faulty.Driver{OnSend: func(next driver.Send) driver.Send {
				return func(ctx context.Context, v any) error { return next(context.WithoutCancel(ctx), v) }
			}},
			"Send was given up before anything left, and returned <nil>, which does not wrap driver.ErrNotSent",
		},
		{
			"a message that is given up before it leaves does not arrive",
			"it takes notice when it feels like it",
			faulty.Driver{OnSend: func(next driver.Send) driver.Send {
				return func(ctx context.Context, v any) error {
					turn := make(chan struct{}, 1)
					select {
					case turn <- struct{}{}:
						return next(context.WithoutCancel(ctx), v)
					case <-ctx.Done():
						return fmt.Errorf("%w: %w", driver.ErrNotSent, ctx.Err())
					}
				}
			}},
			"Send was given up before anything left, and returned <nil>, which does not wrap driver.ErrNotSent",
		},
		{
			"a message that is given up before it leaves does not arrive",
			"it sends it all the same",
			faulty.Driver{OnSend: allTheSame},
			"20 messages arrived that had been given up before they left",
		},
		{
			"a message that is given up before it leaves does not arrive",
			"nothing is sent any more after that",
			faulty.Driver{OnSend: jams},
			"send: not sent: it is held up",
		},
		{
			"what is sent or called while a message is delivered ends with its context",
			"a send waits for what is being delivered, whatever its context says",
			func() faulty.Driver {
				one := room(1)
				return faulty.Driver{
					OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
						defer one()()
						s.Deliver(m)
					}),
					OnSend: func(next driver.Send) driver.Send {
						return func(ctx context.Context, v any) error {
							one()()
							return next(ctx, v)
						}
					},
				}
			}(),
			"Send did not return within 250ms",
		},
		{
			"what is sent or called while a message is delivered ends with its context",
			"a call does, on a driver that has a goroutine of its own deliver",
			func() faulty.Driver {
				one := room(1)
				return faulty.Driver{
					OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
						var v reading
						_ = m.Decode(&v)
						data, _ := driver.JSON.Marshal(&v)
						go func() {
							defer one()()
							s.Deliver(driver.Encoded{Data: data, Codec: driver.JSON})
						}()
					}),
					OnCall: func(next driver.Call) driver.Call {
						return func(ctx context.Context, req any) (driver.Message, error) {
							one()()
							return next(ctx, req)
						}
					},
				}
			}(),
			"what the sink sends and calls did not return within 250ms",
		},
		{
			"what is sent or called while a message is delivered ends with its context",
			"no message is delivered while it could be",
			faulty.Driver{OnSend: func(next driver.Send) driver.Send {
				return func(ctx context.Context, v any) error {
					if celsius(v) > 0 {
						return nil
					}
					return next(ctx, v)
				}
			}},
			"no message arrived within 250ms",
		},
		{
			"what is sent or called while a message is delivered ends with its context",
			"nothing is delivered any more after that",
			func() faulty.Driver {
				var delivering, broken atomic.Bool
				return faulty.Driver{
					OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
						if broken.Load() {
							return
						}
						delivering.Store(true)
						defer delivering.Store(false)
						s.Deliver(m)
					}),
					OnSend: func(next driver.Send) driver.Send {
						return func(ctx context.Context, v any) error {
							broken.CompareAndSwap(false, delivering.Load())
							return next(ctx, v)
						}
					},
				}
			}(),
			"not the 20 that were sent",
		},
		{
			"a pattern receives the topics it matches, under their names",
			"a message arrives under the name of the pattern",
			faulty.Driver{OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
				s.Deliver(renamed{m, "{where}/temperature"})
			})},
			`arrived under the name "{where}/temperature"`,
		},
		{
			"a pattern receives the topics it matches, under their names",
			"a broker sends a message for each subscription, and whoever reads by the pattern gets both",
			twice("{where}/temperature"),
			"received 40 messages",
		},
		{
			"a pattern receives the topics it matches, under their names",
			"a broker sends a message for each subscription, and whoever reads by the name gets both",
			twice("greenhouse/temperature"),
			"received 40 messages",
		},
		{
			"messages arrive in the order they were sent",
			"nothing can be declared",
			faulty.Driver{OnDeclare: func(*driver.Endpoint) error { return errFault }},
			"declare a publisher: fault",
		},
		{
			"messages arrive in the order they were sent",
			"only one thing can be declared",
			onlyOne(errFault),
			"declare a subscriber: fault",
		},
		{
			"messages arrive in the order they were sent",
			"it can publish, and not subscribe",
			onlyOne(errors.ErrUnsupported),
			"declare a subscriber, as each of the two programs has to for whatever the suite describes: unsupported operation",
		},
		{
			"messages arrive in the order they were sent",
			"one of the programs cannot close",
			faulty.Driver{OnClose: func(next func() error) error { return errors.Join(next(), errFault) }},
			"close the program that sends and calls: fault",
		},
		{
			"messages arrive in the order they were sent",
			"it does not close",
			faulty.Driver{OnClose: func(func() error) error {
				time.Sleep(forever)
				return nil
			}},
			"Close did not return within 250ms",
		},
		{
			"messages arrive in the order they were sent",
			"it leaves something running",
			faulty.Driver{OnOpen: func(ctx context.Context, next func(context.Context) error) error {
				go linger()
				return next(ctx)
			}},
			"drivertest.linger",
		},
	}
}
