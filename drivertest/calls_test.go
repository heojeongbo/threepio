package drivertest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/internal/faulty"
	"github.com/heojeongbo/threepio/memory"
)

// plain is a context that does not say what else it is, so [driver.Leaving] cannot tell.
type plain struct{ context.Context }

func (plain) Value(any) any { return nil }

// fleeting is a request whose bytes are used for another one after a while.
type fleeting struct {
	driver.Message
	came time.Time
}

func (m fleeting) Decode(v any) error {
	if time.Since(m.came) > 0 {
		return nil
	}
	return m.Message.Decode(v)
}

// percent is peek for a request.
//
//go:norace
func percent(r *request) int { return r.Percent }

// again returns a driver that has a request be handled once more if is says so.
func again(is func() bool) faulty.Driver {
	return faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
		if is() {
			h.Handle(ctx, copyOf(m), func(context.Context, any, error) error { return nil })
		}
		h.Handle(ctx, m, answer)
	})}
}

func always() bool { return true }

// unserved returns a driver on which a call to the second of two procedures is what f makes of it.
func unserved(f func(next driver.Call) driver.Call) faulty.Driver {
	return about(func(ep driver.Endpoint) bool { return strings.HasSuffix(ep.Name, "2") }, faulty.Driver{OnCall: f})
}

// neverAnswers returns a driver on which request i gets lost.
func neverAnswers(i int) faulty.Driver {
	return faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
		if req.Percent == i {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		return next(ctx, req)
	})}
}

// overhear returns a driver on which whoever subscribes to what is reports receives the answers too.
func overhear(is func(ep driver.Endpoint) bool) faulty.Driver {
	var sinks []driver.Sink
	f := about(is, faulty.Driver{OnReceive: into(func(s driver.Sink) driver.Sink {
		sinks = append(sinks, s)
		return s
	})})
	f.OnCall = calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
		m, err := next(ctx, req)
		if err == nil {
			for _, s := range sinks {
				s.Deliver(m)
			}
		}
		return m, err
	})
	return f
}

// byNumber returns a driver that tells the answers apart by nothing but the numbers of their calls. count
// returns what counts the calls of one caller.
func byNumber(count func() func() int) faulty.Driver {
	var mu sync.Mutex
	waiting := map[int][]chan got{}
	return faulty.Driver{OnCall: func(next driver.Call) driver.Call {
		number := count()
		return func(ctx context.Context, req any) (driver.Message, error) {
			mine, r := make(chan got, 1), *req.(*request)
			mu.Lock()
			n := number()
			waiting[n] = append(waiting[n], mine)
			mu.Unlock()
			go func() {
				m, err := next(context.WithoutCancel(ctx), &r)
				mu.Lock()
				defer mu.Unlock()
				if len(waiting[n]) > 0 {
					waiting[n][0] <- got{m, err}
					waiting[n] = waiting[n][1:]
				}
			}()
			select {
			case g := <-mine:
				return g.m, g.err
			case <-ctx.Done():
				mu.Lock()
				defer mu.Unlock()
				waiting[n] = slices.DeleteFunc(waiting[n], func(c chan got) bool { return c == mine })
				return nil, ctx.Err()
			}
		}
	}}
}

// servers are programs that serve a procedure together, where one of [memory] alone can. Each does so under
// a name of its own, and a caller asks one after the other.
type servers struct {
	stays bool // one that has closed is asked all the same
	apart bool // none asks itself

	mu      sync.Mutex
	serving map[string][]int // which of them do, by the name of the procedure
	turn    int
}

// pair is for [Suite.Pair].
func (s *servers) pair(testing.TB) (a, b driver.Driver) {
	n := memory.NewNetwork(codec)
	s.serving = map[string][]int{}
	return sharing{faulty.Driver{}.On(n.Driver()), s, 0}, sharing{faulty.Driver{}.On(n.Driver()), s, 1}
}

// whose returns which one a request of me is for.
func (s *servers) whose(procedure string, me int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	among := slices.Clone(s.serving[procedure])
	if s.apart {
		among = slices.DeleteFunc(among, func(i int) bool { return i == me })
	}
	if len(among) == 0 {
		return 1 - me // and hears that nobody does
	}
	s.turn++
	return among[s.turn%len(among)]
}

type sharing struct {
	faulty.Driver
	*servers
	me int
}

func (d sharing) DeclareServer(ep driver.Endpoint, h driver.Handler) error {
	name := ep.Name
	d.serving[name] = append(d.serving[name], d.me)
	ep.Name += fmt.Sprint("@", d.me)
	return d.Driver.DeclareServer(ep, faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
		req := m.(driver.Encoded)
		req.Topic = name
		h.Handle(ctx, req, answer)
	})(h))
}

func (d sharing) DeclareCaller(ep driver.Endpoint) (driver.Call, error) {
	var calls [2]driver.Call
	name := ep.Name
	for i := range calls {
		ep.Name = fmt.Sprint(name, "@", i)
		calls[i], _ = d.Driver.DeclareCaller(ep)
	}
	return func(ctx context.Context, req any) (driver.Message, error) {
		return calls[d.whose(name, d.me)](ctx, req)
	}, nil
}

func (d sharing) Close() error {
	d.mu.Lock()
	for name, among := range d.serving {
		if !d.stays {
			d.serving[name] = slices.DeleteFunc(among, func(i int) bool { return i == d.me })
		}
	}
	d.mu.Unlock()
	return d.Driver.Close()
}

// Where one of several programs answers a request, one can close.
func TestSuite_SeveralServe(t *testing.T) {
	x := require.New(t)
	const check = "one of two programs that serve a procedure answers, also when the other one has closed"
	skips(t, correct(), check)
	together := func(with *servers) suite {
		s := connectionless()
		s.Delete = nil
		s.Pair = with.pair
		return s
	}
	for _, with := range []*servers{{}, {apart: true}} {
		s := together(with)
		for _, c := range s.checks() {
			x.Empty(try(t, s, c.name).failure, "%+v: %s", with, c.name)
		}
	}
	x.Equal("two programs serve a procedure, and one of them handled a request 2 times",
		failure(t, together(&servers{}).with(again(always)), check))
	x.Equal("a call, once one of two programs that serve the procedure has closed,: not sent: nobody serves it",
		failure(t, together(&servers{stays: true}), check))
}

// wrongCalls are the faults that the checks in calls.go find.
func wrongCalls(l *line) []fault {
	whileHandling := func(deliver func(driver.Sink, driver.Message)) faulty.Driver {
		var handling atomic.Int32
		return faulty.Driver{
			OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
				handling.Add(1)
				defer handling.Add(-1)
				h.Handle(ctx, m, answer)
			}),
			OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
				if handling.Load() == 0 {
					s.Deliver(m)
					return
				}
				deliver(s, m)
			}),
		}
	}
	lost := func() bool { return l.connection() > 0 }
	perCaller := func() func() int { // since it has begun
		n := 0
		return func() int { n++; return n }
	}
	perConnection := func() func() int {
		n, on := 0, 0
		return func() int {
			if now := l.connection(); now != on {
				n, on = 0, now
			}
			n++
			return n
		}
	}
	atMost := func(n int) faulty.Driver {
		enter := room(n)
		return faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
			defer enter()()
			h.Handle(ctx, m, answer)
		})}
	}
	// unsaid has a request take a while until it is handled, and does not say when it leaves. The call that
	// is given up says what says returns.
	unsaid := func(says func(err error) error) faulty.Driver {
		return faulty.Driver{
			OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
				m, err := next(plain{ctx}, req)
				if err != nil && !errors.Is(err, driver.ErrNotSent) {
					err = says(err)
				}
				return m, err
			}),
			OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
				time.Sleep(aWhile)
				h.Handle(ctx, m, answer)
			}),
		}
	}
	return []fault{
		{
			"every call gets the answer to its own request",
			"one with nothing set is no bytes, and gets lost",
			neverAnswers(0),
			"request 1 was answered, and none that has nothing set was within 250ms: context deadline exceeded",
		},
		{
			"so does every call of two programs that call at once",
			"answers are told apart by a number, and each caller counts for itself",
			byNumber(perCaller),
			"got &{Percent:",
		},
		{
			"so does every call of two programs that call at once",
			"one request gets lost",
			neverAnswers(11),
			"a call of the other program: context deadline exceeded",
		},
		{
			"two procedures that are called at once each give their own answers",
			"answers are told apart by a number, and each caller counts for itself",
			byNumber(perCaller),
			" procedure got &{Percent:",
		},
		{
			"two procedures that are called at once each give their own answers",
			"there are as many goroutines that handle requests as somebody once thought enough",
			atMost(32),
			"32 of 40 requests have reached a handler within 250ms",
		},
		{
			"nor do a hundred of them",
			"there are as many goroutines that handle requests as somebody once thought enough",
			atMost(32),
			"32 of 100 requests have reached a handler within 250ms",
		},
		{
			"each request is handled once",
			"it comes twice",
			again(always),
			"a request was made once, and handled 2 times",
		},
		{
			"each request is handled once",
			"the driver asks for requests again when the connection is back, and so does its client library",
			again(lost),
			"a request was made once, and handled 2 times after the connection had been lost once",
		},
		{
			"each request is handled once",
			"whoever asks for the same thing gets the same answer, and nobody handles it",
			func() faulty.Driver {
				var known sync.Map
				return faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
					if m, ok := known.Load(*req); ok {
						return m.(driver.Message), nil
					}
					m, err := next(ctx, req)
					if err == nil && req.Percent > 0 {
						known.Store(*req, m)
					}
					return m, err
				})}
			}(),
			"the same request was made 4 times, and handled 1 times",
		},
		{
			"and handles each request once",
			"it asks for them as it starts, and again when there is a connection",
			again(lost),
			"a request was made once, and handled 2 times by a program that had started without a connection",
		},
		{
			"a request whose answer takes long is not sent again",
			"it is, after 50 milliseconds",
			faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
				once := time.AfterFunc(50*time.Millisecond, func() { _, _ = next(context.WithoutCancel(ctx), req) })
				defer once.Stop()
				return next(ctx, req)
			})},
			"was made once, and handled 2 times",
		},
		{
			"neither does one whose time is up",
			"it does",
			faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
				m, err := next(ctx, req)
				if err != nil {
					err = driver.NotSent(err)
				}
				return m, err
			})},
			`the deadline of the call has passed: it returned "not sent: context deadline exceeded", which is not the error`,
		},
		{
			"neither does one whose time is up",
			"it has a limit of its own, whatever that of the call is",
			faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
				ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 100*time.Millisecond)
				defer cancel()
				return next(ctx, req)
			})},
			"a call had 5ms, and returned 95ms after that",
		},
		{
			"neither does one whose time is up",
			"the request gets lost",
			neverAnswers(1),
			"the request did not reach the handler within 80ms",
		},
		{
			"one that is given up at any moment is handled, or was not sent, and not both",
			"whoever gives it up while it is handled hears that it was not sent",
			faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
				m, err := next(ctx, req)
				if time.Sleep(aWhile); ctx.Err() != nil {
					return nil, driver.NotSent(ctx.Err())
				}
				return m, err
			})},
			`a call was given up and said "not sent: context canceled", and its request was handled`,
		},
		{
			"one that cannot be given up any more once it has left returns the answer",
			"it does not say when it leaves",
			unsaid(func(err error) error { return err }),
			"so the driver does not say with driver.Leaving that a request leaves",
		},
		{
			"given up at any moment, such a call returns the answer, or was not sent",
			"it does not say when it leaves",
			unsaid(func(err error) error { return err }),
			"the call returned context canceled, which is neither an answer nor wraps driver.ErrNotSent",
		},
		{
			"given up at any moment, such a call returns the answer, or was not sent",
			"it says that one has not left which has",
			unsaid(driver.NotSent),
			`the call said "not sent: context canceled", and its request was handled`,
		},
		{
			"a call that is given up, or whose connection is lost, was not refused",
			"it says that it was if the caller has gone",
			faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
				m, err := next(ctx, req)
				if ctx.Err() != nil {
					err = driver.ErrRefused
				}
				return m, err
			})},
			`the caller gave up while the request was handled, and the call returned "refused": nobody has refused it`,
		},
		{
			"a call that is given up, or whose connection is lost, was not refused",
			"it says that it was if the connection is lost",
			faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
				on := l.connection()
				ctx, cancel := context.WithCancel(ctx)
				l.onLost(cancel)
				m, err := next(ctx, req)
				if l.connection() != on {
					err = driver.ErrRefused
				}
				return m, err
			})},
			`the connection was lost while the request was handled, and the call returned "refused": nobody has refused it`,
		},
		{
			"a request is the caller's again when Call returns",
			"it is encoded when its turn comes, whatever has become of the call",
			faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
				came := make(chan got, 1)
				time.AfterFunc(aWhile, func() {
					m, err := next(context.WithoutCancel(ctx), &request{Percent: percent(req)})
					came <- got{m, err}
				})
				select {
				case g := <-came:
					return g.m, g.err
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			})},
			"requests were handled that nobody made: the caller had changed them after Call had returned",
		},
		{
			"a request stays as it is until Handle returns",
			"its bytes are used for the next one",
			faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
				h.Handle(ctx, fleeting{m, time.Now()}, answer)
			})},
			"a request had become &{Percent:0} while it was handled",
		},
		{
			"a request stays as it is until Handle returns",
			"what arrives is none",
			faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, _ driver.Message, answer driver.Answer) {
				h.Handle(ctx, driver.Encoded{Data: []byte("{"), Codec: driver.JSON}, answer)
			})},
			"no call was answered within 250ms: refused: unexpected end of JSON input",
		},
		{
			"a handler can send and call",
			"nothing is sent until it has returned",
			func() faulty.Driver {
				var handling atomic.Int32
				return faulty.Driver{
					OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
						handling.Add(1)
						defer handling.Add(-1)
						h.Handle(ctx, m, answer)
					}),
					OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
						if handling.Load() > 0 {
							<-ctx.Done()
						}
						return next(ctx, m)
					}),
				}
			}(),
			"what a program sends and calls while it handles a request: not sent: context deadline exceeded",
		},
		{
			"a topic and a procedure of the same name are kept apart",
			"each request comes twice",
			again(always),
			"1 calls were made, and 2 requests handled, when nothing else had been sent",
		},
		{
			"an answer goes to nobody but the caller",
			"it is a message of the topic with the name of the procedure",
			overhear(func(ep driver.Endpoint) bool { return ep.Name == "greenhouse/valve/set" }),
			"3 calls were made, and who reads a topic with the name of the procedure received 6 messages more",
		},
		{
			"no request arrives once Close has returned",
			"what it has queued does",
			faulty.Driver{OnHandle: faulty.Handle(func(_ context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
				late := copyOf(m)
				time.AfterFunc(6*time.Millisecond, func() { h.Handle(context.Background(), late, answer) })
			})},
			"requests were handed over after that",
		},
		{
			"an answer from before the connection was lost is not that of a later call",
			"answers are told apart by a number, and each connection counts anew",
			byNumber(perConnection),
			"a call, while answers to those from before the connection was lost were on their way, got &{Percent:",
		},
		{
			"every call gets the answer to its own request",
			"every call gets the same answer",
			faulty.Driver{OnCall: func(next driver.Call) driver.Call {
				return func(ctx context.Context, _ any) (driver.Message, error) { return next(ctx, &request{Percent: 1}) }
			}},
			"call 1 got &{Percent:2}, not &{Percent:4}",
		},
		{
			"every call gets the answer to its own request",
			"it reads the next answer into the bytes of the last one",
			func() faulty.Driver {
				var buffer reused
				return faulty.Driver{OnCall: func(next driver.Call) driver.Call {
					return func(ctx context.Context, req any) (driver.Message, error) {
						m, err := next(ctx, req)
						if err == nil {
							buffer.Store(&m)
						}
						return &buffer, err
					}
				}}
			}(),
			", not &{Percent:",
		},
		{
			"every call gets the answer to its own request",
			"it returns something else for an answer",
			faulty.Driver{OnCall: func(next driver.Call) driver.Call {
				return func(context.Context, any) (driver.Message, error) {
					return driver.Encoded{Data: []byte("{"), Codec: driver.JSON}, nil
				}
			}},
			"decode the answer: unexpected end of JSON input",
		},
		{
			"every call gets the answer to its own request",
			"one of them fails",
			faulty.Driver{OnCall: func(next driver.Call) driver.Call {
				return func(ctx context.Context, req any) (driver.Message, error) {
					if req.(*request).Percent == 3 {
						return nil, errFault
					}
					return next(ctx, req)
				}
			}},
			"call: fault",
		},
		{
			"every call gets the answer to its own request",
			"no call is answered",
			faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, _ driver.Handler, _ driver.Message, answer driver.Answer) {
				_ = answer(ctx, nil, errFault)
			})},
			"no call was answered within 250ms: refused: fault",
		},
		{
			"every call gets the answer to its own request",
			"it says what is wrong after a while",
			saysOnce(2, errFault),
			"no call was answered within 250ms: fault",
		},
		{
			"every call gets the answer to its own request",
			"it says what is wrong and nothing after that",
			saysOnce(1, errFault),
			"no call was answered within 250ms: fault",
		},
		{
			"every call gets the answer to its own request",
			"the transport does not serve and says so",
			faulty.Driver{OnHandle: func(next driver.Handler) driver.Handler {
				next.Fail(errFault)
				return faulty.Handle(func(ctx context.Context, _ driver.Handler, _ driver.Message, answer driver.Answer) {
					_ = answer(ctx, nil, errFault)
				})(next)
			}},
			"no call was answered within 250ms: refused: fault; what was reported last: fault",
		},
		{
			"every call gets the answer to its own request",
			"the answers do not get out",
			faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, _ driver.Answer) {
				h.Handle(ctx, m, func(context.Context, any, error) error { return errFault })
			})},
			"no call was answered within 250ms: context deadline exceeded; what was reported last: answer: fault",
		},
		{
			"every call gets the answer to its own request",
			"the answers get out, and whoever gave them hears that they did not",
			faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
				h.Handle(ctx, m, func(ctx context.Context, res any, err error) error {
					return errors.Join(errFault, answer(ctx, res, err))
				})
			})},
			"every call was answered, and 20 times Answer said that the answer did not get out; what was reported last: answer: fault",
		},
		{
			"every call gets the answer to its own request",
			"a request cannot be decoded",
			faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, _ driver.Message, answer driver.Answer) {
				h.Handle(ctx, driver.Encoded{Data: []byte("{"), Codec: driver.JSON}, answer)
			})},
			"no call was answered within 250ms: refused: unexpected end of JSON input",
		},
		{
			"every call gets the answer to its own request",
			"a request arrives under what the transport calls it",
			faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
				h.Handle(ctx, renamed{m, "requests/greenhouse/valve/set"}, answer)
			})},
			`what was sent to "greenhouse/valve/set" arrived under the name "requests/greenhouse/valve/set"`,
		},
		{
			"a topic and a procedure of the same name are kept apart",
			"to the transport they are one, and whoever serves it takes every message for a request",
			func() faulty.Driver {
				var name string // of what is declared
				handlers := map[string]driver.Handler{}
				return faulty.Driver{
					OnDeclare: func(ep *driver.Endpoint) error {
						name = ep.Name
						return nil
					},
					OnHandle: func(next driver.Handler) driver.Handler {
						handlers[name] = next
						return next
					},
					OnSend: func(next driver.Send) driver.Send {
						topic := name
						return func(ctx context.Context, v any) error {
							if h := handlers[topic]; h != nil {
								data, _ := driver.JSON.Marshal(v)
								nobody := func(context.Context, any, error) error { return nil }
								h.Handle(ctx, driver.Encoded{Data: data, Codec: driver.JSON}, nobody)
							}
							return next(ctx, v)
						}
					},
				}
			}(),
			"1 calls were made, and 22 requests handled: messages of a topic with the name of the procedure were taken for requests",
		},
		{
			"a topic and a procedure of the same name are kept apart",
			"to the transport they are one, and whoever reads it gets every request",
			func() faulty.Driver {
				var name string // of what is declared
				sends := map[string]driver.Send{}
				return faulty.Driver{
					OnDeclare: func(ep *driver.Endpoint) error {
						name = ep.Name
						return nil
					},
					OnSend: func(next driver.Send) driver.Send {
						sends[name] = next
						return next
					},
					OnCall: func(next driver.Call) driver.Call {
						procedure := name
						return func(ctx context.Context, req any) (driver.Message, error) {
							if send := sends[procedure]; send != nil {
								_ = send(ctx, req)
							}
							return next(ctx, req)
						}
					},
				}
			}(),
			"a request was delivered as a message of a topic with the name of the procedure",
		},
		{
			"a call nobody answers ends",
			"it says it was answered",
			unserved(func(driver.Call) driver.Call {
				return func(context.Context, any) (driver.Message, error) { return driver.Encoded{}, nil }
			}),
			"it returned <nil>",
		},
		{
			"a call nobody answers ends",
			"it does not say why",
			unserved(func(next driver.Call) driver.Call {
				return func(ctx context.Context, req any) (driver.Message, error) {
					m, err := next(ctx, req)
					if errors.Is(err, driver.ErrNotSent) {
						<-ctx.Done()
						return nil, errFault
					}
					return m, err
				}
			}),
			"it returned fault, which wraps neither driver.ErrNotSent nor the error of its context",
		},
		{
			"a call nobody answers ends",
			"it does not say that it was not sent",
			unserved(func(next driver.Call) driver.Call {
				return func(ctx context.Context, req any) (driver.Message, error) {
					m, err := next(ctx, req)
					if errors.Is(err, driver.ErrUnserved) {
						return nil, driver.ErrUnserved
					}
					return m, err
				}
			}),
			"it returned nobody serves it, which wraps neither driver.ErrNotSent nor the error of its context",
		},
		{
			"a call nobody answers ends",
			"it says as little as if there were no connection",
			unserved(func(next driver.Call) driver.Call {
				return func(ctx context.Context, req any) (driver.Message, error) {
					m, err := next(ctx, req)
					if errors.Is(err, driver.ErrUnserved) {
						return nil, driver.NotSent(errFault)
					}
					return m, err
				}
			}),
			"it returned not sent: fault, which does not wrap driver.ErrUnserved as well",
		},
		{
			"a call nobody answers ends",
			"it is answered by whoever serves another procedure",
			faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error {
				ep.Name = strings.TrimSuffix(ep.Name, "2")
				return nil
			}},
			"it returned <nil>",
		},
		{
			"a call nobody answers ends",
			"it takes no notice of its context",
			unserved(func(driver.Call) driver.Call {
				return func(context.Context, any) (driver.Message, error) {
					time.Sleep(forever)
					return nil, errFault
				}
			}),
			"the call did not return within 250ms",
		},
		{
			"a call that is given up returns, and does not say it was not sent",
			"it says it was not sent",
			faulty.Driver{OnCall: func(next driver.Call) driver.Call {
				return func(ctx context.Context, req any) (driver.Message, error) {
					m, err := next(ctx, req)
					if err != nil {
						return nil, fmt.Errorf("%w: %w", driver.ErrNotSent, err)
					}
					return m, nil
				}
			}},
			"it returned not sent: context canceled",
		},
		{
			"a call that is given up returns, and does not say it was not sent",
			"it does not say that it was given up",
			faulty.Driver{OnCall: func(next driver.Call) driver.Call {
				return func(ctx context.Context, req any) (driver.Message, error) {
					m, err := next(ctx, req)
					if err != nil {
						return nil, errFault
					}
					return m, nil
				}
			}},
			"it returned fault, which is not the error of its context alone",
		},
		{
			"a call that is given up returns, and does not say it was not sent",
			"it says why the caller gave up, which is what another call came to",
			faulty.Driver{OnCall: func(next driver.Call) driver.Call {
				return func(ctx context.Context, req any) (driver.Message, error) {
					m, err := next(ctx, req)
					if err != nil {
						return nil, fmt.Errorf("%w: %w", err, context.Cause(ctx))
					}
					return m, nil
				}
			}},
			`it returned "context canceled: another request was not sent", in which is why it was given up`,
		},
		{
			"a call that is given up returns, and does not say it was not sent",
			"its answer goes to the next call",
			func() faulty.Driver {
				answers := sync.OnceValue(func() chan driver.Message { return make(chan driver.Message, 100) })
				return faulty.Driver{OnCall: func(next driver.Call) driver.Call {
					return func(ctx context.Context, req any) (driver.Message, error) {
						answered := answers()
						go func() {
							m, err := next(context.WithoutCancel(ctx), req)
							time.Sleep(time.Duration(req.(*request).Percent) * time.Microsecond) // the first one comes first
							if err == nil {
								answered <- m
							}
						}()
						select {
						case m := <-answered:
							return m, nil
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					}
				}}
			}(),
			"another call got &{Percent:2}, not &{Percent:4}",
		},
		{
			"a call that is given up returns, and does not say it was not sent",
			"no request arrives any more",
			func() faulty.Driver {
				return faulty.Driver{OnCall: func(next driver.Call) driver.Call {
					return func(ctx context.Context, req any) (driver.Message, error) {
						if req.(*request).Percent == 1 {
							<-ctx.Done()
							return nil, ctx.Err()
						}
						return next(ctx, req)
					}
				}}
			}(),
			"the request did not reach the handler within 250ms",
		},
		{
			"a call that is given up just as its answer arrives holds up nothing",
			"whoever has the answer waits until somebody takes it",
			func() faulty.Driver {
				closed := sync.OnceValue(func() chan struct{} { return make(chan struct{}) }) // in the test's bubble
				closes := sync.OnceFunc(func() { close(closed()) })
				return faulty.Driver{
					OnCall: func(next driver.Call) driver.Call {
						one := room(1)
						return func(ctx context.Context, req any) (driver.Message, error) {
							answer := make(chan driver.Message)
							go func() {
								m, _ := next(context.WithoutCancel(ctx), req)
								defer one()()
								time.Sleep(20 * time.Microsecond)
								select {
								case answer <- m:
								case <-closed(): // or it would wait for good
								}
							}()
							select {
							case m := <-answer:
								return m, nil
							case <-ctx.Done():
								return nil, ctx.Err()
							}
						}
					},
					OnClose: func(next func() error) error { closes(); return next() },
				}
			}(),
			"another call: context deadline exceeded",
		},
		{
			"a request nobody takes is not kept for later",
			"it is, by a queue in between",
			func() faulty.Driver {
				first := room(1) // nobody else gets past it
				return faulty.Driver{OnCall: func(next driver.Call) driver.Call {
					return func(ctx context.Context, req any) (driver.Message, error) {
						defer first()()
						for {
							m, err := next(ctx, req)
							if !errors.Is(err, driver.ErrNotSent) || ctx.Err() != nil {
								return m, err
							}
							time.Sleep(time.Millisecond)
						}
					}
				}}
			}(),
			"a request from before there was anybody to take it was handled",
		},
		{
			"a request that is given up before it leaves is not handled",
			"it does not say that it was not sent",
			faulty.Driver{OnCall: func(next driver.Call) driver.Call {
				return func(ctx context.Context, req any) (driver.Message, error) {
					if ctx.Err() != nil {
						return nil, ctx.Err()
					}
					return next(ctx, req)
				}
			}},
			"the call was given up before anything left, and returned context canceled, which does not wrap driver.ErrNotSent",
		},
		{
			"a request that is given up before it leaves is not handled",
			"it is",
			faulty.Driver{OnCall: func(next driver.Call) driver.Call {
				return func(ctx context.Context, req any) (driver.Message, error) {
					if ctx.Err() == nil {
						return next(ctx, req)
					}
					time.AfterFunc(time.Millisecond, func() { _, _ = next(context.WithoutCancel(ctx), req) })
					return nil, driver.ErrNotSent
				}
			}},
			"20 requests were handled that had been given up before they left",
		},
		{
			"a request that is given up before it leaves is not handled",
			"nothing is called any more after that",
			faulty.Driver{OnCall: func(next driver.Call) driver.Call {
				var gaveUp atomic.Bool
				return func(ctx context.Context, req any) (driver.Message, error) {
					if ctx.Err() != nil {
						gaveUp.Store(true)
					}
					if gaveUp.Load() {
						return nil, driver.NotSent(errors.New("it is held up"))
					}
					return next(ctx, req)
				}
			}},
			"another call: not sent: it is held up",
		},
		{
			"an answer that is given up before it leaves does not arrive",
			"it takes no notice of its context",
			faulty.Driver{OnHandle: answers(func(ctx context.Context, answer driver.Answer, res any, err error) error {
				return answer(context.WithoutCancel(ctx), res, err)
			})},
			"20 answers were given up before they left, and Answer did not say so",
		},
		{
			"an answer that is given up before it leaves does not arrive",
			"it sends it all the same",
			faulty.Driver{OnHandle: answers(func(ctx context.Context, answer driver.Answer, res any, err error) error {
				return cmp.Or(answer(context.WithoutCancel(ctx), res, err), ctx.Err())
			})},
			"20 answers arrived that had been given up before they left",
		},
		{
			"an answer that is given up before it leaves does not arrive",
			"it does not return",
			faulty.Driver{OnHandle: answers(func(ctx context.Context, answer driver.Answer, res any, err error) error {
				if ctx.Err() != nil {
					time.Sleep(forever)
				}
				return answer(ctx, res, err)
			})},
			"0 of 20 answers were given up, and returned within 250ms",
		},
		{
			"an answer that is given up before it leaves does not arrive",
			"no answer gets out any more after that",
			func() faulty.Driver {
				var gaveUp atomic.Bool
				return faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
					h.Handle(ctx, m, func(ctx context.Context, res any, err error) error {
						if ctx.Err() != nil {
							gaveUp.Store(true)
						}
						if gaveUp.Load() {
							return driver.ErrNotSent
						}
						return answer(ctx, res, err)
					})
				})}
			}(),
			"another call: context deadline exceeded",
		},
		{
			"what was answered arrives although the driver closes",
			"it closes before it has sent its answers",
			func() faulty.Driver {
				later, onClose := untilClosed()
				return faulty.Driver{
					OnHandle: answers(func(ctx context.Context, answer driver.Answer, res any, err error) error {
						later(func() { _ = answer(ctx, res, err) })
						return nil // which is too early
					}),
					OnClose: onClose,
				}
			}(),
			"a call that was answered before the driver closed: context deadline exceeded",
		},
		{
			"what was answered arrives although the driver closes",
			"it handles ten requests at a time",
			func() faulty.Driver {
				ten := room(10)
				return faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
					defer ten()()
					h.Handle(ctx, m, answer)
				})}
			}(),
			"10 of 20 requests reached the handler within 250ms",
		},
		{
			"what was answered arrives although the driver closes",
			"it does not take the answers",
			faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
				h.Handle(ctx, m, func(ctx context.Context, res any, err error) error {
					if res.(*response).Percent > 0 {
						time.Sleep(forever)
					}
					return answer(ctx, res, err)
				})
			})},
			"20 answers were not taken within 250ms",
		},
		{
			"an error from the handler is no answer",
			"the caller is told nothing of it",
			faulty.Driver{OnCall: func(next driver.Call) driver.Call {
				return func(ctx context.Context, req any) (driver.Message, error) {
					m, _ := next(ctx, req)
					return m, nil
				}
			}},
			"it returned <nil>",
		},
		{
			"an error from the handler is no answer",
			"the caller is given the error itself, which is about another request",
			faulty.Driver{OnCall: func(next driver.Call) driver.Call {
				return func(ctx context.Context, req any) (driver.Message, error) {
					m, err := next(ctx, req)
					if err != nil {
						return nil, fmt.Errorf("%w: %w", err, errAnother)
					}
					return m, nil
				}
			}},
			"it returned refused: another request was not sent: another request was not sent, which",
		},
		{
			"a slow handler holds up nothing else",
			"one request is handled at a time",
			func() faulty.Driver {
				one := room(1)
				return faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
					defer one()()
					h.Handle(ctx, m, answer)
				})}
			}(),
			"another call: context deadline exceeded",
		},
		{
			"a slow handler holds up nothing else",
			"a call gets the answer to another one",
			faulty.Driver{OnCall: func(next driver.Call) driver.Call {
				return func(ctx context.Context, req any) (driver.Message, error) {
					if req.(*request).Percent == 2 {
						req = &request{Percent: 3}
					}
					return next(ctx, req)
				}
			}},
			"another call got &{Percent:6}, not &{Percent:4}",
		},
		{
			"a slow handler holds up nothing else",
			"nothing is received while the handler runs",
			whileHandling(func(driver.Sink, driver.Message) {}),
			"no message arrived within 250ms",
		},
		{
			"a slow handler holds up nothing else",
			"a message is lost while the handler runs",
			whileHandling(func(s driver.Sink, m driver.Message) {
				var v reading
				if _ = m.Decode(&v); v.Celsius != 3 {
					s.Deliver(m)
				}
			}),
			"received 19 messages",
		},
		{
			"every call gets the answer to its own request",
			"nothing can be declared",
			faulty.Driver{OnDeclare: func(*driver.Endpoint) error { return errFault }},
			"declare a caller: fault",
		},
		{
			"every call gets the answer to its own request",
			"only one thing can be declared",
			onlyOne(errFault),
			"declare a server: fault",
		},
	}
}
