package drivertest

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/internal/faulty"
)

// wrongConnections are the faults that the checks in connection.go find.
func wrongConnections(l *line) []fault {
	const (
		told       = "if a program cannot send for want of a connection, whatever waits in it is told"
		saysSo     = "so does Answer, which ends with its context"
		gets       = "a handler that is told that the connection is back gets every request from then on"
		outlives   = "every subscription and every procedure outlives losing it again and again"
		stopped    = "who has stopped hears nothing any more, whatever becomes of the connection"
		itsContext = "without a connection, everything ends with its context"
	)
	hearing := func(f func(s driver.Sink) driver.Sink) faulty.Driver { return faulty.Driver{OnReceive: into(f)} }
	handling := func(f func(h driver.Handler) driver.Handler) faulty.Driver { return faulty.Driver{OnHandle: f} }
	notTold := hearing(func(s driver.Sink) driver.Sink { return quietSink{s} })
	// only has nothing arrive that is not for the nth subscription, or procedure, while is says so.
	only := func(nth int32, is func() bool) faulty.Driver {
		var subscriptions, procedures atomic.Int32
		return faulty.Driver{
			OnReceive: func(next driver.Receive) driver.Receive {
				mine := subscriptions.Add(1) == nth
				return faulty.Deliver(func(s driver.Sink, m driver.Message) {
					if mine || !is() {
						s.Deliver(m)
					}
				})(next)
			},
			OnHandle: func(next driver.Handler) driver.Handler {
				mine := procedures.Add(1) == nth
				return faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
					if mine || !is() {
						h.Handle(ctx, m, answer)
					}
				})(next)
			},
		}
	}
	lost := func() bool { return l.connection() > 0 }
	return []fault{
		{
			"what starts without one receives each message once",
			"it subscribes as it starts, and again when there is a connection",
			faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
				return func(s driver.Sink) (func() error, error) {
					twice := l.down()
					return faulty.Deliver(func(s driver.Sink, m driver.Message) {
						if twice {
							s.Deliver(m)
						}
						s.Deliver(m)
					})(next)(s)
				}
			}},
			"a subscription that started before there was a connection received the messages [1 1 2 2 ",
		},
		{
			told,
			"a sink is not",
			notTold,
			"But a subscription in it is not told so",
		},
		{
			told,
			"a handler is not",
			handling(func(h driver.Handler) driver.Handler { return quietHandler{h} }),
			"But the handler of a procedure in it is not told so",
		},
		{
			told,
			"a sink hears at once that all is well",
			hearing(func(s driver.Sink) driver.Sink {
				return sinkTold{s, func(err error) {
					s.Fail(err)
					time.AfterFunc(time.Millisecond, s.Recover)
				}}
			}),
			"or is told that all is well",
		},
		{
			told,
			"nor does it hear that the connection is back",
			hearing(func(s driver.Sink) driver.Sink { return forgetfulSink{s} }),
			"and there is one now. a subscription in one program has been told the first, and not the second within 250ms",
		},
		{
			"so it is before there has been one",
			"a sink is not told",
			notTold,
			`there has not been a connection yet, as one program knows: Send says "not sent: there is no connection". But a subscription in it`,
		},
		{
			"if a program is told that there is no connection, Send says so too",
			"it does not",
			faulty.Driver{OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
				if err := next(ctx, m); !l.down() {
					return err
				}
				return nil
			})},
			"one program has been told that there is no connection, and Send says nothing of a message that nobody gets",
		},
		{
			saysSo,
			"it says nothing",
			faulty.Driver{OnHandle: answers(func(ctx context.Context, answer driver.Answer, res any, err error) error {
				_ = answer(ctx, res, err)
				return nil
			})},
			"the handler had been told that there is no connection, and Answer said nothing of an answer that nobody got",
		},
		{
			saysSo,
			"it waits for a connection",
			faulty.Driver{OnHandle: answers(func(ctx context.Context, answer driver.Answer, res any, err error) error {
				l.wait()
				return answer(ctx, res, err)
			})},
			"there is no connection, and Answer has not returned 25ms after its context ended",
		},
		{
			gets,
			"it is never told",
			handling(func(h driver.Handler) driver.Handler { return forgetfulHandler{h} }),
			"the connection is back, and the handler of a procedure has not been told so within 250ms",
		},
		{
			gets,
			"it is told as soon as there is a connection, and before anybody else knows of the procedure",
			faulty.Driver{OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
				if !lost() || l.since() > 10*time.Millisecond {
					h.Handle(ctx, m, answer)
				}
			})},
			"and one that was made after that was handled 0 times: the call returned context deadline exceeded",
		},
		{
			"a sink hears of the connection between two messages, and not during one",
			"another goroutine tells it",
			hearing(func(s driver.Sink) driver.Sink {
				l.onLost(func() { go s.Fail(errFault) })
				return s
			}),
			"a message was being delivered, and the sink was called meanwhile, by another goroutine, with: Fail",
		},
		{
			outlives,
			"one subscription does",
			only(1, lost),
			"the second subscription of a topic, after the connection was lost: nothing arrives within 250ms",
		},
		{
			outlives,
			"one procedure does",
			faulty.Driver{OnHandle: only(1, lost).OnHandle},
			`the procedure "greenhouse/valve/set2", after the connection was lost: no call is answered within 250ms`,
		},
		{
			outlives,
			"they outlive it once",
			only(0, func() bool { return l.connection() > 1 }),
			"the first subscription of a topic, after it was lost for the second time: nothing arrives within 250ms",
		},
		{
			stopped,
			"everybody who has ever subscribed is told that the connection is back",
			hearing(func(s driver.Sink) driver.Sink { l.onBack(s.Recover); return s }),
			"a subscription was stopped before the connection was lost, and its sink heard after that: Recover",
		},
		{
			stopped,
			"there is nobody to tell that it has stopped, and so it goes on",
			faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
				return func(s driver.Sink) (func() error, error) {
					stop, err := next(s)
					return func() error {
						if l.down() {
							return nil
						}
						return stop()
					}, err
				}
			}},
			"a subscription was stopped while there was no connection, and its sink heard after that: ",
		},
		{
			"a message that is on its way as the connection is lost arrives, or was not sent, and not both",
			"it is said to be lost if the connection is by then",
			faulty.Driver{OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
				on, err := l.connection(), next(ctx, m)
				if time.Sleep(3 * time.Millisecond); l.connection() != on { // by when it has arrived
					return driver.ErrNotSent
				}
				return err
			})},
			`a message was sent as the connection was lost, whoever did that heard "not sent", and it arrived`,
		},
		{
			"a request that is on its way then is handled, or was not sent, and not both",
			"it is said to be lost if the connection is by then",
			faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
				on := l.connection()
				m, err := next(ctx, req)
				if time.Sleep(3 * time.Millisecond); l.connection() != on {
					return nil, driver.ErrNotSent
				}
				return m, err
			})},
			`a call was made as the connection was lost, whoever did that heard "not sent", and it arrived`,
		},
		{
			itsContext,
			"Open does not",
			faulty.Driver{OnOpen: func(ctx context.Context, next func(context.Context) error) error {
				l.wait()
				return next(ctx)
			}},
			"there is no connection, and Open returned 95ms after its context had ended",
		},
		{
			itsContext,
			"Send does not",
			faulty.Driver{OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
				l.wait()
				return next(ctx, m)
			})},
			"there is no connection, and Send returned 95ms after its context had ended",
		},
		{
			itsContext,
			"a call does not",
			faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
				l.wait()
				return next(ctx, req)
			})},
			"there is no connection, and a call returned 95ms after its context had ended",
		},
		{
			itsContext,
			"a request is said to leave, and waits for a connection",
			faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
				if err := driver.Leaving(ctx); err == nil && l.down() {
					<-ctx.Done()
				}
				return next(ctx, req)
			})},
			"there is no connection, and a call that is to go on once it has left returned 120ms after its context had ended",
		},
		{
			itsContext,
			"stop does not end",
			faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
				return func(s driver.Sink) (func() error, error) {
					stop, err := next(s)
					return func() error { l.wait(); return stop() }, err
				}
			}},
			"there is no connection, and stop returned 95ms after its context had ended",
		},
		{
			itsContext,
			"Close does not end",
			faulty.Driver{OnClose: func(next func() error) error { l.wait(); return next() }},
			"the driver has said that there is no connection, and Close returned 95ms after its context had ended",
		},
		{
			"a Send that is given up takes no other along",
			"whatever waits for the connection is given up then",
			func() faulty.Driver {
				var over atomic.Bool
				return faulty.Driver{OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
					for ; l.down() && !over.Load(); time.Sleep(time.Millisecond) {
						if ctx.Err() != nil {
							over.Store(true)
						}
					}
					return next(ctx, m)
				})}
			}(),
			"two Sends waited for the connection, and one was given up. The other, which nobody had given up, returned not sent",
		},
		{
			"a driver that was never opened closes",
			"it waits for what Open would have started",
			faulty.Driver{OnClose: func(func() error) error {
				time.Sleep(forever)
				return nil
			}},
			"Close did not return within 250ms",
		},
	}
}
