package drivertest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/internal/faulty"
	"github.com/heojeongbo/threepio/memory"
)

type reading struct{ Celsius int }

type request struct{ Percent int }

type response struct{ Percent int }

type suite = Suite[reading, request, response]

// correct describes a driver that passes every check.
func correct() suite {
	var latest *memory.Network
	return suite{
		Pair: func(testing.TB) (a, b driver.Driver) {
			latest = memory.NewNetwork(driver.JSON)
			return latest.Driver(), latest.Driver()
		},
		Topic:     driver.Endpoint{Name: "greenhouse/temperature"},
		Retained:  driver.Endpoint{Name: "greenhouse/door", Retained: true},
		Pattern:   driver.Endpoint{Name: "{where}/temperature"},
		Message:   func(i int) *reading { return &reading{Celsius: i} },
		Procedure: driver.Endpoint{Name: "greenhouse/valve/set"},
		Request:   func(i int) *request { return &request{Percent: i} },
		Response:  func(req *request) *response { return &response{Percent: req.Percent * 2} },
		Interrupt: func(testing.TB, driver.Driver, driver.Driver) (mend func()) { return latest.Interrupt() },
		Settle:    5 * time.Millisecond,
	}
}

// connectionless describes one without a connection to lose.
func connectionless() suite {
	s := correct()
	s.Interrupt = nil
	return s
}

// promises is what became of the promises that package driver makes to a driver. A check that
// does not keep them would blame one for relying on them.
type promises struct {
	mu     sync.Mutex
	broken []string
	closed int // drivers
}

func (p *promises) breaks(what string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.broken = append(p.broken, what)
}

// kept returns s on drivers that note in p what is not kept.
func (s Suite[M, Req, Res]) kept(p *promises) Suite[M, Req, Res] {
	pair := s.Pair
	s.Pair = func(t testing.TB) (driver.Driver, driver.Driver) {
		a, b := pair(t)
		return p.to(a), p.to(b)
	}
	return s
}

func (p *promises) to(d driver.Driver) driver.Driver {
	const declaring, opening, open, closed = 0, 1, 2, 3
	var phase, using atomic.Int32
	var handling sync.Map // since when, of each request that is not answered yet
	use := func(what string) (done func()) {
		if phase.Load() != open {
			p.breaks(what + " while the driver is not open")
		}
		using.Add(1)
		return func() { using.Add(-1) }
	}
	return faulty.Driver{
		OnDeclare: func(ep *driver.Endpoint) error {
			if phase.Load() != declaring {
				p.breaks("something is declared after Open")
			}
			if ep.Name == "" {
				p.breaks("something without a name is declared")
			}
			return nil
		},
		OnOpen: func(ctx context.Context, next func(context.Context) error) error {
			if !phase.CompareAndSwap(declaring, opening) {
				p.breaks("it is opened again")
			}
			if ctx.Err() != nil {
				p.breaks("it is opened with a context that has ended")
			}
			err := next(ctx)
			if err == nil {
				phase.Store(open)
			}
			return err
		},
		OnClose: func(next func() error) error {
			if phase.Swap(closed) == closed {
				p.breaks("it is closed again")
			}
			if using.Load() > 0 {
				p.breaks("it is closed while something is in progress")
			}
			handling.Range(func(since, _ any) bool {
				if time.Since(*since.(*time.Time)) > 0 { // one may still come in just now
					p.breaks("it is closed before a request is answered")
				}
				return true
			})
			p.mu.Lock()
			p.closed++
			p.mu.Unlock()
			return next()
		},
		OnSend: func(next driver.Send) driver.Send {
			return func(ctx context.Context, v any) error {
				defer use("something is sent")()
				return next(ctx, v)
			}
		},
		OnCall: func(next driver.Call) driver.Call {
			return func(ctx context.Context, req any) (driver.Message, error) {
				defer use("something is called")()
				return next(ctx, req)
			}
		},
		OnReceive: func(next driver.Receive) driver.Receive {
			var receiving atomic.Bool
			return func(s driver.Sink) (func() error, error) {
				if receiving.Swap(true) {
					p.breaks("a Receive is called before the last one has been stopped")
				}
				done := use("something is received")
				ends := func() { receiving.Store(false); done() }
				stop, err := next(s)
				if err != nil {
					ends()
					return nil, err
				}
				var stopped atomic.Bool
				return func() error {
					if stopped.Swap(true) {
						p.breaks("a subscription is stopped again")
					}
					defer ends()
					return stop()
				}, nil
			}
		},
		OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
			since := time.Now()
			handling.Store(&since, nil)
			var answers atomic.Int32
			h.Handle(ctx, m, func(ctx context.Context, res any, err error) error {
				defer handling.Delete(&since) // and not once Handle returns, which can take longer
				answers.Add(1)
				return answer(ctx, res, err)
			})
			if answers.Load() != 1 {
				p.breaks("a request is not answered once")
			}
		}),
	}.On(d)
}

// forever is longer than any check waits. See try for why it takes no time.
const forever = time.Hour

// room is space for n at once. Whoever finds none waits, and is seen to wait in a bubble of
// synctest, as it is not for a [sync.Mutex]. It goes on when nobody waits for it any more.
func room(n int) (enter func() (leave func())) {
	// It belongs to the bubble in which it is first used.
	taken := sync.OnceValue(func() chan struct{} { return make(chan struct{}, n) })
	return func() (leave func()) {
		select {
		case taken() <- struct{}{}:
			return func() { <-taken() }
		case <-time.After(forever):
			return func() {}
		}
	}
}

// queue is what a driver holds back while there is no connection, which it must
// not. It takes a while to notice, and what it sends until then is lost.
type queue struct {
	mu      sync.Mutex
	down    bool
	noticed time.Time
	held    []func()
}

// hold keeps send for when the connection is back, if there is none.
func (q *queue) hold(send func()) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.down && time.Now().After(q.noticed) {
		q.held = append(q.held, send)
	}
	return q.down
}

// interrupt is for [Suite.Interrupt].
func (q *queue) interrupt(testing.TB, driver.Driver, driver.Driver) (mend func()) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.down, q.noticed = true, time.Now().Add(3*time.Millisecond)
	return func() {
		q.mu.Lock()
		defer q.mu.Unlock()
		for _, send := range q.held {
			send()
		}
		q.down = false
	}
}

// with returns s, with both of its programs on a driver that has the fault.
func (s Suite[M, Req, Res]) with(fault faulty.Driver) Suite[M, Req, Res] {
	pair := s.Pair
	s.Pair = func(t testing.TB) (driver.Driver, driver.Driver) {
		a, b := pair(t)
		return fault.On(a), fault.On(b)
	}
	return s
}

type renamed struct {
	driver.Message
	name string
}

func (m renamed) Name() string { return m.name }

// forgetful is what a driver tells that never says that it works again.
type (
	forgetfulSink    struct{ driver.Sink }
	forgetfulHandler struct{ driver.Handler }
)

func (forgetfulSink) Recover()    {}
func (forgetfulHandler) Recover() {}

// latecomer is a sink that does not hear that it works, while it is silent, nor that it
// fails, while it is unwarned.
type latecomer struct {
	driver.Sink
	silent, unwarned atomic.Bool
}

func (s *latecomer) Fail(err error) {
	if !s.unwarned.Load() {
		s.Sink.Fail(err)
	}
}

func (s *latecomer) Recover() {
	if !s.silent.Load() {
		s.Sink.Recover()
	}
}

// quiet is what one tells that does not say that anything has failed.
type (
	quietSink    struct{ driver.Sink }
	quietHandler struct{ driver.Handler }
)

func (quietSink) Fail(error)    {}
func (quietHandler) Fail(error) {}

// reused is an answer whose bytes the driver has used for the next one.
type reused struct{ atomic.Pointer[driver.Message] }

func (r *reused) Name() string       { return "" }
func (r *reused) Decode(v any) error { return (*r.Load()).Decode(v) }

// jams sends until something is given up, and nothing after that.
func jams(next driver.Send) driver.Send {
	var gaveUp atomic.Bool
	return func(ctx context.Context, v any) error {
		if ctx.Err() != nil {
			gaveUp.Store(true)
		}
		if gaveUp.Load() {
			return driver.NotSent(errors.New("it is held up"))
		}
		return next(ctx, v)
	}
}

// allTheSame sends what has been given up before it left, and says that it has not.
func allTheSame(next driver.Send) driver.Send {
	return func(ctx context.Context, v any) error {
		err := next(context.WithoutCancel(ctx), v)
		if ctx.Err() != nil {
			return driver.ErrNotSent
		}
		return err
	}
}

// into returns an OnReceive that has the driver receive into what f makes of the
// sink.
func into(f func(s driver.Sink) driver.Sink) func(driver.Receive) driver.Receive {
	return func(next driver.Receive) driver.Receive {
		return func(s driver.Sink) (func() error, error) { return next(f(s)) }
	}
}

// answers returns an OnHandle that has f answer.
func answers(f func(ctx context.Context, answer driver.Answer, res any, err error) error) func(driver.Handler) driver.Handler {
	return faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
		h.Handle(ctx, m, func(ctx context.Context, res any, err error) error { return f(ctx, answer, res, err) })
	})
}

// untilClosed returns a function that has f run in a while, but not once the OnClose it
// comes with has been called.
func untilClosed() (later func(f func()), onClose func(next func() error) error) {
	one, closed := room(1), false
	later = func(f func()) {
		time.AfterFunc(10*time.Millisecond, func() {
			defer one()()
			if !closed {
				f()
			}
		})
	}
	return later, func(next func() error) error {
		leave := one()
		closed = true
		leave()
		return next()
	}
}

// onlyOne returns a driver on which one endpoint can be declared, and err comes of the next.
func onlyOne(err error) faulty.Driver {
	declared := false
	return faulty.Driver{OnDeclare: func(*driver.Endpoint) error {
		if declared {
			return err
		}
		declared = true
		return nil
	}}
}

// saysOnce returns a driver on which the nth call fails with err, and all others wait until
// they are given up.
func saysOnce(n int32, err error) faulty.Driver {
	var calls atomic.Int32
	return faulty.Driver{OnCall: func(driver.Call) driver.Call {
		return func(ctx context.Context, _ any) (driver.Message, error) {
			if calls.Add(1) == n {
				return nil, err
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
	}}
}

// observed is a message that tells when it has been decoded.
type observed struct {
	driver.Message
	decoded chan struct{}
}

func (m observed) Decode(v any) error {
	defer close(m.decoded)
	return m.Message.Decode(v)
}

// spy is a testing.TB that is told of a failure and does not fail.
type spy struct {
	testing.TB
	failure string
	skipped bool
	took    time.Duration
}

func (s *spy) Helper() {}

func (s *spy) Fatalf(format string, args ...any) {
	if s.failure == "" {
		s.failure = fmt.Sprintf(format, args...)
	}
	runtime.Goexit()
}

func (s *spy) Skipf(string, ...any) {
	s.skipped = true
	runtime.Goexit()
}

func passes[M, Req, Res any](t *testing.T, s Suite[M, Req, Res], check string) {
	t.Helper()
	spy := try(t, s, check)
	require.False(t, spy.skipped, "it is skipped")
	require.Empty(t, spy.failure)
}

func skips(t *testing.T, s suite, check string) {
	t.Helper()
	require.True(t, try(t, s, check).skipped, "there is no saying")
}

// failure returns what the check says against s.
func failure[M, Req, Res any](t *testing.T, s Suite[M, Req, Res], check string) string {
	t.Helper()
	s.Patience = 250 * time.Millisecond
	return try(t, s, check).failure
}

// try runs the check of that name, and returns what came of it.
//
// It does so in a bubble of synctest, where time passes only while everybody waits. So
// nothing comes too late because the machine is busy, and what a check waits for in vain
// takes no time.
func try[M, Req, Res any](t *testing.T, s Suite[M, Req, Res], name string) *spy {
	t.Helper()
	spy := &spy{}
	var made promises
	s = s.kept(&made)
	for _, c := range s.checks() {
		if c.name != name {
			continue
		}
		synctest.Test(t, func(t *testing.T) {
			spy.TB = t
			began := time.Now()
			done := make(chan struct{})
			go func() {
				defer close(done)
				s.try(spy, c)
			}()
			<-done
			spy.took = time.Since(began)
			time.Sleep(100 * forever) // until what a broken driver has left running has ended
		})
		if spy.failure == "" { // or the check has stopped wherever it was
			require.Empty(t, made.broken, name)
		}
		return spy
	}
	require.FailNow(t, "there is no such check", name)
	return nil
}

// inAWhile returns s on drivers that are correct, and on which a subscription is in place a
// while after it has started: the first after the first of these, the next after the next.
func inAWhile(s suite, takes ...time.Duration) suite {
	var n atomic.Int32
	return s.with(faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
		return func(s driver.Sink) (func() error, error) {
			var stop func() error
			started := make(chan struct{})
			asking := time.AfterFunc(takes[int(n.Add(1)-1)%len(takes)], func() {
				defer close(started)
				stop, _ = next(s)
			})
			return func() error {
				if asking.Stop() {
					return nil
				}
				<-started
				return stop()
			}, nil
		}
	}})
}

// slowly returns s on drivers that are correct, and on which what leaves arrives later: at
// the time that arrives returns, both since the check began.
func slowly(s suite, arrives func(left time.Duration) time.Duration) suite {
	var (
		began      time.Time
		mu         sync.Mutex
		last       time.Duration // when what has left last arrives
		connection atomic.Int64  // counts, and is odd while there is none
	)
	// leaves is called for each thing that does, and arrived waits until it is there. It
	// returns false if it is not, because the connection has been lost.
	leaves := func() (arrived func() bool) {
		mu.Lock()
		defer mu.Unlock()
		last = max(arrives(time.Since(began)), last+1) // nothing overtakes anything
		at, on := last, connection.Load()
		return func() bool {
			time.Sleep(at - time.Since(began))
			return connection.Load() == on
		}
	}

	slow := func(d driver.Driver) driver.Driver {
		way := room(20) // or whoever sends all the time leaves none of it for anything to arrive
		var underway sync.WaitGroup
		var declared driver.Endpoint
		return faulty.Driver{
			OnDeclare: func(ep *driver.Endpoint) error {
				declared = *ep
				return nil
			},
			OnSend: func(next driver.Send) driver.Send {
				retained := declared.Retained // so whoever has it sends it again
				return func(ctx context.Context, v any) error {
					leave := way()
					if err := ctx.Err(); err != nil || connection.Load()%2 == 1 && !retained {
						leave()
						return driver.NotSent(cmp.Or(err, errors.New("there is no connection")))
					}
					m, arrived := reflect.New(reflect.TypeOf(v).Elem()), leaves()
					m.Elem().Set(reflect.ValueOf(v).Elem()) // v is the sender's again
					underway.Go(func() {
						defer leave()
						if arrived() || retained {
							_ = next(context.Background(), m.Interface())
						}
					})
					return nil
				}
			},
			OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
				if leaves()() {
					h.Handle(ctx, m, answer)
				}
			}),
			OnCall: func(next driver.Call) driver.Call {
				return func(ctx context.Context, req any) (driver.Message, error) {
					m, err := next(ctx, req)
					if errors.Is(err, driver.ErrNotSent) {
						return nil, err
					}
					answered := make(chan bool, 1)
					arrived := leaves()
					go func() { answered <- arrived() }()
					select {
					case there := <-answered:
						if there {
							return m, err
						}
						<-ctx.Done()
					case <-ctx.Done():
					}
					return nil, ctx.Err()
				}
			},
			OnClose: func(next func() error) error {
				underway.Wait()
				return next()
			},
		}.On(d)
	}

	pair, interrupt := s.Pair, s.Interrupt
	s.Pair = func(t testing.TB) (driver.Driver, driver.Driver) {
		began, last = time.Now(), 0
		connection.Store(0)
		a, b := pair(t)
		return slow(a), slow(b)
	}
	s.Interrupt = func(t testing.TB, a, b driver.Driver) (mend func()) {
		connection.Add(1)
		mended := interrupt(t, a, b)
		return func() {
			mended()
			connection.Add(1)
		}
	}
	return s
}

func celsius(v any) int { return v.(*reading).Celsius }

// peek looks at what is somebody else's by now, which the race detector would notice as well.
//
//go:norace
func peek(r *reading) int { return r.Celsius }

func linger() { time.Sleep(forever) }

func TestSuite_PassesACorrectDriver(t *testing.T) {
	x := require.New(t)
	var made promises
	s := correct().kept(&made)
	s.Run(t)
	x.Empty(made.broken)
	x.Equal(2*len(s.checks()), made.closed, "it runs every check, and closes both programs of each")
}

// A transport with connections may have none yet when Open returns, nor when a lost one can be
// had again.
func TestSuite_PassesADriverThatConnectsLater(t *testing.T) {
	s := correct()
	pair, interrupt := s.Pair, s.Interrupt
	s.Interrupt = func(t testing.TB, a, b driver.Driver) (mend func()) {
		mended := interrupt(t, a, b)
		return func() { time.AfterFunc(3*time.Millisecond, mended) }
	}
	s.Pair = func(t testing.TB) (a, b driver.Driver) {
		a, b = pair(t)
		s.Interrupt(t, a, b)()
		return a, b
	}
	s.Run(t)
}

// A broker need not say that nobody takes a request, and then the driver cannot either.
func TestSuite_PassesADriverThatCannotSayThatNobodyIsThere(t *testing.T) {
	correct().with(faulty.Driver{OnCall: func(next driver.Call) driver.Call {
		return func(ctx context.Context, req any) (driver.Message, error) {
			m, err := next(ctx, req)
			if errors.Is(err, driver.ErrNotSent) && ctx.Err() == nil {
				<-ctx.Done()
				err = ctx.Err()
			}
			return m, err
		}
	}}).Run(t)
}

// A broker has to be asked for a topic, and one that is asked for later can come sooner.
func TestSuite_PassesADriverThatSubscribesLater(t *testing.T) {
	var made promises
	inAWhile(correct(), 12*time.Millisecond, 2*time.Millisecond).kept(&made).Run(t)
	require.Empty(t, made.broken)
}

// However slow a driver is, that is no fault. Settle is 5 milliseconds here.
func TestSuite_PassesASlowDriver(t *testing.T) {
	ways := map[string]func(left time.Duration) time.Duration{}
	for ms := range 21 {
		at := time.Duration(ms) * time.Millisecond
		ways[fmt.Sprintf("everything takes %v", at)] = func(left time.Duration) time.Duration { return left + at }
		ways[fmt.Sprintf("after %v nothing moves for 7ms", at)] = func(left time.Duration) time.Duration {
			if at <= left && left < at+7*time.Millisecond {
				return at + 7*time.Millisecond
			}
			return left
		}
	}
	for way, arrives := range ways {
		s := slowly(correct(), arrives)
		for _, c := range s.checks() {
			require.Empty(t, try(t, s, c.name).failure, "%s: %s", way, c.name)
		}
	}
}

// fault is something wrong with a driver, the check that finds it, and what that says.
type fault struct {
	check  string
	fault  string
	faulty faulty.Driver
	says   string
}

// faults returns all of them anew, since some remember what has happened.
func faults() []fault {
	errFault := errors.New("fault")
	mute := faulty.Driver{OnSend: func(driver.Send) driver.Send {
		return func(context.Context, any) error { return errFault }
	}}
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
	return []fault{
		{
			"messages arrive in the order they were sent",
			"nothing can be sent",
			mute,
			"nothing could be sent within 250ms: fault",
		},
		{
			"a late subscriber to a retained topic hears the last message",
			"nothing can be sent",
			mute,
			"send: fault",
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
			"the subscriber has <nil>, not &{Celsius:20}, which was sent last",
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
			faulty.Driver{OnCall: func(driver.Call) driver.Call {
				return func(context.Context, any) (driver.Message, error) { return driver.Encoded{}, nil }
			}},
			"it returned <nil>",
		},
		{
			"a call nobody answers ends",
			"it does not say why",
			faulty.Driver{OnCall: func(next driver.Call) driver.Call {
				return func(ctx context.Context, req any) (driver.Message, error) {
					m, err := next(ctx, req)
					if errors.Is(err, driver.ErrNotSent) {
						<-ctx.Done()
						return nil, errFault
					}
					return m, err
				}
			}},
			"it returned fault, which wraps neither driver.ErrNotSent nor the error of its context",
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
			faulty.Driver{OnCall: func(driver.Call) driver.Call {
				return func(context.Context, any) (driver.Message, error) {
					time.Sleep(forever)
					return nil, errFault
				}
			}},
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
			"it returned context canceled: another request was not sent, which is not the error of its context alone",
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
			"a late subscriber to a retained topic hears the last message",
			"the topic is quietly taken for one that is not retained",
			faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error {
				ep.Retained = false
				return nil
			}},
			"a late subscriber has <nil>, not &{Celsius:20}, which was sent before it subscribed",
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

func TestSuite_FailsAFaultyDriver(t *testing.T) {
	for _, c := range faults() {
		t.Run(c.check+"/"+c.fault, func(t *testing.T) {
			require.Contains(t, failure(t, correct().with(c.faulty), c.check), c.says)
		})
	}
}

// What is wrong shows as well if everything takes its time, as long as an answer does not
// take longer than Settle.
func TestSuite_FailsASlowFaultyDriver(t *testing.T) {
	for name, slow := range map[string]func() suite{
		"what is sent": func() suite {
			return slowly(correct(), func(left time.Duration) time.Duration { return left + 2*time.Millisecond })
		},
		"subscribing": func() suite { return inAWhile(correct(), 4*time.Millisecond, time.Millisecond) },
	} {
		for _, c := range faults() {
			t.Run(name+" takes its time/"+c.check+"/"+c.fault, func(t *testing.T) {
				require.NotEmpty(t, failure(t, slow().with(c.faulty), c.check))
			})
		}
	}
}

func TestSuite_Interrupt(t *testing.T) {
	const (
		reconnected = "a lost connection ends no subscription and delays no message"
		once        = "a request is handled once at most, and never late, whatever becomes of the connection"
	)
	t.Run("what goes over another connection is not late", func(t *testing.T) {
		s := correct()
		s.Interrupt = func(testing.TB, driver.Driver, driver.Driver) func() { return func() {} }
		passes(t, s, reconnected)
		passes(t, s, once)
	})
	t.Run("a subscription has to outlive it", func(t *testing.T) {
		x := require.New(t)
		skips(t, connectionless(), reconnected)
		passes(t, correct(), reconnected)

		// The sender takes a while to be connected again, and says so.
		var refusing atomic.Int32
		s := correct().with(faulty.Driver{OnSend: func(next driver.Send) driver.Send {
			return func(ctx context.Context, v any) error {
				if refusing.Add(-1) >= 0 {
					return driver.ErrNotSent
				}
				return next(ctx, v)
			}
		}})
		s.Interrupt = func(testing.TB, driver.Driver, driver.Driver) func() {
			refusing.Store(2*messages + 3)
			return func() {}
		}
		passes(t, s, reconnected)

		// The other side has forgotten who was subscribed.
		s = correct()
		var forgotten atomic.Bool
		s = s.with(faulty.Driver{OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
			if !forgotten.Load() {
				s.Deliver(m)
			}
		})})
		s.Interrupt = func(testing.TB, driver.Driver, driver.Driver) func() {
			forgotten.Store(true)
			return func() {}
		}
		x.Equal("no message arrived within 250ms", failure(t, s, reconnected))

		// It subscribes again, and the other side has not forgotten.
		s = correct()
		var again atomic.Bool
		s = s.with(faulty.Driver{OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
			s.Deliver(m)
			if again.Load() {
				s.Deliver(m)
			}
		})})
		s.Interrupt = func(testing.TB, driver.Driver, driver.Driver) func() {
			again.Store(true)
			return func() {}
		}
		x.Contains(failure(t, s, reconnected), "received 40 messages")
	})

	t.Run("a message that cannot leave has to be given up", func(t *testing.T) {
		x := require.New(t)
		line := room(1)
		s := correct().with(faulty.Driver{OnSend: func(next driver.Send) driver.Send {
			return func(ctx context.Context, v any) error {
				defer line()() // it is taken while the connection is lost, whatever ctx says
				return next(ctx, v)
			}
		}})
		s.Interrupt = func(testing.TB, driver.Driver, driver.Driver) func() { return line() }
		x.Contains(failure(t, s, reconnected), "Send did not return within 250ms")

		// It may wait for as long as nobody gives it up.
		var lost atomic.Bool
		s = correct().with(faulty.Driver{OnSend: func(next driver.Send) driver.Send {
			return func(ctx context.Context, v any) error {
				if lost.Load() {
					<-ctx.Done()
					return driver.NotSent(ctx.Err())
				}
				return next(ctx, v)
			}
		}})
		s.Interrupt = func(testing.TB, driver.Driver, driver.Driver) func() {
			lost.Store(true)
			return func() { lost.Store(false) }
		}
		passes(t, s, reconnected)
	})
	t.Run("a broker that is started again is not the driver's", func(t *testing.T) {
		x := require.New(t)
		s := correct()
		interrupt := s.Interrupt
		broker := func() { go linger() }
		s.Interrupt = func(t testing.TB, a, b driver.Driver) func() {
			broker()
			mend := interrupt(t, a, b)
			return func() {
				mend()
				broker()
			}
		}
		passes(t, s, reconnected)

		// What the driver itself starts after that still is.
		var lost atomic.Bool
		s = correct().with(faulty.Driver{OnSend: func(next driver.Send) driver.Send {
			return func(ctx context.Context, v any) error {
				if lost.Load() {
					go linger()
				}
				return next(ctx, v)
			}
		}})
		s.Interrupt = func(testing.TB, driver.Driver, driver.Driver) func() {
			return func() { lost.Store(true) }
		}
		x.Contains(failure(t, s, reconnected), "Close has returned, and this is still running:")
	})
	t.Run("a retained topic has to keep its last message", func(t *testing.T) {
		x := require.New(t)
		const check = "a retained topic keeps its last message through a lost connection"
		skips(t, connectionless(), check)
		passes(t, correct(), check)

		// losing returns a suite whose connection, while it is lost, has the fault.
		losing := func(fault func(lost *atomic.Bool) faulty.Driver) suite {
			var lost atomic.Bool
			s := correct().with(fault(&lost))
			s.Interrupt = func(testing.TB, driver.Driver, driver.Driver) func() {
				lost.Store(true)
				return func() { lost.Store(false) }
			}
			return s
		}
		sending := func(refused error) suite {
			return losing(func(lost *atomic.Bool) faulty.Driver {
				return faulty.Driver{OnSend: func(next driver.Send) driver.Send {
					return func(ctx context.Context, v any) error {
						if lost.Load() {
							return refused
						}
						return next(ctx, v)
					}
				}}
			})
		}
		x.Equal("send: not sent", failure(t, sending(driver.ErrNotSent), check))
		x.Equal("a late subscriber has &{Celsius:1}, not &{Celsius:2}, which was sent while there was no connection",
			failure(t, sending(nil), check))

		// The subscription is made again, and nobody asks for what it missed.
		s := losing(func(lost *atomic.Bool) faulty.Driver {
			return faulty.Driver{OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
				if !lost.Load() {
					s.Deliver(m)
				}
			})}
		})
		x.Equal("a subscriber from before has &{Celsius:1}, not &{Celsius:2}, which was sent while there was no connection",
			failure(t, s, check))

		// The broker between the programs starts again with nothing.
		var forgotten atomic.Bool
		s = correct().with(faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
			return func(s driver.Sink) (func() error, error) {
				if forgotten.Load() {
					return func() error { return nil }, nil
				}
				return next(s)
			}
		}})
		s.Interrupt = func(testing.TB, driver.Driver, driver.Driver) func() {
			forgotten.Store(true)
			return func() {}
		}
		x.Equal("a late subscriber has <nil>, not &{Celsius:1}, which was sent before the connection was lost",
			failure(t, s, check))
	})

	t.Run("a driver has to say that it is over", func(t *testing.T) {
		x := require.New(t)
		const check = "a driver that says that the connection is lost also says when it is back"
		topicsOnly, proceduresOnly := correct(), correct()
		topicsOnly.Procedure = driver.Endpoint{}
		proceduresOnly.Topic = driver.Endpoint{}
		skips(t, connectionless(), check)
		for _, s := range []suite{correct(), topicsOnly, proceduresOnly} {
			passes(t, s, check)
		}

		// It is only asked of one that says that the connection is lost.
		skips(t, correct().with(faulty.Driver{
			OnReceive: into(func(s driver.Sink) driver.Sink { return quietSink{s} }),
			OnHandle:  func(h driver.Handler) driver.Handler { return quietHandler{h} },
		}), check)

		const unsaid = "the connection is back, and the driver has not said so within 250ms; what was reported last: there is no connection"
		x.Equal(unsaid, failure(t, correct().with(faulty.Driver{
			OnReceive: into(func(s driver.Sink) driver.Sink { return forgetfulSink{s} }),
		}), check))
		x.Equal(unsaid, failure(t, correct().with(faulty.Driver{
			OnHandle: func(h driver.Handler) driver.Handler { return forgetfulHandler{h} },
		}), check))

		// It says so when it is connected, and has yet to subscribe.
		var connected atomic.Bool
		s := correct().with(faulty.Driver{OnReceive: faulty.Deliver(func(s driver.Sink, m driver.Message) {
			if !connected.Load() {
				s.Deliver(m)
			}
		})})
		interrupt := s.Interrupt
		s.Interrupt = func(t testing.TB, a, b driver.Driver) func() {
			connected.Store(true)
			return interrupt(t, a, b)
		}
		x.Equal("the driver has said that the connection is back, and what was sent after that did not arrive within 250ms",
			failure(t, s, check))
	})

	t.Run("both also to whoever subscribes later", func(t *testing.T) {
		x := require.New(t)
		const check = "a subscription that starts later is told whether there is a connection"
		skips(t, connectionless(), check)
		passes(t, correct(), check)
		skips(t, correct().with(faulty.Driver{
			OnReceive: into(func(s driver.Sink) driver.Sink { return quietSink{s} }),
		}), check)

		// Who starts to read while there is none is to hear that as well.
		for name, forgets := range map[string]func(others int32) bool{
			"it only tells those it has":     func(int32) bool { return true },
			"it only asks if nobody else is": func(others int32) bool { return others > 0 },
		} {
			var reading atomic.Int32
			x.Equal("there is no connection, and a subscription that has started since is not told so within 250ms",
				failure(t, correct().with(faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
					return func(s driver.Sink) (func() error, error) {
						late := &latecomer{Sink: s}
						late.unwarned.Store(forgets(reading.Add(1) - 1))
						stop, err := next(late)
						late.unwarned.Store(false)
						return func() error { reading.Add(-1); return stop() }, err
					}
				}}), check), name)
		}

		const unsaid = "the connection is back, and a subscription that has started since is not told so within 250ms; what was reported last: there is no connection"
		x.Equal(unsaid, failure(t, correct().with(faulty.Driver{
			OnReceive: into(func(s driver.Sink) driver.Sink { return forgetfulSink{s} }),
		}), check))

		for name, forgets := range map[string]func(others int32) bool{
			"whoever comes later":                        func(int32) bool { return true },
			"whoever joins those for whom it asks":       func(others int32) bool { return others > 0 },
			"whoever is the first, for whom it asks now": func(others int32) bool { return others == 0 },
		} {
			var reading atomic.Int32
			x.Equal(unsaid, failure(t, correct().with(faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
				return func(s driver.Sink) (func() error, error) {
					late := &latecomer{Sink: s}
					late.silent.Store(forgets(reading.Add(1) - 1))
					stop, err := next(late)
					late.silent.Store(false)
					return func() error { reading.Add(-1); return stop() }, err
				}
			}}), check), name)
		}

		// It says so at once, and has yet to subscribe.
		x.Equal("the driver has said that the connection is back, and what was sent after that did not arrive within 250ms",
			failure(t, correct().with(faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
				var starts atomic.Int32
				return func(s driver.Sink) (func() error, error) {
					if starts.Add(1) == 3 { // after those before and while there was none
						s.Recover()
						return func() error { return nil }, nil
					}
					return next(s)
				}
			}}), check))
	})

	// late returns a suite whose driver holds a request back while there is no
	// connection, and tells its caller err.
	late := func(err error) suite {
		var q queue
		s := correct().with(faulty.Driver{OnCall: func(next driver.Call) driver.Call {
			return func(ctx context.Context, req any) (driver.Message, error) {
				if q.hold(func() { _, _ = next(context.Background(), req) }) {
					return nil, err
				}
				return next(ctx, req)
			}
		}})
		s.Interrupt = q.interrupt
		return s
	}
	t.Run("a request must not be handled twice", func(t *testing.T) {
		x := require.New(t)
		skips(t, connectionless(), once)
		passes(t, correct(), once)

		// A broker delivers again what nobody has acknowledged, and this driver
		// acknowledges a request when it is done with it.
		var handler driver.Handler
		var handling atomic.Pointer[request]
		s := correct().with(faulty.Driver{OnHandle: func(next driver.Handler) driver.Handler {
			handler = next
			return faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
				req := new(request)
				_ = m.Decode(req)
				handling.Store(req)
				defer handling.CompareAndSwap(req, nil)
				h.Handle(ctx, m, answer)
			})(next)
		}})
		s.Interrupt = func(testing.TB, driver.Driver, driver.Driver) func() {
			unacknowledged := handling.Load()
			return func() {
				data, err := driver.JSON.Marshal(unacknowledged)
				require.NoError(t, err)
				again := observed{driver.Encoded{Data: data, Codec: driver.JSON}, make(chan struct{})}
				lost := func(context.Context, any, error) error { return nil }
				go handler.Handle(context.Background(), again, lost)
				<-again.decoded
			}
		}
		x.Equal("one request was handled 2 times", failure(t, s, once))
	})
	t.Run("nor late, whatever its caller was told", func(t *testing.T) {
		x := require.New(t)
		for _, err := range []error{errors.New("lost"), driver.ErrNotSent} {
			x.Equal("a request made while there was no connection was handled when it was back",
				failure(t, late(err), once))
		}
	})
	t.Run("one that is being handled has been sent", func(t *testing.T) {
		var lost atomic.Bool
		s := correct().with(faulty.Driver{OnCall: func(next driver.Call) driver.Call {
			return func(ctx context.Context, req any) (driver.Message, error) {
				m, err := next(ctx, req)
				if lost.Load() && req.(*request).Percent == 1 {
					return nil, driver.ErrNotSent
				}
				return m, err
			}
		}})
		s.Interrupt = func(testing.TB, driver.Driver, driver.Driver) func() {
			lost.Store(true)
			return func() {}
		}
		require.Equal(t, "a request was being handled when the connection was lost, and its caller heard: not sent",
			failure(t, s, once))
	})
	t.Run("a message must not come late", func(t *testing.T) {
		// Only one of the ways is held back: neither must go unnoticed.
		for name, hold := range map[string]func(late faulty.Driver, a, b driver.Driver) (driver.Driver, driver.Driver){
			"from a to b": func(late faulty.Driver, a, b driver.Driver) (driver.Driver, driver.Driver) { return late.On(a), b },
			"from b to a": func(late faulty.Driver, a, b driver.Driver) (driver.Driver, driver.Driver) { return a, late.On(b) },
		} {
			var q queue
			s := correct()
			pair := s.Pair
			s.Pair = func(t testing.TB) (driver.Driver, driver.Driver) {
				a, b := pair(t)
				return hold(faulty.Driver{OnSend: func(next driver.Send) driver.Send {
					return func(ctx context.Context, v any) error {
						m := *v.(*reading)
						if q.hold(func() { _ = next(context.Background(), &m) }) {
							return nil
						}
						return next(ctx, v)
					}
				}}, a, b)
			}
			s.Interrupt = q.interrupt
			require.Contains(t, failure(t, s, reconnected),
				"messages were sent while there was no connection, and came when it was back, the first of them &{Celsius:1}", name)
		}
	})
	t.Run("a program starts and ends without it", func(t *testing.T) {
		const starts, ends = "what starts without a connection works once there is one", "a driver closes without a connection"
		topicsOnly, proceduresOnly := correct(), correct()
		topicsOnly.Procedure = driver.Endpoint{}
		proceduresOnly.Topic = driver.Endpoint{}
		for name, s := range map[string]suite{"both": correct(), "topics": topicsOnly, "procedures": proceduresOnly} {
			t.Run("on a transport with "+name, func(t *testing.T) {
				passes(t, s, starts)
				passes(t, s, ends)
			})
		}
		x := require.New(t)
		skips(t, connectionless(), starts)
		skips(t, connectionless(), ends)

		// apart returns a suite whose drivers have the fault while they are apart.
		apart := func(fault func(down *atomic.Bool) faulty.Driver) suite {
			var down atomic.Bool
			s := correct().with(fault(&down))
			s.Interrupt = func(testing.TB, driver.Driver, driver.Driver) func() {
				down.Store(true)
				return func() { down.Store(false) }
			}
			return s
		}
		refused := errors.New("connection refused")
		x.Equal("open: connection refused", failure(t, apart(func(down *atomic.Bool) faulty.Driver {
			return faulty.Driver{OnOpen: func(ctx context.Context, next func(context.Context) error) error {
				if down.Load() {
					return refused
				}
				return next(ctx)
			}}
		}), starts))
		x.Equal("start receiving: connection refused", failure(t, apart(func(down *atomic.Bool) faulty.Driver {
			return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
				return func(s driver.Sink) (func() error, error) {
					if down.Load() {
						return nil, refused
					}
					return next(s)
				}
			}}
		}), starts))

		// It starts, and nobody makes up for it when there is a connection.
		x.Equal("no message arrived within 250ms", failure(t, apart(func(down *atomic.Bool) faulty.Driver {
			return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
				return func(s driver.Sink) (func() error, error) {
					if down.Load() {
						return func() error { return nil }, nil
					}
					return next(s)
				}
			}}
		}), starts))
		x.Contains(failure(t, apart(func(down *atomic.Bool) faulty.Driver {
			var unserved atomic.Bool
			return faulty.Driver{
				OnOpen: func(ctx context.Context, next func(context.Context) error) error {
					unserved.Store(down.Load())
					return next(ctx)
				},
				OnHandle: faulty.Handle(func(ctx context.Context, h driver.Handler, m driver.Message, answer driver.Answer) {
					if !unserved.Load() {
						h.Handle(ctx, m, answer)
					}
				}),
			}
		}), starts), "no call was answered within 250ms")

		waits := func(down *atomic.Bool) { // for the connection, which nobody mends any more
			if down.Load() {
				time.Sleep(forever)
			}
		}
		x.Contains(failure(t, apart(func(down *atomic.Bool) faulty.Driver {
			return faulty.Driver{OnReceive: func(next driver.Receive) driver.Receive {
				return func(s driver.Sink) (func() error, error) {
					stop, err := next(s)
					return func() error { waits(down); return stop() }, err
				}
			}}
		}), ends), "stop did not return within 250ms")
		x.Contains(failure(t, apart(func(down *atomic.Bool) faulty.Driver {
			return faulty.Driver{OnClose: func(next func() error) error { waits(down); return next() }}
		}), ends), "Close did not return within 250ms")
	})
}

// A driver that starts something for an endpoint when it opens is prone to wait
// for that when it closes, opened or not.
func TestSuite_NeverOpened(t *testing.T) {
	const check = "a driver that was never opened closes"
	for _, c := range []struct {
		name     string
		declares driver.Endpoint
		without  func(s *suite)
	}{
		{"a topic", correct().Topic, func(s *suite) { s.Procedure = driver.Endpoint{} }},
		{"a procedure", correct().Procedure, func(s *suite) { s.Topic = driver.Endpoint{} }},
	} {
		t.Run(c.name+" is declared for it", func(t *testing.T) {
			var declared atomic.Bool
			s := correct().with(faulty.Driver{
				OnDeclare: func(ep *driver.Endpoint) error {
					declared.Store(ep.Name == c.declares.Name)
					return nil
				},
				OnClose: func(next func() error) error {
					if declared.Load() {
						time.Sleep(forever)
					}
					return next()
				},
			})
			c.without(&s)
			require.Contains(t, failure(t, s, check), "Close did not return within 250ms")
		})
	}
}

func TestSuite_WithoutAnEndpoint(t *testing.T) {
	refuse := func(refused func(ep *driver.Endpoint) bool) faulty.Driver {
		return faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error {
			if refused(ep) {
				return errors.ErrUnsupported
			}
			return nil
		}}
	}

	t.Run("a driver that cannot retain a topic has to refuse one", func(t *testing.T) {
		x := require.New(t)
		s := correct()
		s.Retained = driver.Endpoint{}

		x.Contains(failure(t, s, "a retained topic is refused"), "publishing {Name:greenhouse/temperature")
		refusing := s.with(refuse(func(ep *driver.Endpoint) bool { return ep.Retained }))
		passes(t, refusing, "a retained topic is refused")

		// It is the reader that starts too late.
		var published atomic.Bool
		halfway := s.with(refuse(func(ep *driver.Endpoint) bool { return ep.Retained && !published.Swap(true) }))
		x.Regexp(`^subscribing to \{Name:greenhouse/temperature.*\} returned <nil>, not an error that wraps errors\.ErrUnsupported`,
			failure(t, halfway, "a retained topic is refused"))
	})
	t.Run("a driver that cannot find topics has to refuse a pattern", func(t *testing.T) {
		x := require.New(t)
		s := correct()
		s.Pattern = driver.Endpoint{}

		x.Contains(failure(t, s, "a pattern is refused"), "returned <nil>, not an error that wraps errors.ErrUnsupported")
		s = s.with(refuse(func(ep *driver.Endpoint) bool { return driver.IsPattern(ep.Name) }))
		passes(t, s, "a pattern is refused")
	})
	t.Run("a transport without topics is not checked for them", func(t *testing.T) {
		s := correct()
		s.Topic = driver.Endpoint{}

		skips(t, s, "messages arrive in the order they were sent")
		skips(t, s, "a topic and a procedure of the same name are kept apart")
		passes(t, s, "a slow handler holds up nothing else")
		passes(t, s, "a driver that was never opened closes")
		for _, c := range s.checks() {
			require.Empty(t, try(t, s, c.name).failure, c.name)
		}
	})
	t.Run("a transport without procedures is not checked for them", func(t *testing.T) {
		s := correct()
		s.Procedure = driver.Endpoint{}

		skips(t, s, "every call gets the answer to its own request")
		skips(t, s, "a topic and a procedure of the same name are kept apart")
		passes(t, s, "messages arrive in the order they were sent")
		passes(t, s, "a driver that was never opened closes")
		for _, c := range s.checks() {
			require.Empty(t, try(t, s, c.name).failure, c.name)
		}
	})
	t.Run("the default time to settle is long enough to matter", func(t *testing.T) {
		s := correct()
		s.Settle = 0
		require.GreaterOrEqual(t, try(t, s, "a late subscriber hears nothing old").took, 200*time.Millisecond)
	})
	t.Run("one that is given is the one that counts", func(t *testing.T) {
		require.Less(t, try(t, correct(), "a late subscriber hears nothing old").took, 100*time.Millisecond)
	})
}

// opaque is a message that reflect.DeepEqual cannot compare, as those of protobuf
// are.
type opaque struct {
	Celsius int
	size    int // set by whoever encodes it
}

type opaqueCodec struct{ driver.Codec }

func (c opaqueCodec) Marshal(v any) ([]byte, error) {
	data, err := c.Codec.Marshal(v)
	if m, ok := v.(*opaque); ok {
		m.size = len(data)
	}
	return data, err
}

func TestSuite_Equal(t *testing.T) {
	s := Suite[opaque, request, response]{
		Pair: func(testing.TB) (a, b driver.Driver) {
			n := memory.NewNetwork(opaqueCodec{driver.JSON})
			return n.Driver(), n.Driver()
		},
		Topic:    driver.Endpoint{Name: "greenhouse/temperature"},
		Retained: driver.Endpoint{Name: "greenhouse/door", Retained: true},
		Message:  func(i int) *opaque { return &opaque{Celsius: i} },
		Settle:   5 * time.Millisecond,
	}
	require.Contains(t, failure(t, s, "messages arrive in the order they were sent"), "received 20 messages")

	s.Equal = func(a, b any) bool { return a.(*opaque).Celsius == b.(*opaque).Celsius }
	passes(t, s, "messages arrive in the order they were sent")
	s = s.with(faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error {
		ep.Retained = false
		return nil
	}})
	require.Contains(t, failure(t, s, "a late subscriber to a retained topic hears the last message"), "has <nil>, not ")
}

func TestGate_ManyWait(t *testing.T) {
	x := require.New(t)
	g := newGate()
	done := make(chan struct{})
	for range 2 {
		go func() {
			g.wait()
			done <- struct{}{}
		}()
	}
	<-g.reached
	select {
	case <-done:
		x.Fail("nobody passes a gate that is not open")
	case <-time.After(5 * time.Millisecond):
	}
	g.open()
	<-done
	<-done
	g.open() // it is open already
	g.wait()
}
