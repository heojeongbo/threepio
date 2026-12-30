package drivertest

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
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

// codec is that of every network here.
var codec = &mostlyJSON{Codec{Codec: driver.JSON}}

// mostlyJSON is for a message that a faulty driver has encoded already too.
type mostlyJSON struct{ Codec }

func (c *mostlyJSON) Marshal(v any) ([]byte, error) {
	if data, ok := v.(json.RawMessage); ok {
		return data, nil
	}
	return c.Codec.Marshal(v)
}

// correct describes a driver that passes every check.
func correct() suite {
	var latest *memory.Network
	return suite{
		Pair: func(testing.TB) (a, b driver.Driver) {
			latest = memory.NewNetwork(codec)
			return latest.Driver(), latest.Driver()
		},
		Encoding:  codec.Encoding,
		Topic:     driver.Endpoint{Name: "greenhouse/temperature"},
		Retained:  driver.Endpoint{Name: "greenhouse/door", Retained: true},
		Pattern:   driver.Endpoint{Name: "{where}/temperature"},
		Message:   func(i int) *reading { return &reading{Celsius: i} },
		Procedure: driver.Endpoint{Name: "greenhouse/valve/set"},
		Request:   func(i int) *request { return &request{Percent: i} },
		Response:  func(req *request) *response { return &response{Percent: req.Percent * 2} },
		Interrupt: func(testing.TB, driver.Driver, driver.Driver) (mend func()) { return latest.Interrupt() },
		Delete:    func(testing.TB, driver.Driver, driver.Driver) { latest.Delete("greenhouse/door") },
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
	closed int           // drivers
	slack  time.Duration // see OnClose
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
				if time.Since(*since.(*time.Time)) > p.slack { // one may still come in just now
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
					data, err := codec.Marshal(v)
					if err = cmp.Or(err, ctx.Err()); err != nil || connection.Load()%2 == 1 && !retained {
						leave()
						return driver.NotSent(cmp.Or(err, errors.New("there is no connection")))
					}
					arrived := leaves()
					underway.Go(func() {
						defer leave()
						if arrived() || retained {
							_ = next(context.Background(), json.RawMessage(data))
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

// aWhile is how long something takes that others are to find in progress.
const aWhile = 20 * time.Microsecond

// sending returns an OnSend that has f see to each message, and calling an OnCall that has it see to each
// request. next is what would have.
func sending(f func(ctx context.Context, m *reading, next driver.Send) error) func(driver.Send) driver.Send {
	return func(next driver.Send) driver.Send {
		return func(ctx context.Context, v any) error { return f(ctx, v.(*reading), next) }
	}
}

func calling(f func(ctx context.Context, req *request, next driver.Call) (driver.Message, error)) func(driver.Call) driver.Call {
	return func(next driver.Call) driver.Call {
		return func(ctx context.Context, req any) (driver.Message, error) { return f(ctx, req.(*request), next) }
	}
}

// arriving is how a message arrives, and number says which one it is.
func arriving(topic string, i int) driver.Message {
	return driver.Encoded{Topic: topic, Data: fmt.Appendf(nil, `{"Celsius":%d}`, i), Codec: driver.JSON}
}

func number(m driver.Message) int {
	var v reading
	_ = m.Decode(&v)
	return v.Celsius
}

// queued returns an OnReceive that has a goroutine call the sink, for which everything waits where there is
// room for so much. What finds none is left out. keep returns what waits for m.
func queued(room int, keep func(m driver.Message) driver.Message) func(driver.Receive) driver.Receive {
	return func(next driver.Receive) driver.Receive {
		return func(s driver.Sink) (func() error, error) {
			waiting, done := make(chan func(), room), make(chan struct{})
			go func() {
				defer close(done)
				for f := range waiting {
					f()
				}
			}()
			stop, err := next(waitingSink{s, keep, waiting})
			return func() error {
				err := stop()
				close(waiting)
				<-done
				return err
			}, err
		}
	}
}

func asItIs(m driver.Message) driver.Message { return m }

type waitingSink struct {
	driver.Sink
	keep    func(m driver.Message) driver.Message
	waiting chan<- func()
}

func (s waitingSink) wait(f func()) {
	select {
	case s.waiting <- f:
	default:
	}
}

func (s waitingSink) Deliver(m driver.Message) {
	if _, deleted := m.(driver.Deleted); !deleted {
		m = copyOf(m)
	}
	m = s.keep(m)
	s.wait(func() { s.Sink.Deliver(m) })
}

func (s waitingSink) Fail(err error) { s.wait(func() { s.Sink.Fail(err) }) }
func (s waitingSink) Recover()       { s.wait(s.Sink.Recover) }

// newestOnly is an OnReceive that has a sink get the newest message now and then, whatever else has come.
func newestOnly(next driver.Receive) driver.Receive {
	return func(s driver.Sink) (func() error, error) {
		var newest atomic.Pointer[driver.Encoded]
		return faulty.Deliver(func(s driver.Sink, m driver.Message) {
			e := new(copyOf(m))
			newest.Store(e)
			time.AfterFunc(time.Millisecond, func() {
				if newest.CompareAndSwap(e, nil) {
					s.Deliver(*e)
				}
			})
		})(next)(s)
	}
}

// copyOf returns a message that outlives its delivery, which m does not.
func copyOf(m driver.Message) driver.Encoded {
	e := m.(driver.Encoded)
	e.Data = bytes.Clone(e.Data)
	return e
}

// peek looks at what is somebody else's by now, which the race detector would notice as well.
//
//go:norace
func peek(r *reading) int { return r.Celsius }

func linger() { time.Sleep(forever) }

func TestSuite_PassesACorrectDriver(t *testing.T) {
	x := require.New(t)
	made := promises{slack: 100 * time.Millisecond} // time passes here, whoever waits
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
			if errors.Is(err, driver.ErrUnserved) {
				<-ctx.Done()
				err = ctx.Err()
			}
			return m, err
		}
	}}).Run(t)
}

// A broker has to be asked for a topic, and one that is asked for later can come sooner.
func TestSuite_PassesADriverThatSubscribesLater(t *testing.T) {
	made := promises{slack: 100 * time.Millisecond}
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

// None of this is a fault, however much it differs from what [memory] does.
// settled is a program that can serve one procedure and no other.
type settled struct {
	faulty.Driver
	serves string
}

func (s settled) DeclareServer(ep driver.Endpoint, h driver.Handler) error {
	if ep.Name != s.serves {
		return errors.ErrUnsupported
	}
	return s.Driver.DeclareServer(ep, h)
}

func TestSuite_PassesDriversThatDiffer(t *testing.T) {
	const (
		told       = "if a program cannot send for want of a connection, whatever waits in it is told"
		gets       = "a handler that is told that the connection is back gets every request from then on"
		ofEach     = "each of two retained topics keeps its own last message"
		neither    = "a pattern receives neither requests nor answers"
		howSeldom  = "the last message of each topic of a pattern arrives however seldom the reader looks"
		twoOfB     = "two procedures that are called at once each give their own answers"
		ofBoth     = "one of two programs that serve a procedure answers, also when the other one has closed"
		whereThere = "greenhouse/door"
	)
	refusing := func(refuses func(name string) error) faulty.Driver {
		return faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error { return refuses(ep.Name) }}
	}

	rooted := correct().with(refusing(func(name string) error {
		if !strings.HasPrefix(name, "/") || strings.HasSuffix(name, "/") || strings.ContainsAny(name, ".-+*#> ") {
			return errors.New("the transport has no such names")
		}
		return nil
	}))
	for _, ep := range []*driver.Endpoint{&rooted.Topic, &rooted.Retained, &rooted.Pattern, &rooted.Procedure} {
		ep.Name = "/" + ep.Name
	}
	rooted.Delete = nil // since correct knows it under the other name

	eachItsOwn := correct()
	pair, procedure := eachItsOwn.Pair, eachItsOwn.Procedure.Name
	eachItsOwn.Pair = func(t testing.TB) (a, b driver.Driver) {
		a, b = pair(t)
		return settled{faulty.Driver{}.On(a), procedure + "2"}, settled{faulty.Driver{}.On(b), procedure}
	}

	// It goes quietly, for whoever is there has it, unless there is no connection.
	var l line
	var network *memory.Network
	goesWithIt := correct()
	goesWithIt.Pair = func(testing.TB) (a, b driver.Driver) {
		network = memory.NewNetwork(codec)
		return network.Driver(), network.Driver()
	}
	goesWithIt.Interrupt = func(testing.TB, driver.Driver, driver.Driver) func() { return network.Interrupt() }
	goesWithIt.Delete = func(testing.TB, driver.Driver, driver.Driver) { network.Delete(whereThere) }
	goesWithIt = goesWithIt.knownTo(&l).with(faulty.Driver{OnClose: func(next func() error) error {
		if l.down() {
			return errors.Join(next(), errors.New("nobody has the last message yet"))
		}
		defer network.Interrupt()()
		network.Delete(whereThere)
		network.Delete(whereThere + "2")
		return next()
	}})

	for _, c := range []struct {
		name  string
		s     suite
		skips []string
	}{
		{"every name begins with a slash, and there are not many signs", rooted, nil},
		{"the last message of a topic goes with the program that has sent it", goesWithIt, nil},
		{"a goroutine of its own calls each sink", correct().with(faulty.Driver{OnReceive: queued(1000, asItIs)}), nil},
		{"Send waits for a connection", correct().knownTo(&l).with(about(
			func(ep driver.Endpoint) bool { return !ep.Retained },
			faulty.Driver{OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
				for l.down() && ctx.Err() == nil {
					time.Sleep(time.Millisecond)
				}
				return next(ctx, m)
			})},
		)), []string{told}},
		{"nobody knows whether there is a connection", correct().knownTo(&l).with(faulty.Driver{
			OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
				if err := next(ctx, m); !l.down() || ctx.Err() != nil {
					return err
				}
				return nil
			}),
			OnReceive: into(func(s driver.Sink) driver.Sink { return quietSink{s} }),
			OnHandle:  func(h driver.Handler) driver.Handler { return quietHandler{h} },
		}), []string{told, gets}},
		{"one pattern is all that it can do", correct().with(refusing(func(name string) error {
			if driver.IsPattern(name) && name != "{where}/temperature" {
				return errors.ErrUnsupported
			}
			return nil
		})), []string{neither, howSeldom}},
		{"it knows its topics beforehand, of which one is retained", correct().with(refusing(func(name string) error {
			if name == whereThere+"2" {
				return errors.New("nobody has said so")
			}
			return nil
		})), []string{ofEach}},
		{"it knows beforehand who serves what", eachItsOwn, []string{twoOfB, ofBoth}},
	} {
		t.Run(c.name, func(t *testing.T) {
			for _, check := range c.s.checks() {
				spy := try(t, c.s, check.name)
				require.Empty(t, spy.failure, check.name)
				if slices.Contains(c.skips, check.name) {
					require.True(t, spy.skipped, "there is no saying: %s", check.name)
				}
			}
		})
	}
}

// What a suite says that cannot be meant fails here first.
func TestSuite_DescribesADriver(t *testing.T) {
	x := require.New(t)
	const check = "the suite describes a driver"
	passes(t, correct(), check)
	for says, wrong := range map[string]func(s *suite){
		"Topic is retained, which is what Retained is for": func(s *suite) { s.Topic.Retained = true },
		"Retained is not retained":                         func(s *suite) { s.Retained.Retained = false },
		`Pattern "greenhouse/temperature" is no pattern that matches the name of Topic, "greenhouse/temperature"`: func(s *suite) {
			s.Pattern = s.Topic
		},
		`Pattern "{where}/humidity" is no pattern that matches the name of Topic, "greenhouse/temperature"`: func(s *suite) {
			s.Pattern.Name = "{where}/humidity"
		},
	} {
		s := correct()
		wrong(&s)
		x.Equal(says, failure(t, s, check))
	}
}

// A driver may work in one of two programs only, such as one that listens where the other connects.
func TestSuite_OtherWay(t *testing.T) {
	s := correct()
	pair := s.Pair
	s.Pair = func(t testing.TB) (a, b driver.Driver) {
		a, b = pair(t)
		return a, mute.On(b)
	}
	passes(t, s, "messages arrive in the order they were sent")
	require.Equal(t, "nothing could be sent within 250ms: fault", failure(t, s, "everything works the other way round as well"))
}

// fault is something wrong with a driver, the check that finds it, and what that says.
type fault struct {
	check  string
	fault  string
	faulty faulty.Driver
	says   string
}

// faults returns all of them anew, since some remember what has happened. l is the connection of the
// drivers that have them.
func faults(l *line) []fault {
	return slices.Concat(wrongTopics(), wrongCalls(l), wrongEncoding(), wrongConnections(l), wrongRetained(l))
}

var (
	errFault = errors.New("fault")
	mute     = faulty.Driver{OnSend: func(driver.Send) driver.Send {
		return func(context.Context, any) error { return errFault }
	}}
)

// about returns a driver that has the fault f with the endpoints that is reports, and none with others.
func about(is func(ep driver.Endpoint) bool, f faulty.Driver) faulty.Driver {
	var has bool // the one that is being declared
	return faulty.Driver{
		OnDeclare: func(ep *driver.Endpoint) error { has = is(*ep); return nil },
		OnOpen:    f.OnOpen,
		OnClose:   f.OnClose,
		OnSend: func(next driver.Send) driver.Send {
			if has && f.OnSend != nil {
				return f.OnSend(next)
			}
			return next
		},
		OnReceive: func(next driver.Receive) driver.Receive {
			if has && f.OnReceive != nil {
				return f.OnReceive(next)
			}
			return next
		},
		OnCall: func(next driver.Call) driver.Call {
			if has && f.OnCall != nil {
				return f.OnCall(next)
			}
			return next
		},
	}
}

func isRetained(ep driver.Endpoint) bool { return ep.Retained }
func isPattern(ep driver.Endpoint) bool  { return driver.IsPattern(ep.Name) }

// sinkTold is a sink that hears something else than what has failed.
type sinkTold struct {
	driver.Sink
	fail func(err error)
}

func (s sinkTold) Fail(err error) { s.fail(err) }

// line is what a driver knows of the connection.
type line struct {
	mu         sync.Mutex
	isDown     bool
	cuts       int       // how often it has been lost
	mended     time.Time // when it was back last
	lost, back []func()
}

func (l *line) down() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.isDown
}

// connection returns which one it is, counted from 0.
func (l *line) connection() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.cuts
}

// since returns how long ago it was back.
func (l *line) since() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	return time.Since(l.mended)
}

// onLost has f called as the connection is lost, by whoever loses it, and onBack once it is back.
func (l *line) onLost(f func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lost = append(l.lost, f)
}

func (l *line) onBack(f func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.back = append(l.back, f)
}

func (l *line) turn(down bool) {
	l.mu.Lock()
	fs := slices.Clone(l.back)
	if l.isDown = down; down {
		l.cuts++
		fs = slices.Clone(l.lost)
	} else {
		l.mended = time.Now()
	}
	l.mu.Unlock()
	for _, f := range fs {
		f()
	}
}

// wait returns once there is a connection, or after a tenth of a second, whatever anybody says.
func (l *line) wait() {
	for range 100 {
		if !l.down() {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// knownTo returns s with l told what becomes of the connection.
func (s Suite[M, Req, Res]) knownTo(l *line) Suite[M, Req, Res] {
	pair, interrupt := s.Pair, s.Interrupt
	s.Pair = func(t testing.TB) (a, b driver.Driver) {
		l.mu.Lock()
		l.isDown, l.cuts, l.mended, l.lost, l.back = false, 0, time.Time{}, nil, nil
		l.mu.Unlock()
		return pair(t)
	}
	s.Interrupt = func(t testing.TB, a, b driver.Driver) (mend func()) {
		l.turn(true)
		mended := interrupt(t, a, b)
		return func() { mended(); l.turn(false) }
	}
	return s
}

func TestSuite_FailsAFaultyDriver(t *testing.T) {
	var l line
	for _, c := range faults(&l) {
		t.Run(c.check+"/"+c.fault, func(t *testing.T) {
			require.Contains(t, failure(t, correct().knownTo(&l).with(c.faulty), c.check), c.says)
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
		var l line
		for _, c := range faults(&l) {
			t.Run(name+" takes its time/"+c.check+"/"+c.fault, func(t *testing.T) {
				require.NotEmpty(t, failure(t, slow().knownTo(&l).with(c.faulty), c.check))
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
		x.Equal("a late subscriber has received nothing, and &{Celsius:1} was sent before the connection was lost",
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

		const unsaid = "the connection is back, and the driver has not told %s so within 250ms; what was reported last: there is no connection"
		x.Equal(fmt.Sprintf(unsaid, "a sink"), failure(t, correct().with(faulty.Driver{
			OnReceive: into(func(s driver.Sink) driver.Sink { return forgetfulSink{s} }),
		}), check))
		x.Equal(fmt.Sprintf(unsaid, "a handler"), failure(t, correct().with(faulty.Driver{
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
	t.Run("a driver closes with something that it has yet to send", func(t *testing.T) {
		const ends, unsent = "a driver closes without a connection", "a last message that has yet to leave is not lost by closing, or that says so"
		passes(t, correct(), unsent) // since it is the network that keeps it
		skips(t, connectionless(), unsent)

		// loses returns a suite whose drivers have nobody hear what is sent while they are apart, and say
		// this when they close.
		loses := func(says error) suite {
			var down atomic.Bool
			s := correct().with(faulty.Driver{
				OnSend: func(next driver.Send) driver.Send {
					return func(ctx context.Context, v any) error {
						if down.Load() {
							return nil
						}
						return next(ctx, v)
					}
				},
				OnClose: func(next func() error) error {
					if down.Load() {
						return errors.Join(next(), says)
					}
					return next()
				},
			})
			s.Interrupt = func(testing.TB, driver.Driver, driver.Driver) func() {
				down.Store(true)
				return func() { down.Store(false) }
			}
			return s
		}
		passes(t, loses(errors.New("the last one is lost")), unsent)
		passes(t, loses(errors.New("the last one may be lost")), ends)
		require.Contains(t, failure(t, loses(nil), unsent),
			"a subscriber has received nothing, and &{Celsius:1} was sent before the driver closed and said nothing")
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
	t.Run("one on whose transport nobody can delete a message is not checked for that", func(t *testing.T) {
		s := correct()
		s.Delete = nil
		skips(t, s, "nobody has the last message of a retained topic any more once it is deleted")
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
	require.Contains(t, failure(t, s, "a late subscriber to a retained topic hears the last message"), "has received nothing, and ")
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
