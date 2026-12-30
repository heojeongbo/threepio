package brokers_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/heojeongbo/threepio/driver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Once a driver has called Recover, everything that is sent from then on arrives, until it
// calls Fail. That is easily broken where one connection carries many subscriptions: one of
// them starts just as the connection is back, and is told what the broker has said of those
// that were there before.
//
// So here they come and go all the time, over a connection that is lost again and again and
// takes a while for everything, and each of them looks for numbers that are missing.
func TestRecover(t *testing.T) {
	const topics, readers = 8, 40
	onEach(t, func(t *testing.T, b broker) {
		direct := b.program(b) // and its connection is never lost
		p := newProxy(t, b.address, 5*time.Millisecond)
		b.address = p.Addr().String()
		tested := b.program(b)

		var send [topics]driver.Send
		var receive [topics]driver.Receive
		for i := range topics {
			var err error
			ep := driver.Endpoint{Name: fmt.Sprint("count/", i)}
			send[i], err = driver.DeclarePublisher(direct, ep)
			require.NoError(t, err)
			receive[i], err = driver.DeclareSubscriber(tested, ep, driver.Reading{})
			require.NoError(t, err)
		}
		for _, d := range []driver.Driver{direct, tested} {
			t.Cleanup(func() { require.NoError(t, d.Close()) })
			require.NoError(t, d.Open(t.Context()))
		}

		// One of them stays, to say when everybody has heard that the connection was lost, and
		// is back.
		back := make(chan struct{}, 1000)
		stop, err := receive[0](&stays{failed: true, back: back})
		require.NoError(t, err)
		defer func() { require.NoError(t, stop()) }()

		over := time.Now().Add(5 * time.Second)
		var going sync.WaitGroup
		var sent [topics]atomic.Int64
		for i := range topics {
			going.Go(func() {
				for ; time.Now().Before(over); time.Sleep(time.Millisecond) {
					assert.NoError(t, send[i](t.Context(), &reading{int(sent[i].Add(1))}))
				}
			})
		}
		var told atomic.Int32
		for range readers {
			going.Go(func() {
				for time.Now().Before(over) {
					i := rand.IntN(topics)
					w := &witness{sent: &sent[i], cuts: &p.cuts}
					stop, err := receive[i](w)
					if !assert.NoError(t, err) {
						return
					}
					time.Sleep(rand.N(100 * time.Millisecond))
					if g := w.gap.Load(); g != nil {
						assert.Eventually(t, func() bool { return w.gap.Load() == nil }, 5*time.Second, 10*time.Millisecond,
							"%s, and nobody has said that it does not work", g.what)
					}
					assert.NoError(t, stop())
					if w.next > 0 {
						told.Add(1)
					}
				}
			})
		}
		for time.Now().Before(over) {
			select {
			case <-back:
				time.Sleep(rand.N(100 * time.Millisecond))
				p.cut()
			case <-time.After(10 * time.Second):
				t.Error("nobody has said that it works again")
			}
		}
		going.Wait()
		require.Greater(t, told.Load(), int32(readers), "hardly anybody has heard that it works")
	})
}

// stays is a sink that passes on that it works again.
type stays struct {
	failed bool
	back   chan<- struct{}
}

func (s *stays) Deliver(driver.Message) {}
func (s *stays) Fail(error)             { s.failed = true }
func (s *stays) Recover() {
	if s.failed {
		s.failed = false
		s.back <- struct{}{}
	}
}

// witness is a sink that holds the driver to its word. Somebody sends one number after
// another and has begun with those up to sent, and cuts counts how often the connection has
// been lost.
type witness struct {
	sent, cuts *atomic.Int64

	next int64 // no number from this one on may be missing, or 0 if any may
	gap  atomic.Pointer[gap]
}

// gap is what is missing, and how often the connection had been lost when that was noticed.
type gap struct {
	what string
	cuts int64
}

func (w *witness) Recover() {
	if w.next == 0 {
		w.next = w.sent.Load() + 1
	}
}

func (w *witness) Deliver(m driver.Message) {
	var r reading
	if err := m.Decode(&r); err != nil {
		panic(err)
	}
	n := int64(r.N)
	if w.next == 0 || n < w.next {
		return
	}
	if n > w.next && w.gap.Load() == nil {
		w.gap.Store(&gap{fmt.Sprintf("%s: %d was to come next, and %d has", m.Name(), w.next, n), w.cuts.Load()})
	}
	w.next = n + 1
}

// Fail explains what is missing, and may do so after that was noticed: the driver can hear
// that a connection is lost when it has another one already. But one that comes after the
// next cut is for that.
func (w *witness) Fail(error) {
	w.next = 0
	if g := w.gap.Load(); g != nil && g.cuts == w.cuts.Load() {
		w.gap.Store(nil)
	}
}

// A network can come to a standstill without anybody being told, while a program sends small messages
// all the time, for which there still is room on the way. The driver notices that all the same, and
// keeps nobody waiting who begins to read meanwhile. Once the network is back everybody hears what is
// sent, and not only that it works.
func TestOutage(t *testing.T) {
	const topics = 50
	onEach(t, func(t *testing.T, b broker) {
		direct := b.program(b) // on a network that is fine
		p := newProxy(t, b.address, 0)
		b.address = p.Addr().String()
		tested := b.program(b)

		var send [topics]driver.Send
		var receive [topics]driver.Receive
		for i := range topics {
			var err error
			ep := driver.Endpoint{Name: fmt.Sprint("count/", i)}
			send[i], err = driver.DeclarePublisher(direct, ep)
			require.NoError(t, err)
			receive[i], err = driver.DeclareSubscriber(tested, ep, driver.Reading{})
			require.NoError(t, err)
		}
		busy, err := driver.DeclarePublisher(tested, driver.Endpoint{Name: "greenhouse/humidity"})
		require.NoError(t, err)
		for _, d := range []driver.Driver{direct, tested} {
			t.Cleanup(func() { require.NoError(t, d.Close()) })
			require.NoError(t, d.Open(t.Context()))
		}
		var sending sync.WaitGroup
		ctx, enough := context.WithCancel(t.Context())
		t.Cleanup(sending.Wait)
		t.Cleanup(enough)
		sending.Go(func() {
			for small := make([]byte, 300); ctx.Err() == nil; time.Sleep(time.Millisecond) {
				ctx, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
				_ = busy(ctx, &small) // which fails for a while
				cancel()
			}
		})

		var reads []*latest
		read := func() {
			t.Helper()
			l, begun := &latest{}, time.Now()
			_, err := receive[len(reads)%topics](l)
			require.NoError(t, err)
			require.Less(t, time.Since(begun), time.Second)
			reads = append(reads, l)
		}
		all := func(is func(l *latest) bool, otherwise string) {
			t.Helper()
			not := func(l *latest) bool { return !is(l) }
			require.Eventually(t, func() bool { return !slices.ContainsFunc(reads, not) }, 20*time.Second, 10*time.Millisecond, otherwise)
		}
		works := func(l *latest) bool { return l.works.Load() }
		read()
		all(works, "it does not work")

		goOn := sync.OnceFunc(p.still())
		defer goOn()
		for begun := time.Now(); works(reads[0]); time.Sleep(100 * time.Millisecond) {
			require.Less(t, time.Since(begun), 30*time.Second, "nobody says that it does not work any more")
			read()
		}
		for range 10 { // while it tries to connect
			read()
			time.Sleep(100 * time.Millisecond)
		}
		goOn()
		all(works, "it does not work again")
		for i := range send {
			require.NoError(t, send[i](t.Context(), &reading{1}))
		}
		all(func(l *latest) bool { return l.n.Load() == 1 }, "somebody hears nothing, and is told that it works")
	})
}

// latest is a sink that knows whether it works, and the last number that has come.
type latest struct {
	works atomic.Bool
	n     atomic.Int64
}

func (l *latest) Fail(error) { l.works.Store(false) }
func (l *latest) Recover()   { l.works.Store(true) }
func (l *latest) Deliver(m driver.Message) {
	var r reading
	if err := m.Decode(&r); err != nil {
		panic(err)
	}
	l.n.Store(int64(r.N))
}

// proxy is a way to a broker on which everything takes a while.
type proxy struct {
	net.Listener
	takes time.Duration
	cuts  atomic.Int64 // how often its connections have been lost
	gate  sync.RWMutex // is held while nothing is carried

	mu    sync.Mutex
	conns []net.Conn
}

func newProxy(t *testing.T, to string, takes time.Duration) *proxy {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &proxy{Listener: l, takes: takes}
	var going sync.WaitGroup
	t.Cleanup(func() {
		require.NoError(t, p.Close())
		p.cut()
		going.Wait()
	})
	going.Go(func() {
		for {
			near, err := p.Accept()
			if err != nil {
				return
			}
			far, err := net.Dial("tcp", to)
			if err != nil {
				near.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, near, far)
			p.mu.Unlock()
			going.Go(func() { p.carry(near, far) })
			going.Go(func() { p.carry(far, near) })
		}
	})
	return p
}

// cut ends every connection. A new one can be made at once.
func (p *proxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cuts.Add(1)
	for _, c := range p.conns {
		c.Close()
	}
	p.conns = nil
}

// still has it carry nothing any more, and tells nobody. What is under way arrives once goOn is
// called.
func (p *proxy) still() (goOn func()) {
	p.gate.Lock()
	return p.gate.Unlock
}

func (p *proxy) pass() {
	p.gate.RLock()
	defer p.gate.RUnlock()
}

// carry has what comes from one connection arrive at the other, until either ends.
func (p *proxy) carry(to, from net.Conn) {
	defer to.Close()
	type part struct {
		data []byte
		due  time.Time
	}
	parts := make(chan part, 1000)
	go func() {
		defer close(parts)
		for {
			p.pass()
			data := make([]byte, 16<<10)
			n, err := from.Read(data)
			if err != nil {
				return
			}
			parts <- part{data[:n], time.Now().Add(p.takes)}
		}
	}()
	for next := range parts {
		time.Sleep(time.Until(next.due))
		p.pass()
		_, _ = to.Write(next.data) // which says nothing new: if this one has ended, so will from
	}
}
