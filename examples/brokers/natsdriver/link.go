package natsdriver

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"net"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
)

// The driver makes a connection, and another one once that is over. nats.go could do that by
// itself, but then it would stand between the two. It drops what it could not write and goes on,
// and nobody hears that this was a subscription. It has whoever sends something wait while it
// dials, and in the end sends what was given up long before. And after some of what a server can
// say it does not try again.

// link is a connection to a server, as nats.go reads and writes it. It is over for good once
// something could not be written, or nothing has come in on it for too long, or nothing has left. It
// has clocks of its own for that, since not every connection that a program can make knows of
// deadlines.
type link struct {
	net.Conn
	nc *nats.Conn

	quiet    *time.Timer   // ends it unless the server says something in time
	patience time.Duration // how long it may be silent
	late     atomic.Bool   // it had next to no time left as of the last look
	stuck    *time.Timer   // ends it unless the network takes what is being written
	taking   time.Duration // how long that may take
	up       atomic.Bool   // the two are connected, and that counts
	broken   atomic.Bool   // something could not be written, and so nothing is any more

	begun time.Time
	last  atomic.Int64 // when the server said something last, in nanoseconds since then
	held  atomic.Int64 // how many of them it has been since that what was written had to wait
	since atomic.Int64 // when the network was given what it has yet to take, or 0 if there is nothing

	sent atomic.Bool // a message or an answer has left on it

	writing chan struct{} // taken while something is written
	ending  sync.Once
	over    chan struct{} // closed once it is
	err     error         // why, if the driver has found out
	told    chan struct{} // closed once nats.go has nothing more to tell of it
	out     error         // that the server takes the program no longer, if nats.go has told so by then

	// The mu of the driver guards the rest.

	// come are those that the server has been told of since it was asked last, and latest those that
	// it has answered for then, until others come. asking says that there is a goroutine that asks it,
	// and unsure that it has refused somebody, and not who.
	come, latest []*listener
	asking       bool
	unsure       bool

	// heard is what nats.go had for its last error when the server was asked, and what has gone wrong since,
	// as far as it has passed that on. It does not keep all of it as its last error: kept is the last one
	// that it does, and has passed on.
	heard   []error
	kept    error
	hearing chan struct{} // has room for one, which says that there is something new
}

// newLink returns a link that is over unless the two are connected within so long.
func (c *conn) newLink(raw net.Conn, timeout time.Duration) *link {
	k := &link{
		Conn: raw, patience: c.patience, taking: c.taking, begun: time.Now(),
		writing: make(chan struct{}, 1), over: make(chan struct{}), told: make(chan struct{}),
		hearing: make(chan struct{}, 1),
	}
	k.quiet = time.AfterFunc(math.MaxInt64, k.look)
	k.stuck = time.AfterFunc(math.MaxInt64, k.wait)
	k.quiet.Reset(timeout) // now that the two find it
	return k
}

// moment is how long before its time is up a link is looked at. That it is counts only if there was next
// to none left by then. Otherwise it is this program that has stood still, such as on a machine that did.
// It has yet to read what has come, or to ask, or to find that something has left.
func moment(of time.Duration) time.Duration { return min(of/4, 500*time.Millisecond) }

// look ends k if the server has been silent for too long, or looks again when it may have been. As long
// as all is well there is always more than a moment left, since the server is asked at least twice in
// that time.
func (k *link) look() {
	if !k.up.Load() {
		_ = k.end(nats.ErrTimeout)
		return
	}
	switch left, moment := k.left(), moment(k.patience); {
	case left > moment:
		k.late.Store(false)
		k.quiet.Reset(left - moment)
	case !k.late.Swap(true):
		k.quiet.Reset(moment)
	case left > 0: // since what was written meanwhile had to wait
		k.quiet.Reset(left)
	default:
		_ = k.end(nats.ErrStaleConnection)
	}
}

// wait ends k if the network still has not taken in a moment what is being written now. That something
// comes in says nothing of that. It may be the next piece by now, which has just begun.
func (k *link) wait() {
	since, moment := k.since.Load(), moment(k.taking)
	select {
	case <-time.After(moment):
	case <-k.over:
	}
	if since > 0 && k.since.Load() == since && time.Duration(k.now()-since) > k.taking-moment {
		_ = k.end(errors.New("the network takes nothing any more"))
	}
}

func (k *link) now() int64 { return int64(time.Since(k.begun)) }

// underway is how long it takes at most until the server has read what the system still has. A network
// that needs longer for so little can be taken for one that stands still.
const underway = 5 * time.Second

// left returns how long the server has left to say something. It answers a ping once it has read what
// was sent before. If that had to wait here, so did the ping, and it may well wait as long again on
// its way, but for no more than underway.
func (k *link) left() time.Duration {
	held := time.Duration(k.held.Load())
	return k.patience + held + min(held, underway) - time.Duration(k.now()-k.last.Load())
}

// Read implements [net.Conn]. As nats.go sends a ping now and then, a server that is there does say
// something. That counts as soon as it has come: nats.go may have to wait for what is being written
// before it reads on.
func (k *link) Read(data []byte) (int, error) {
	n, err := k.Conn.Read(data)
	// In this order, or for a moment the server would seem to have been silent for all that time.
	k.last.Store(k.now())
	k.held.Store(0)
	return n, err
}

// piece is how many bytes are written at once, for each of which the network has as long as taking says.
const piece = 64 << 10

// Write implements [net.Conn]. What takes longer than a millisecond had to wait until the network
// took it.
//
// If it fails, the server may have said why before it ended the connection, such as that this is too large.
// nats.go reads that once it has returned, unless it is told that a part of this has left. So k is over a
// moment later.
func (k *link) Write(data []byte) (written int, err error) {
	k.writing <- struct{}{}
	defer func() { <-k.writing }()
	if k.broken.Load() {
		return 0, nats.ErrConnectionClosed
	}
	for part := range slices.Chunk(data, piece) {
		begun := max(k.now(), 1)
		k.since.Store(begun)
		if k.up.Load() && k.taking > 0 {
			k.stuck.Reset(k.taking - moment(k.taking))
		}
		n, err := k.Conn.Write(part)
		k.stuck.Stop()
		k.since.Store(0)
		written += n
		if err != nil && k.isOver() {
			return written, cmp.Or(k.err, err)
		}
		if err != nil {
			k.broken.Store(true)
			time.AfterFunc(100*time.Millisecond, func() { _ = k.end(err) })
			return 0, err
		}
		if waited := k.now() - max(begun, k.last.Load()); waited > int64(time.Millisecond) {
			k.held.Add(waited)
		}
	}
	return written, nil
}

// SetDeadline implements [net.Conn]. nats.go sets one to connect by, and none once it has.
func (k *link) SetDeadline(t time.Time) error {
	err := k.Conn.SetDeadline(t)
	if t.IsZero() {
		k.up.Store(true)
		if k.patience > 0 {
			k.quiet.Reset(k.patience)
		} else {
			k.quiet.Stop() // since nobody asks the server whether it is there
		}
	}
	return err
}

// Close implements [net.Conn].
func (k *link) Close() error { return k.end(nil) }

// end returns once the connection is closed, whoever has done that.
func (k *link) end(why error) (err error) {
	k.ending.Do(func() {
		k.err = why
		k.quiet.Stop()
		k.stuck.Stop()
		close(k.over)
		if why != nil || k.broken.Load() {
			abandon(k.Conn)
		}
		err = k.Conn.Close()
	})
	return err
}

// abandon has the system forget what it has yet to send. It would go on trying for a minute or more, and
// what gets there then would come after what has been sent since.
func abandon(conn net.Conn) {
	switch c := conn.(type) {
	case interface{ SetLinger(sec int) error }:
		_ = c.SetLinger(0)
	case interface{ NetConn() net.Conn }: // that which it goes by, as when it is encrypted
		abandon(c.NetConn())
	}
}

// why returns why k is over, once nats.go has told of that. By itself nats.go only goes on to say how the
// connection has ended, even if the server has said before that it does not take the program any more.
func (k *link) why(nc *nats.Conn) error {
	return cmp.Or(k.out, k.err, nc.LastError(), nats.ErrDisconnected)
}

func (k *link) isOver() bool {
	select {
	case <-k.over:
		return true
	default:
		return false
	}
}

// idle waits until nothing is being written, or until ctx ends, and returns why nothing can be. nats.go
// writes something of its own now and then, and would have whoever writes meanwhile wait for that,
// whatever ctx says.
func (k *link) idle(ctx context.Context) error {
	select {
	case k.writing <- struct{}{}:
		<-k.writing
	case <-ctx.Done():
	}
	if k.isOver() { // since what was being written could not be
		return nats.ErrDisconnected
	}
	return ctx.Err() // which may have ended even if it was its turn as well
}

// listener is somebody who has subscribed, and is told whether that is of any use.
type listener struct {
	subject, queue string
	receive        func(k *link, m *nats.Msg)
	interested
	sub *nats.Subscription // on the last link that was told of it. It is for run alone.

	// The mu of the driver guards the rest.

	deaf    error               // why it may hear nothing: the server refuses it, or errUnanswered
	telling []func(l *listener) // what there is to tell it, of which the first is being told
}

var errUnanswered = errors.New("the server has yet to answer for the subscription")

type interested interface {
	Fail(err error)
	Recover()
}

// prepare has nats.go look at what the program says, which it does before it dials, and keeps
// that. It returns what is wrong with it, which waiting does not mend.
func (c *conn) prepare() error {
	var servers []string // that it would connect to, once it has found nothing wrong
	own := false         // the program has a way of its own to them
	// It notices a network that has gone quiet, unless the program says how soon.
	quiet := []nats.Option{nats.PingInterval(2 * time.Second), nats.FlusherTimeout(5 * time.Second)}
	_, err := nats.Connect(c.url, slices.Concat(quiet, c.opts, []nats.Option{c.steady, func(o *nats.Options) error {
		o.Timeout = cmp.Or(o.Timeout, nats.DefaultTimeout)
		c.dial, own = dial(*o), o.CustomDialer != nil || o.InProcessServer != nil
		o.SkipHostLookup, o.InProcessServer = true, nil // since c.dial does that
		c.options = *o
		o.CustomDialer = dialer{dial: func(_, address string) (net.Conn, error) {
			servers = append(servers, address)
			return nil, errors.New("this is not to connect")
		}}
		return nil
	}})...)
	if len(servers) == 0 {
		return err
	}
	if err := twice(c.options); err != nil {
		return err
	}
	var wrong error
	for _, s := range servers {
		_, port, _ := net.SplitHostPort(s) // since nats.go adds one if there is none
		if n, _ := net.LookupPort("tcp", port); n != 0 || own {
			return nil // one is enough
		}
		wrong = errors.Join(wrong, fmt.Errorf("nobody can be reached at %q: there is no such port", s))
	}
	return wrong
}

// twice returns an error if the program says in two ways who it is, whichever server it connects to. nats.go
// finds that only once it is connected, and then each time.
func twice(o nats.Options) (err error) {
	for _, server := range o.Servers {
		_, rest, _ := strings.Cut(server, "://")
		u, _ := url.Parse("//" + cmp.Or(rest, server)) // which nats.go has found to be an address
		_, password := u.User.Password()
		switch {
		case u.User == nil && o.UserInfo != nil && o.User+o.Password != "":
			err = nats.ErrUserInfoAlreadySet
		case u.User != nil && !password && o.TokenHandler != nil: // since that is a token
			err = nats.ErrTokenAlreadySet
		default:
			return nil // one is enough
		}
	}
	return err
}

// steady is a [nats.Option] with what the driver relies on.
func (c *conn) steady(o *nats.Options) error {
	o.AllowReconnect, o.RetryOnFailedConnect = false, false
	// It writes what it is given, and so whoever gives it that knows whether it has.
	o.WriteBufferSize = 1
	// It sends pings, and leaves it to the link to say when the server has gone. By itself it counts
	// those without an answer, and on a slow network they may still be on their way.
	c.patience = o.PingInterval * time.Duration(min(cmp.Or(o.MaxPingsOut, nats.DefaultMaxPingOut), 1000)+1)
	c.taking, o.FlusherTimeout, o.MaxPingsOut = o.FlusherTimeout, 0, math.MaxInt
	// What one connection hears of other servers is not known to the next.
	o.IgnoreDiscoveredServers = true
	c.quiet, o.NoCallbacksAfterClientClose = o.NoCallbacksAfterClientClose, false // or it does not say when it is done
	if o.AsyncErrorCB == nil {
		o.AsyncErrorCB = complain
	}
	// It calls all of them on one goroutine, and one of the program's may take its time.
	for kind, cb := range map[string]*nats.ConnHandler{
		"connected": &o.ConnectedCB, "disconnected": &o.DisconnectedCB, "lame duck": &o.LameDuckModeHandler,
	} {
		if of := *cb; of != nil {
			*cb = func(nc *nats.Conn) { c.report(notice{kind: kind, tell: func(int) { of(nc) }}) }
		}
	}
	if of := o.DisconnectedErrCB; of != nil {
		o.DisconnectedErrCB = func(nc *nats.Conn, err error) {
			c.report(notice{kind: "disconnected", tell: func(int) { of(nc, err) }})
		}
	}
	return nil
}

// complain prints what goes wrong, as nats.go does if the program has no handler for that.
func complain(_ *nats.Conn, sub *nats.Subscription, err error) {
	if sub != nil {
		err = fmt.Errorf("%w for subscription on %q", err, sub.Subject)
	}
	_, _ = fmt.Fprintln(os.Stderr, err)
}

// notice is something that a handler of the program is told.
type notice struct {
	kind   string // the same for all that one handler is told
	missed int    // how many of its kind have come since the last one that the handler was told
	tell   func(missed int)
}

// most is how many of them wait at most for a program that takes longer to hear of one than it takes
// until the next, and kinds is how many kinds there are.
const most, kinds = 1000, 4

// report has the program told something by a goroutine of its own, after what there was before. If there
// is only room left for one of each other kind, the last of its own makes way for it. So the program
// hears what became of the connection in the end, whatever else it misses. Once it closes it is told only
// the last of all, or Close would wait until it has caught up.
func (c *conn) report(n notice) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing {
		if c.notices = nil; c.quiet {
			return
		}
	}
	if len(c.notices) > most-kinds {
		for i, last := range slices.Backward(c.notices) {
			if last.kind == n.kind {
				n.missed = last.missed + 1
				c.notices = slices.Delete(c.notices, i, i+1)
				break
			}
		}
	}
	c.notices = append(c.notices, n)
	if !c.reporting {
		c.reporting = true
		c.working.Go(func() {
			for n, ok := c.reported(); ok; n, ok = c.reported() {
				n.tell(n.missed)
			}
		})
	}
}

// reported returns what the program is to be told next, if there is anything.
func (c *conn) reported() (n notice, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.notices) == 0 {
		c.reporting = false
		return n, false
	}
	n, c.notices[0] = c.notices[0], n // or it would be kept for as long as others wait
	c.notices = c.notices[1:]
	return n, true
}

// dial returns how o has the program connect to an address. It does what nats.go would, but gives
// up when ctx ends.
func dial(o nats.Options) func(ctx context.Context, network, address string) (net.Conn, error) {
	if s := o.InProcessServer; s != nil {
		return func(ctx context.Context, _, _ string) (net.Conn, error) { return within(ctx, s.InProcessConn) }
	}
	return func(ctx context.Context, network, address string) (conn net.Conn, err error) {
		servers := []string{address}
		if !o.SkipHostLookup { // a name can be that of several
			if found := lookup(ctx, o.Timeout, address); len(found) > 0 {
				servers = found
			} // or whoever dials says why there are none, or knows better
		}
		if !o.NoRandomize {
			rand.Shuffle(len(servers), func(i, j int) { servers[i], servers[j] = servers[j], servers[i] })
		}
		for _, server := range servers {
			if conn, err = one(ctx, &o, len(servers), network, server); err == nil {
				break
			}
		}
		return conn, err
	}
}

// lookup returns the addresses of the servers that have the name in address.
func lookup(ctx context.Context, timeout time.Duration, address string) (servers []string) {
	host, port, _ := net.SplitHostPort(address) // or nobody goes by that name
	ctx, done := context.WithTimeout(ctx, timeout)
	defer done()
	servers, _ = net.DefaultResolver.LookupHost(ctx, host)
	for i, s := range servers {
		servers[i] = net.JoinHostPort(s, port)
	}
	return servers
}

// room is how many bytes the system is to keep of what is written. Left to itself, it comes to keep
// megabytes. On a slow network a ping behind those takes longer than a server has to answer it.
const room = 128 << 10

// one connects to a server, which is one of so many.
func one(ctx context.Context, o *nats.Options, of int, network, server string) (net.Conn, error) {
	if d := o.CustomDialer; d != nil { // which may have a DialContext as well that is none of the program's
		return within(ctx, func() (net.Conn, error) { return d.Dial(network, server) })
	}
	d := net.Dialer{Timeout: o.Timeout}
	if o.Dialer != nil { // which is deprecated, but nats.go takes it
		d = *o.Dialer
	}
	d.Timeout /= time.Duration(of) // or one that is not there may take all of it
	if o.AllowMultipathTCP != nil {
		d.SetMultipathTCP(*o.AllowMultipathTCP)
	}
	conn, err := d.DialContext(ctx, network, server)
	if tcp, ok := conn.(*net.TCPConn); ok && o.Dialer == nil {
		_ = tcp.SetWriteBuffer(room)
	}
	return conn, err
}

// within has f connect, which knows of no ctx. When ctx ends it leaves f to itself, and what that
// may still come to is closed.
func within(ctx context.Context, f func() (net.Conn, error)) (net.Conn, error) {
	type outcome struct {
		conn net.Conn
		err  error
	}
	done := make(chan outcome)
	go func() {
		conn, err := f()
		select {
		case done <- outcome{conn, err}:
		case <-ctx.Done():
			if err == nil {
				_ = conn.Close()
			}
		}
	}()
	select {
	case o := <-done:
		return o.conn, o.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// dialer is a [nats.CustomDialer].
type dialer struct {
	dial func(network, address string) (net.Conn, error)
	of   nats.CustomDialer // that of the program, if it has one
}

func (d dialer) Dial(network, address string) (net.Conn, error) { return d.dial(network, address) }

// SkipTLSHandshake says whether what it dials is encrypted already, which nats.go asks.
func (d dialer) SkipTLSHandshake() bool {
	of, ok := d.of.(interface{ SkipTLSHandshake() bool })
	return ok && of.SkipTLSHandshake()
}

// run has the program connected until ctx ends. It calls tried once it has made an attempt.
func (c *conn) run(ctx context.Context, tried func()) {
	defer c.finish()
	for failed := 1; ; failed++ {
		k, err := c.connect(ctx)
		since := time.Now()
		if err == nil {
			failed = 1
			read := c.use(ctx, k, tried)
			k.nc.Close()
			<-k.told // or some of that could come after what the program is told of the next one
			if !read {
				err = k.why(k.nc)
			}
			if ctx.Err() != nil && err != nil && k.sent.Load() {
				c.lost = fmt.Errorf("the server may not have read what was sent last: %w", err)
			}
		}
		if ctx.Err() != nil {
			return
		}
		c.apart(err)
		tried()
		select {
		case <-ctx.Done():
			return
		case <-time.After(c.pause(failed) - time.Since(since)): // or at once, if it has lasted
		}
	}
}

// pause returns how long to wait until the next attempt to connect, once so many have failed.
func (c *conn) pause(failed int) time.Duration {
	if delay := c.options.CustomReconnectDelayCB; delay != nil {
		return delay(failed)
	}
	jitter := c.options.ReconnectJitter
	encrypted := strings.Contains(c.url, "tls://") || strings.Contains(c.url, "wss://") // as one says for all of them
	if encrypted || c.options.Secure || c.options.TLSConfig != nil {
		jitter = c.options.ReconnectJitterTLS
	}
	return c.options.ReconnectWait + rand.N(max(jitter, 0)+1)
}

// connect makes a connection to one of the servers.
func (c *conn) connect(ctx context.Context) (*link, error) {
	ctx, done := context.WithCancel(ctx)
	defer done() // which ends those that have come to nothing, and that nats.go may have left open
	var (
		k       *link       // the last one
		keep    func() bool // has it outlive ctx
		refused error       // why there was none the last time
	)
	o := c.options
	o.ClosedCB = func(*nats.Conn) { close(k.told) }   // which it calls last, and always
	if of := c.options.DisconnectedErrCB; of != nil { // nats.go says that it is lost, but not why
		o.DisconnectedErrCB = func(nc *nats.Conn, err error) {
			<-k.over // which it has yet to be when nats.go calls this
			if !c.isClosing() {
				err = k.why(nc)
			}
			of(nc, err)
		}
	}
	o.AsyncErrorCB = func(nc *nats.Conn, sub *nats.Subscription, err error) {
		c.hear(k, err, err == nc.LastError())
		c.report(notice{kind: "error", tell: func(missed int) {
			if missed > 0 {
				err = fmt.Errorf("%d more errors, and then: %w", missed, err)
			}
			c.options.AsyncErrorCB(nc, sub, err)
		}})
	}
	o.CustomDialer = dialer{of: c.options.CustomDialer, dial: func(network, address string) (net.Conn, error) {
		var raw net.Conn
		if raw, refused = c.dial(ctx, network, address); refused != nil {
			return nil, refused
		}
		dialed := c.newLink(raw, o.Timeout) // since nats.go sets no deadline to encrypt a websocket by
		k, keep = dialed, context.AfterFunc(ctx, func() { _ = dialed.Close() })
		return dialed, nil
	}}
	nc, err := o.Connect()
	if err != nil {
		if k != nil && k.isOver() {
			err = cmp.Or(k.err, err)
		}
		return nil, cmp.Or(refused, err) // nats.go does not say what it was if nobody was there
	}
	keep()
	c.mu.Lock()
	defer c.mu.Unlock()
	k.nc, k.kept = nc, nc.LastError() // of a server before this one, of which nobody is told
	return k, nil
}

// use has everybody subscribe who listens, for as long as k is there. It returns whether the server has read
// all that was sent by then.
func (c *conn) use(ctx context.Context, k *link, tried func()) (read bool) {
	for {
		come, gone, known := c.changes(k)
		for _, l := range gone { // before others come: a server allows only so many
			_ = l.sub.Unsubscribe() // or else k is over, or l had gone before the server was told
		}
		for _, l := range come {
			l.sub, _ = k.nc.QueueSubscribe(l.subject, l.queue, func(m *nats.Msg) { l.receive(k, m) }) // or k is over
		}
		close(known)
		c.ask(k, come, tried)
		select {
		case <-c.changing:
			continue
		case <-k.over:
		case <-ctx.Done():
			// Once the server has answered, it has read what was sent before. If the connection
			// ended while something was coming in, the rest of that would be lost.
			if c.withdraw(k); k.nc.FlushTimeout(math.MaxInt64) == nil {
				return true
			}
			<-k.over // since Close waits only for so long
		}
		return false
	}
}

// withdraw has the server send no more requests, and returns once those that it has sent are answered. It gives
// each to one program. So if the connection ended before that, whoever has sent one would wait for nothing.
func (c *conn) withdraw(k *link) {
	c.mu.Lock()
	all := slices.Collect(maps.Keys(c.listeners))
	c.mu.Unlock()
	var handed []<-chan struct{} // each is closed once nats.go has handed on the last request to a procedure
	for _, l := range all {
		if l.queue != "" && l.sub != nil { // or k is over
			last := make(chan struct{})
			l.sub.SetClosedHandler(func(string) { close(last) })
			_ = l.sub.Drain()
			handed = append(handed, last)
		}
	}
	for _, last := range handed {
		select {
		case <-last:
		case <-k.over:
			return
		}
	}
	c.handling.Wait()
}

// changes returns who has come and who has gone since it was called last, which is everybody if k
// is new, and what to close once the server has been told of them.
func (c *conn) changes(k *link) (come, gone []*listener, known chan<- struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.link != k {
		c.link, c.changed, c.known = k, slices.Collect(maps.Keys(c.listeners)), make(chan struct{})
		if i := c.inbox; i != nil { // which comes first: a server may not allow all of them
			at := slices.Index(c.changed, i.listener)
			c.changed[0], c.changed[at] = c.changed[at], c.changed[0]
		}
	}
	for _, l := range c.changed {
		if c.listeners[l] {
			come = append(come, l)
			l.deaf = errUnanswered
		} else {
			gone = append(gone, l)
		}
	}
	c.changed = nil
	if len(come) > 0 {
		k.latest = nil // since it will be them whom the server refuses
	}
	select {
	case <-c.changing: // which was to say this
	default:
	}
	return come, gone, c.known
}

// ask has the server asked for those who have come, once it has answered for those before. A
// goroutine does that until there is nobody left, and then calls asked: however many come and go,
// there is one question at a time.
func (c *conn) ask(k *link, come []*listener, asked func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k.come = append(k.come, come...)
	if !k.asking {
		k.asking = true
		c.working.Go(func() {
			for c.confirm(k) {
			}
			asked()
		})
	}
}

// confirm waits until the server has answered for those it has been told of, and has them told. It
// returns false if there was nobody to ask for, or k is over. The server reads one thing after
// another, so when it answers a flush it knows of whoever subscribed before that.
//
// Whom it refuses it says before it answers. But nats.go passes that on from one goroutine and
// the answer from another, so this one may have to wait for the other. It can only tell what it
// waits for from what came before if that is not the same error again, which some of nats.go are.
// So if anything has gone wrong it asks once more, and the other one has that long to catch up. Should
// it need longer, somebody who is refused is said to work for a moment.
func (c *conn) confirm(k *link) bool {
	c.mu.Lock()
	asked := k.come
	k.come, k.asking, k.heard = nil, len(asked) > 0, []error{k.kept}
	c.mu.Unlock()
	if len(asked) == 0 {
		return false
	}
	for range 2 {
		if k.nc.FlushTimeout(math.MaxInt64) != nil {
			return false // k is over
		}
		if k.nc.LastError() == nil {
			break
		}
	}
	for last := k.nc.LastError(); !c.answered(k, asked, last); {
		select {
		case <-k.hearing:
		case <-k.over:
			return false
		}
	}
	return true
}

// answered reports whether last has been passed on, which is what was wrong last when the server
// answered. If so, it has those of asked told that the server has not refused.
func (c *conn) answered(k *link, asked []*listener, last error) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !slices.Contains(k.heard, last) {
		return false
	}
	if c.link != k {
		return true // they have been told since that it is over
	}
	in := slices.DeleteFunc(asked, func(l *listener) bool { return l.deaf != errUnanswered })
	for _, l := range in {
		l.deaf = nil
	}
	if !k.unsure {
		k.latest = in
		c.tell(in, (*listener).Recover)
	}
	return true
}

// hear takes note of what nats.go passes on, and has those told whom the server refuses. They
// are asked for again on the next connection. If nats.go has it for its last error, that is kept.
func (c *conn) hear(k *link, err error, kept bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if kept {
		k.kept = err
	}
	if k.asking { // or nobody will ask for more than that
		k.heard = append(k.heard, err)
	}
	signal(k.hearing)
	for _, out := range []error{nats.ErrAuthorization, nats.ErrAuthExpired, nats.ErrAuthRevoked, nats.ErrAccountAuthExpired} {
		if errors.Is(err, out) {
			k.out = err
		}
	}
	if c.link != k {
		return // it is over
	}
	// If there are too many it does not say whom it refuses. So it is any of those that it has yet to
	// answer for, and nobody is said to work any more on this connection.
	tooMany := errors.Is(err, nats.ErrMaxSubscriptionsExceeded)
	k.unsure = k.unsure || tooMany
	subject := unreadable(err)
	var out []*listener
	for l := range c.listeners {
		if l.subject == subject || tooMany && l.deaf == errUnanswered {
			out = append(out, l)
		}
	}
	if tooMany { // or that it just has, if nats.go was late to pass this on
		out = append(out, slices.DeleteFunc(k.latest, func(l *listener) bool { return l.deaf != nil })...)
		k.latest = nil
	}
	for _, l := range out {
		l.deaf = err
	}
	c.fail(out, err)
}

// hears reports whether l is one whom k still brings something. What comes in just before the server
// refuses it, or before k is over, may be passed on after that has been said.
func (c *conn) hears(k *link, l *listener) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.link == k && (l.deaf == nil || l.deaf == errUnanswered || errors.Is(l.deaf, nats.ErrMaxSubscriptionsExceeded))
}

// again has l told once more that it fails, if the server has refused it. The request that has just been answered
// may have come before that and begun after it was said, and then it has said that l works.
func (c *conn) again(k *link, l *listener) {
	if c.hears(k, l) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.link == k { // or there is more to come that is said of l
		c.fail([]*listener{l}, l.deaf)
	}
}

// unreadable returns the subject that the program may not read, if that is what err says.
// nats.go has it nowhere but in the text.
func unreadable(err error) (subject string) {
	_, said, _ := strings.Cut(err.Error(), "Subscription to ")
	_, _ = fmt.Sscanf(said, "%q", &subject)
	return subject
}

// isClosing reports whether the program is about to end the connection itself.
func (c *conn) isClosing() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closing
}

// apart has everybody told that there is no connection, and why.
func (c *conn) apart(why error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	why = errors.Join(nats.ErrDisconnected, why)
	c.link, c.why = nil, why
	c.fail(slices.Collect(maps.Keys(c.listeners)), why)
}

// finish has nobody handle requests any more, nor anything sent.
func (c *conn) finish() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.link, c.why = nil, nats.ErrConnectionClosed
}

// come adds l to those who listen. It does not wait for the server.
func (c *conn) come(l *listener) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.listeners[l] = true
	if c.link == nil {
		c.fail([]*listener{l}, c.why)
	}
	c.change(l)
}

// leave takes l from them. It may be told something for a moment longer.
func (c *conn) leave(l *listener) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.listeners, l)
	c.change(l)
}

// change has the server hear of l, if there is one. mu is held.
func (c *conn) change(l *listener) {
	if c.link == nil {
		return
	}
	if len(c.changed) == 0 { // or it is told of l with the others
		c.known = make(chan struct{})
	}
	c.changed = append(c.changed, l)
	signal(c.changing)
}

// fail has each of ls told that it hears nothing, and why. What it has yet to be told is past by
// then: somebody slow to listen would hear of the present ever later. mu is held.
func (c *conn) fail(ls []*listener, why error) {
	for _, l := range ls {
		l.skip()
	}
	c.tell(ls, func(l *listener) { l.Fail(why) })
}

// skip drops what l has yet to be told, but for what it is being told. mu is held.
func (l *listener) skip() { l.telling = l.telling[:min(len(l.telling), 1)] }

// tell has f called for each of ls, after what there was to tell it before. A goroutine does that
// for each, and holds no lock: whoever is told may be busy with a message, and nobody else is to
// wait for that. mu is held.
func (c *conn) tell(ls []*listener, f func(l *listener)) {
	for _, l := range ls {
		if l.telling = append(l.telling, f); len(l.telling) > 1 {
			continue // there is a goroutine
		}
		c.working.Go(func() {
			for next := f; next != nil; next = c.told(l) {
				next(l)
			}
		})
	}
}

// told takes note that l has been told something. It returns what there is to tell it next.
func (c *conn) told(l *listener) (next func(l *listener)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if l.telling = l.telling[1:]; len(l.telling) > 0 {
		next = l.telling[0]
	}
	return next
}

// signal has c, which has room for one, say that there is something new.
func signal(c chan<- struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}
