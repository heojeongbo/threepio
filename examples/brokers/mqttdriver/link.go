package mqttdriver

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/autopaho/queue"
	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
	"github.com/eclipse/paho.golang/paho/log"
	"github.com/eclipse/paho.golang/paho/session"
	"github.com/eclipse/paho.golang/paho/session/state"
)

// The client library makes a connection, hands on what comes in on it, and makes another one once
// that is over. The driver writes what there is to write itself. The client library waits only so
// long for the broker to answer, and on a slow network an answer comes behind all that the broker
// has sent before. Nor does it say when it has written something. So a message could overtake the
// subscription of whoever is to hear what comes of it.

// link is a connection to a broker. It is over for good once something could not be written, or
// nothing has come in on it for too long, or nothing has left.
type link struct {
	net.Conn
	writing chan struct{} // that of the driver

	quiet    *time.Timer   // ends it unless the broker says something in time, and takes what it is sent
	patience time.Duration // how long it may do neither
	late     atomic.Bool   // it had next to no time left as of the last look
	up       atomic.Bool   // the two are connected, and that counts

	begun time.Time
	last  atomic.Int64 // when the broker said something last, in nanoseconds since then
	held  atomic.Int64 // how many of them it has been since that what was written had to wait
	since atomic.Int64 // when the network was given what it has yet to take, or 0 if there is nothing

	sent bool // a message or an answer has left on it. Whoever has the turn knows that.

	ending sync.Once
	over   chan struct{} // closed once it is
	err    error         // why, if anybody has found out

	restored chan struct{} // closed once the broker has been given all that is kept, or it is over

	// asked is what the broker has yet to answer, by the identifier of the packet, and what is to
	// happen once it has. The mu of the driver guards it.
	asked  map[uint16]func(answer *packets.ControlPacket)
	lastID uint16
}

// newLink returns a link that is over unless the two are connected within so long.
func newLink(conn net.Conn, writing chan struct{}, timeout time.Duration) *link {
	k := &link{
		Conn: conn, writing: writing, begun: time.Now(), over: make(chan struct{}), restored: make(chan struct{}),
		asked: map[uint16]func(*packets.ControlPacket){},
	}
	k.quiet = time.AfterFunc(math.MaxInt64, k.look)
	k.quiet.Reset(timeout) // now that look finds it
	return k
}

// watch has the link be over once the broker has been silent for so long, or has taken nothing, from now
// on.
func (k *link) watch(patience time.Duration) {
	k.patience = patience
	k.up.Store(true)
	k.quiet.Reset(patience)
}

var (
	errSilent = errors.New("nothing comes in on it any more")
	errStuck  = errors.New("nothing leaves on it any more")
)

// look ends k if the broker has been silent for too long, or has taken nothing, or looks again when that
// may be so. It counts only if there was next to no time left already a moment before. Otherwise it is
// this program that has stood still, such as on a machine that did, and it has yet to read what has come,
// or to ask, or to find that something has left. As long as all is well there is always more left, since
// the broker is asked three times in that time.
func (k *link) look() {
	if !k.up.Load() { // the two are not even connected yet
		_ = k.end(errSilent)
		return
	}
	left, why := k.left()
	switch moment := min(k.patience/4, 500*time.Millisecond); {
	case left > moment:
		k.late.Store(false)
		k.quiet.Reset(min(left, k.patience) - moment) // since what is written next may be stuck by then
	case !k.late.Swap(true):
		k.quiet.Reset(moment)
	case left > 0: // since what was written meanwhile had to wait
		k.quiet.Reset(left)
	default:
		_ = k.end(why)
	}
}

func (k *link) now() int64 { return int64(time.Since(k.begun)) }

// underway is how long it takes at most until the broker has read what the system still has. A network
// that needs longer for so little can be taken for one that stands still.
const underway = 5 * time.Second

// left returns how long the broker has left to say something, or to take what is being written if that is
// less, and why k is over if it does not. It answers a ping once it has read what was sent before. If that
// had to wait here, so did the ping, and it may well wait as long again on its way, but for no more than
// underway. That something comes in says nothing of what is to leave.
func (k *link) left() (left time.Duration, why error) {
	now, held := k.now(), time.Duration(k.held.Load())
	left = k.patience + held + min(held, underway) - time.Duration(now-k.last.Load())
	if since := k.since.Load(); since > 0 {
		if stuck := k.patience - time.Duration(now-since); stuck < left {
			return stuck, errStuck
		}
	}
	return left, errSilent
}

// Read implements [net.Conn]. As the driver sends a ping now and then, a broker that is there does
// say something. That counts as soon as it has come.
func (k *link) Read(data []byte) (int, error) {
	n, err := k.Conn.Read(data)
	// In this order, or for a moment the broker would seem to have been silent for all that time.
	k.last.Store(k.now())
	k.held.Store(0)
	if err != nil {
		_ = k.end(err)
	}
	return n, err
}

// piece is how many bytes are written at once, for each of which the network has as long as the broker has
// to say something.
const piece = 64 << 10

// Write implements [net.Conn]. Whoever calls it has the turn. What takes longer than a millisecond had
// to wait until the network took it.
func (k *link) Write(data []byte) (written int, err error) {
	for part := range slices.Chunk(data, piece) {
		begun := max(k.now(), 1)
		k.since.Store(begun)
		n, err := k.Conn.Write(part)
		k.since.Store(0)
		written += n
		if err != nil {
			k.broken(err)
			return written, err
		}
		if waited := k.now() - max(begun, k.last.Load()); waited > int64(time.Millisecond) {
			k.held.Add(waited)
		}
	}
	return written, nil
}

// broken ends k since something could not be written. The broker may have said why before it ended the
// connection, such as that this is too large. Whoever reads finds that at once, and then the end.
func (k *link) broken(err error) {
	if k.up.Load() { // and so somebody does read
		select {
		case <-k.over:
		case <-time.After(100 * time.Millisecond):
		}
	}
	_ = k.end(err)
}

// Lock takes the turn to write, and Unlock gives it back. The client library does that for what is
// left to it.
func (k *link) Lock()   { k.writing <- struct{}{} }
func (k *link) Unlock() { <-k.writing }

// Close implements [net.Conn].
func (k *link) Close() error { return k.end(nil) }

// end returns once the connection is closed, whoever has done that.
func (k *link) end(why error) (err error) {
	k.ending.Do(func() {
		k.err = why
		k.quiet.Stop()
		close(k.over)
		if why != nil {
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

// lost returns why there is no connection any more, once it is over.
func (k *link) lost() error {
	<-k.over
	return errors.Join(autopaho.ConnectionDownError, k.err)
}

// pinger asks the broker now and then whether it is there. Whatever comes in says that it is, which is
// for the link to notice. The one of the client library waits for the answer itself. But that comes
// after all that the broker has sent before, such as the last message of each of many topics, and on
// a slow network that can take longer. The next connection would then begin with all of them again,
// and so would each one after it.
type pinger struct{ keepAlive uint16 }

// Run implements [paho.Pinger]. A broker waits for one and a half times what it is told, and the
// driver waits as long for the broker.
func (p pinger) Run(ctx context.Context, conn net.Conn, keepAlive uint16) error {
	if keepAlive == 0 || keepAlive > p.keepAlive { // which is what the broker says, if it does
		keepAlive = p.keepAlive
	}
	every := time.Duration(keepAlive) * time.Second / 2
	conn.(*link).watch(3 * every)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(every):
		}
		if _, err := packets.NewControlPacket(packets.PINGREQ).WriteTo(conn); err != nil {
			return err
		}
	}
}

// PacketSent, PacketReceived, PingResp and SetDebug implement [paho.Pinger].
func (pinger) PacketSent()         {}
func (pinger) PacketReceived()     {}
func (pinger) PingResp()           {}
func (pinger) SetDebug(log.Logger) {}

// witness is a [session.SessionManager], since the client library tells that what it does not tell the
// driver: what the broker answers, and why it ends a connection.
type witness struct {
	session.SessionManager
	d *mqtt
	k *link // the client library is done with one before it begins with the next
}

// ConAckReceived implements [session.SessionManager].
func (w *witness) ConAckReceived(conn io.Writer, who *packets.Connect, broker *packets.Connack) error {
	w.k = conn.(*link)
	return w.SessionManager.ConAckReceived(conn, who, broker)
}

// PacketReceived implements [session.SessionManager].
func (w *witness) PacketReceived(p *packets.ControlPacket, to chan<- *packets.Publish) error {
	if p.Type != packets.SUBACK && p.Type != packets.UNSUBACK {
		return w.SessionManager.PacketReceived(p, to)
	}
	w.d.hear(w.k, p)
	return nil
}

// errBlames is why a connection is over if the broker has ended it for something that it was sent.
var errBlames = errors.New("the broker does not take something that it was sent")

// ConnectionLost implements [session.SessionManager]. It is given what the broker has said, if it has.
func (w *witness) ConnectionLost(p *packets.Disconnect) error {
	if p != nil {
		why := errors.New(cmp.Or(p.Properties.ReasonString, p.Reason()))
		switch p.ReasonCode {
		case packets.DisconnectUnspecifiedError, packets.DisconnectMalformedPacket, packets.DisconnectProtocolError,
			packets.DisconnectImplementationSpecificError, packets.DisconnectNotAuthorized, packets.DisconnectTopicNameInvalid,
			packets.DisconnectTopicAliasInvalid, packets.DisconnectPacketTooLarge, packets.DisconnectQuotaExceeded,
			packets.DisconnectPayloadFormatInvalid, packets.DisconnectRetainNotSupported, packets.DisconnectQoSNotSupported:
			why = fmt.Errorf("%w: %w", errBlames, why)
		}
		_ = w.k.end(why)
	}
	return w.SessionManager.ConnectionLost(p)
}

// soon is how long Open waits for a connection if the program does not say how long that may take. The attempt goes
// on after that.
const soon = 2 * time.Second

// Open implements [driver.Driver]. It waits for the first attempt to connect, so that a
// program can send and call right away, but not for one that succeeds.
func (d *mqtt) Open(ctx context.Context) (err error) {
	cfg := d.settings()
	if d.cfg.AttemptConnection == nil {
		if err := unusable(cfg.ServerUrls); err != nil {
			return err
		}
	}
	tried := make(chan struct{})
	d.tried = sync.OnceFunc(func() { close(tried) })
	if d.conn, err = autopaho.NewConnection(context.Background(), cfg); err != nil {
		return err
	}
	running, cancel := context.WithCancel(context.Background())
	d.cancel = cancel
	d.working.Go(func() { d.run(running) })
	if d.cfg.ConnectTimeout == 0 {
		defer time.AfterFunc(soon, func() {
			if !d.connects() {
				d.tried()
			}
		}).Stop()
	}
	select {
	case <-tried:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// settings returns what the program says of its connections, with what the driver relies on. The
// client library calls all that is in there for a connection from one goroutine.
func (d *mqtt) settings() autopaho.ClientConfig {
	cfg := d.cfg
	if len(cfg.ServerUrls) == 0 {
		cfg.ServerUrls = cfg.BrokerUrls // which is what they were called once
	}
	cfg.ConnectTimeout = cmp.Or(cfg.ConnectTimeout, 10*time.Second) // which is what the client library says as well
	cfg.PacketTimeout = cmp.Or(cfg.PacketTimeout, 10*time.Second)
	cfg.KeepAlive = cmp.Or(cfg.KeepAlive, 5) // or nobody notices a network that has gone quiet
	cfg.PingHandler = pinger{cfg.KeepAlive}
	cfg.SessionExpiryInterval = 0
	cfg.Session = &witness{SessionManager: state.NewInMemory(), d: d}
	cfg.OnPublishReceived = []func(paho.PublishReceived) (bool, error){d.received}
	if cfg.AuthHandler == nil {
		cfg.AuthHandler = nothing{}
	}
	if cfg.Queue == nil {
		cfg.Queue = nothing{}
	}

	var trying *url.URL
	build := cfg.ConnectPacketBuilder
	cfg.ConnectPacketBuilder = func(who *paho.Connect, u *url.URL) (*paho.Connect, error) {
		trying = u
		if build != nil {
			var err error
			if who, err = build(who, u); err != nil {
				return nil, err
			}
		}
		return afresh(who), nil
	}
	connect := cfg.AttemptConnection
	if connect == nil {
		connect = dial
	}
	cfg.AttemptConnection = func(ctx context.Context, cfg autopaho.ClientConfig, u *url.URL) (net.Conn, error) {
		conn, err := connect(ctx, cfg, u)
		if err != nil {
			return nil, err
		}
		k := newLink(conn, d.writing, cfg.ConnectTimeout)
		d.mu.Lock()
		defer d.mu.Unlock()
		d.made = k
		return k, nil
	}
	failed := 0
	cfg.OnConnectError = func(err error) {
		if refused := new(autopaho.ConnackError); !errors.As(err, &refused) { // or it says the address, with a password that is in there
			err = fmt.Errorf("failed to connect to %s: %w", trying.Redacted(), errors.Unwrap(err))
		}
		d.apart(err)
		if failed++; failed >= len(cfg.ServerUrls) { // each of them has been tried
			d.tried()
		}
	}
	var since time.Time // there is a connection, or was
	cfg.OnConnectionUp = func(_ *autopaho.ConnectionManager, ack *paho.Connack) {
		since = time.Now()
		d.connected(ack.Properties)
		time.AfterFunc(cfg.PacketTimeout, d.tried) // since a broker may never answer
	}
	cfg.OnConnectionDown = func() bool {
		d.apart(d.latest().lost())
		d.tried()
		return true
	}

	// The client library waits between two attempts if the first has failed. If it has not, it
	// connects again at once, however soon that connection is over. That is so each time if two
	// programs go by one name, since a broker then ends the connection of the other one.
	pause := cfg.ReconnectBackoff
	if pause == nil {
		pause = autopaho.NewConstantBackoff(cmp.Or(cfg.ConnectRetryDelay, 10*time.Second))
	}
	cfg.ReconnectBackoff = func(attempt int) time.Duration {
		if attempt > 0 {
			return pause(attempt)
		}
		return max(pause(0), pause(1)-time.Since(since))
	}
	return cfg
}

// nothing is what the client library is given where the program has nothing for it.
type nothing struct{}

// Authenticate implements [paho.Auther]. Without one, the client library panics if a broker has let the program in
// and names the method. If the broker asks for more than the CONNECT has said, there is no more.
func (nothing) Authenticate(asks *paho.Auth) *paho.Auth {
	return &paho.Auth{ReasonCode: asks.ReasonCode, Properties: &paho.AuthProperties{AuthMethod: asks.Properties.AuthMethod}}
}

// Authenticated implements [paho.Auther].
func (nothing) Authenticated() {}

// Wait implements [queue.Queue]. The one of the client library keeps something of each connection.
func (nothing) Wait() chan struct{} { return nil }

// Enqueue and Peek implement [queue.Queue].
func (nothing) Enqueue(io.Reader) error    { return errors.ErrUnsupported }
func (nothing) Peek() (queue.Entry, error) { return nil, queue.ErrEmpty }

// afresh returns what the program says as it connects, but for the session. That is to end with the connection, and
// none to be there from before: a broker would go on to send for it, or not let in a program without a name.
func afresh(who *paho.Connect) *paho.Connect {
	own := *who
	own.CleanStart = true
	if own.Properties != nil {
		with := *own.Properties
		with.SessionExpiryInterval = nil
		own.Properties = &with
	}
	return &own
}

// Close implements [driver.Driver]. It waits until the broker has read what was sent, but for no longer
// than underway, and returns an error if it may not have.
func (d *mqtt) Close() error {
	if d.cancel == nil {
		return nil // it has not been opened
	}
	d.mu.Lock()
	d.closing, d.last = true, d.link
	d.mu.Unlock()
	d.cancel()
	late := time.AfterFunc(underway, func() {
		if k := d.latest(); k != nil {
			_ = k.end(errors.New("the broker does not read what it was sent")) // whatever is waiting for it
		}
	})
	defer late.Stop()
	<-d.conn.Done()
	if k := d.latest(); k != nil {
		_ = k.Close() // since the client library does not if the program has it send no DISCONNECT
	}
	d.working.Wait()
	clear(d.kept) // the program may hold on to what it has declared, and that to the driver
	return d.lost
}

// leave ends the connection once the broker has read all that was sent, and returns what may be lost all the same.
// If there is another connection by now, it has come too late for that.
func (d *mqtt) leave() error {
	var unread, unsent error
	if k := d.last; k != nil {
		<-k.restored
		d.withdraw(k)
		if sent, read := d.flush(k); sent && !read {
			unread = fmt.Errorf("the broker may not have read what was sent last: %w", k.lost())
		}
	}
	d.writing <- struct{}{}
	for topic, m := range d.kept {
		if m.on == nil {
			unsent = fmt.Errorf("no broker has got the last message of %q", topic) // nor perhaps of others
		}
	}
	<-d.writing
	_ = d.conn.Disconnect(context.Background())
	return errors.Join(unread, unsent)
}

// withdraw has the broker send nothing more, and returns once what it has sent before is answered. If the connection
// ended while something was coming in, the rest of that would be lost.
func (d *mqtt) withdraw(k *link) {
	d.writing <- struct{}{}
	var out bytes.Buffer
	d.mu.Lock()
	for _, s := range d.asked {
		k.unsubscribe(s.options.Topic, &out)
	}
	d.mu.Unlock()
	_, _ = k.Write(out.Bytes())
	<-d.writing
	d.flush(k)
	d.mu.Lock()
	d.changed = nil
	d.forgotten() // so that what may still arrive is for nobody
	d.mu.Unlock()
	d.handling.Wait()
}

// connects reports whether there is a connection.
func (d *mqtt) connects() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.link != nil
}

// latest returns the last connection that was made, or nil.
func (d *mqtt) latest() *link {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.made
}

// connected has the broker told everything. It takes the turn, which restore gives back.
func (d *mqtt) connected(takes *paho.ConnackProperties) {
	d.writing <- struct{}{}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closing {
		<-d.writing
		return
	}
	k, careful := d.made, d.blamed
	d.link, d.down, d.blamed, d.takes = k, nil, false, takes
	d.changed = slices.Clone(d.subs)
	signal(d.changing)
	d.working.Go(func() { d.restore(k, careful) })
}

// apart tells whoever listens that there is no connection, and why.
func (d *mqtt) apart(why error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.link, d.down, d.changed, d.owes = nil, why, nil, false
	d.blamed = d.blamed || errors.Is(why, errBlames)
	d.forgotten()
	for _, s := range d.subs {
		s.Fail(why)
	}
}

// forgotten is for when the broker has forgotten all that it was asked for.
func (d *mqtt) forgotten() {
	for _, s := range d.subs {
		d.forget(s)
	}
}

// forget is for when the broker sends nothing more for s. What came last may no longer be
// the last when somebody wants it again, and the broker sends that then.
func (d *mqtt) forget(s *subscription) {
	delete(d.asked, s.id)
	s.confirmed = false
	clear(s.last)
}

// change has the broker hear that somebody has come or gone, if there is one. mu is held.
func (d *mqtt) change(s *subscription) {
	if d.link != nil { // or the next one hears of everybody
		d.changed = append(d.changed, s)
		signal(d.changing)
	}
}

// run has the broker told whatever there is to tell, until ctx ends.
func (d *mqtt) run(ctx context.Context) {
	defer func() { d.lost = d.leave() }()
	for {
		select {
		case <-ctx.Done():
			return
		case <-d.changing:
		}
		d.writing <- struct{}{}
		_, _ = d.tell()
		<-d.writing
	}
}

// tell has the broker hear of whoever has come or gone. It returns the connection, or why there is
// none. Whoever has the turn calls it before they write anything, so nothing overtakes a subscription
// that was there before.
func (d *mqtt) tell() (*link, error) {
	var out bytes.Buffer
	d.mu.Lock()
	k, down := d.link, d.down
	for len(d.changed) > 0 && d.ask(k, d.changed[0], &out) {
		d.changed = d.changed[1:]
	}
	if d.settled(k) && d.owes {
		d.remind(k, &out)
	}
	d.mu.Unlock()
	if out.Len() > 0 {
		_, _ = k.Write(out.Bytes()) // or it is over
	}
	return k, down
}

// settled reports whether there is nothing left for the broker to answer, and has Open return then. mu
// is held.
func (d *mqtt) settled(k *link) bool {
	if k == nil || len(k.asked) > 0 {
		return false
	}
	d.tried()
	return true
}

// ask adds to out what there is to ask the broker for s. It returns false if the broker has to answer
// something else first. mu is held.
func (d *mqtt) ask(k *link, s *subscription, out *bytes.Buffer) bool {
	asked := d.asked[s.id] == s
	if s.wanted == asked {
		return true // since it has come and gone
	}
	if asked {
		if !k.unsubscribe(s.options.Topic, out) {
			return false
		}
		d.forget(s)
		return true
	}
	number, id := k.free(), d.unused()
	if number == 0 {
		return false
	}
	packet := request(number, id, s.options)
	if why := d.lacks(s.options.Topic, len(packet)); why != nil {
		s.Fail(why)
		return true
	}
	out.Write(packet)
	d.lastID, s.id, d.asked[id] = id, id, s
	d.owes = d.owes || s.last != nil
	k.asked[number] = func(answer *packets.ControlPacket) {
		if ack, ok := answer.Content.(*packets.Suback); ok && d.asked[id] == s { // or nobody wants it any more
			d.answered(s, ack)
		}
	}
	return true
}

// remind adds to out that the broker is asked for a topic once more, so that it sends what it holds back.
// If something else is still waiting for the network when Mosquitto is asked for a topic, it sends the
// last message of that only with whatever comes next, which may be nothing for good. By now nothing is
// waiting. mu is held.
func (d *mqtt) remind(k *link, out *bytes.Buffer) {
	d.owes = false
	for id, s := range d.asked {
		if s.last != nil {
			number, options := k.free(), s.options
			options.RetainHandling = 2 // nothing that it has sent already
			out.Write(request(number, id, options))
			k.asked[number] = func(*packets.ControlPacket) {} // since it has answered for this topic
			return
		}
	}
}

// request returns the packet that asks the broker for something. It answers with the number, and puts
// the id on all that it sends for this.
func request(number uint16, id int, options packets.SubOptions) []byte {
	packet, _ := encode(&packets.Subscribe{
		PacketID:      number,
		Properties:    &packets.Properties{SubscriptionIdentifier: &id},
		Subscriptions: []packets.SubOptions{options},
	}, 0) // which MQTT has room for, since it has a name for it
	return packet
}

// unused returns an identifier for a subscription, of which MQTT has so many. mu is held.
func (d *mqtt) unused() int {
	const many = 268_435_455
	id := d.lastID%many + 1
	for d.asked[id] != nil {
		id = id%many + 1
	}
	return id
}

// answered has the listener of s told what the broker says of it. mu is held.
func (d *mqtt) answered(s *subscription, ack *packets.Suback) {
	refused := slices.IndexFunc(ack.Reasons, func(reason byte) bool { return reason >= 0x80 })
	if refused >= 0 {
		d.forget(s)
		s.Fail(fmt.Errorf("the broker refuses it: %s", cmp.Or(ack.Properties.ReasonString, ack.Reason(refused))))
		return
	}
	s.confirmed = true
	s.Recover()
}

// lacks returns why the broker is not to be asked for a topic, as far as it has said what it has. It
// would end the connection, and so each one after that. mu is held.
func (d *mqtt) lacks(topic string, size int) error {
	switch {
	case !d.takes.SubIDAvailable:
		return errors.New("the broker does not say for which subscription it sends something")
	case !d.takes.WildcardSubAvailable && strings.ContainsAny(topic, "+#"):
		return errors.New("the broker knows no patterns")
	case !d.takes.SharedSubAvailable && strings.HasPrefix(topic, shared):
		return errors.New("the broker does not share requests out among those who serve them")
	}
	return d.tooLarge(size)
}

// hear takes note of what the broker answers.
func (d *mqtt) hear(k *link, answer *packets.ControlPacket) {
	d.mu.Lock()
	defer d.mu.Unlock()
	number := answer.PacketID()
	if then := k.asked[number]; then != nil { // or nobody has asked
		delete(k.asked, number)
		then(answer)
	}
	if d.settled(k) && d.owes || len(d.changed) > 0 {
		signal(d.changing) // since that may have had to wait for this
	}
}

// roundTrip is the number with which the broker is asked whether it has read what was written.
const roundTrip = 1

// free returns a number for something else to ask the broker, or 0 if it has to answer something first.
// The mu of the driver is held.
func (k *link) free() uint16 {
	if len(k.asked) >= math.MaxUint16-roundTrip {
		return 0
	}
	for {
		if k.lastID++; k.lastID > roundTrip && k.asked[k.lastID] == nil {
			return k.lastID
		}
	}
}

// unsubscribe adds to out that the broker need not send for a topic any more. It returns false if the
// broker has to answer something else first. The mu of the driver is held.
func (k *link) unsubscribe(topic string, out *bytes.Buffer) bool {
	number := k.free()
	if number == 0 {
		return false
	}
	packet, _ := encode(&packets.Unsubscribe{PacketID: number, Topics: []string{topic}}, 0)
	out.Write(packet)
	k.asked[number] = func(*packets.ControlPacket) {} // whatever it says to that
	return true
}

// inquire asks the broker whether it has read what was written, and returns what waits until it has said so, or
// returns false if k is over before that. Whoever calls it has the turn.
func (d *mqtt) inquire(k *link) (confirmed func() bool) {
	answered := make(chan struct{})
	d.mu.Lock()
	k.asked[roundTrip] = func(*packets.ControlPacket) { close(answered) }
	d.mu.Unlock()
	// Nobody reads this, and the broker has to say so.
	packet, _ := encode(&packets.Unsubscribe{PacketID: roundTrip, Topics: []string{requests}}, 0)
	_, _ = k.Write(packet)
	return func() bool {
		select {
		case <-answered:
			return true
		case <-k.over:
			return false
		}
	}
}

// flush waits until the broker has read what was written, and returns false for read if k is over before that. It
// says as well whether a message or an answer was among that. It does not wait in its turn, since the client library
// may have to answer something before it reads on.
func (d *mqtt) flush(k *link) (sent, read bool) {
	d.writing <- struct{}{}
	sent, confirmed := k.sent, d.inquire(k)
	<-d.writing
	return sent, confirmed()
}

// restore gives the broker what is kept, and the turn back that connected has taken. What was sent while there was
// no connection goes first, in that order, or what is sent from now on would overtake it. And a broker that was
// started again knows nothing any more. But others have their turn in between the rest, or on a slow network they
// would have to wait for all of it.
func (d *mqtt) restore(k *link, careful bool) {
	defer close(k.restored)
	defer func() { <-d.writing }()
	var first, rest []string
	for topic, m := range d.kept {
		if m.on == nil {
			first = append(first, topic)
		} else {
			rest = append(rest, topic)
		}
	}
	slices.SortFunc(first, func(a, b string) int { return d.kept[a].number - d.kept[b].number })
	for i, topic := range append(first, rest...) {
		if i >= len(first) {
			<-d.writing
			d.writing <- struct{}{}
		}
		_, _ = d.tell()
		if !d.repeat(k, topic, careful) {
			return
		}
	}
}

// repeat gives the broker the last message of a topic, unless k has brought it that. It returns false
// if k is over. Whoever calls it has the turn.
//
// If the broker has ended the last connection for something that it was sent, it may have been one of
// these. It does not say which, and would end each connection that begins with that. So it is to
// confirm each of them, and one that it ends the connection for instead is kept no longer.
func (d *mqtt) repeat(k *link, topic string, careful bool) bool {
	m := d.kept[topic]
	if m.Publish == nil || m.on == k {
		return true
	}
	packet, _ := encode(m.Packet(), len(m.Payload)) // which has been possible before
	if d.refusal(m.Publish, len(packet)) != nil {
		return true // since it was sent before the broker could say so
	}
	if careful && !d.inquire(k)() {
		return false
	}
	if m.bring(k, packet) == nil && (!careful || d.inquire(k)()) {
		return true
	}
	if careful && errors.Is(k.err, errBlames) {
		d.kept[topic] = &retained{} // so that Close can say that no broker has got it
	}
	return false
}

// signal has c, which has room for one, say that there is something new.
func signal(c chan<- struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}
