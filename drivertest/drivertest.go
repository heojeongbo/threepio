// Package drivertest checks that a driver keeps what package driver says of it.
//
// A driver's own test describes how to reach it and what to send, and runs the
// suite:
//
//	func TestDriver(t *testing.T) {
//		drivertest.Suite[Reading, ValveRequest, ValveResponse]{
//			Pair:    pair, // two programs that can reach each other
//			Topic:   driver.Endpoint{Name: "temperature"},
//			Message: func(i int) *Reading { return &Reading{Celsius: float64(i)} },
//			...
//		}.Run(t)
//	}
package drivertest

import (
	"cmp"
	"context"
	"fmt"
	"reflect"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/heojeongbo/threepio/driver"
)

// Suite describes a driver to the checks: how to reach it, and what it can
// carry. M is a message, and Req and Res are a request and the response to it.
//
// What the transport cannot do is left empty. Without a Topic or a Procedure the
// checks of topics or procedures are skipped. Without Retained or Pattern the
// driver is checked to refuse such an endpoint.
//
// The names of Topic, Retained and Procedure are also used with a 2 after them, and that of
// Procedure for a topic as well, which matters to a transport that has to know its names
// beforehand. Others are only tried, and a driver may refuse them. Each of the two programs
// sends, reads, calls and serves. Where the transport settles beforehand who serves what, b
// serves Procedure, and a the one with the 2.
type Suite[M, Req, Res any] struct {
	// Pair returns two programs that can reach each other. Every check asks for
	// two new ones, declares on them, opens them and closes them.
	Pair func(t testing.TB) (a, b driver.Driver)

	// Topic is a topic that is not retained, and Message the i-th of its
	// messages, each different from the others, for i up to 200. Message 0 should have
	// nothing set, which some encodings make no bytes of. The others do best to have what the
	// program's own have that a driver can get wrong, such as a slice, and one of them to be
	// as large as those can be.
	Topic   driver.Endpoint
	Message func(i int) *M

	// Retained is a retained topic of the same messages.
	Retained driver.Endpoint

	// Delete has the last message of Retained deleted, by whatever means others have on the
	// transport. Without it that is not checked. Leave it out only if there are none.
	Delete func(t testing.TB, a, b driver.Driver)

	// Pattern is a pattern that the name of Topic matches.
	Pattern driver.Endpoint

	// Procedure is a procedure, Request the i-th request to it, each different from
	// the others, for i up to 200, and Response the answer to a request.
	Procedure driver.Endpoint
	Request   func(i int) *Req
	Response  func(req *Req) *Res

	// Equal compares two messages, two requests or two responses, given as
	// pointers. The default is reflect.DeepEqual. Protobuf messages need
	// proto.Equal, since two that are the same can differ in what they keep for
	// themselves.
	Equal func(a, b any) bool

	// Encoding has f called when the next message, request or response is encoded, and has that
	// fail with what f returns, unless it is nil. [Codec] does so for a driver that has a
	// [driver.Codec], and for others MarshalJSON of the types here, say. Without it there is no
	// check of what is given up just then, nor of what cannot be encoded.
	Encoding func(f func() error)

	// Interrupt breaks the connection between the two programs, as restarting a
	// broker between them would, and returns what mends it. One of several is
	// enough, where they have more than one. It is also called before they are
	// opened, and again once it has been mended. Mending may only make it possible to
	// connect again. Without it the checks of a lost connection are skipped.
	//
	// A transport without connections can still come to a halt, as a socket does whose
	// buffer is full. Then Interrupt is what does that.
	Interrupt func(t testing.TB, a, b driver.Driver) (mend func())

	// Patience is how long to wait for what has to happen, such as two programs
	// finding each other. The default is 10 seconds.
	Patience time.Duration

	// Settle is how long to wait to conclude that something does not happen. It
	// has to be longer than a request and its answer take, or a check can miss what is
	// wrong, and shorter than Patience. A driver that is slower than that fails no check, as
	// long as what need not wait for anybody takes it less than a tenth of Patience. The
	// default is 100 milliseconds.
	Settle time.Duration
}

// Run runs every check as a subtest of t. Do so under the race detector too, which
// sees what comes out right by luck.
func (s Suite[M, Req, Res]) Run(t *testing.T) {
	for _, c := range s.checks() {
		t.Run(c.name, func(t *testing.T) { s.try(t, c) })
	}
}

// described looks at the suite itself. What cannot be meant fails other checks too, and those do not say why.
func (p *pair[M, Req, Res]) described() {
	switch pattern := p.Pattern.Name; {
	case p.Topic.Retained:
		p.t.Fatalf("Topic is retained, which is what Retained is for")
	case p.Retained.Name != "" && !p.Retained.Retained:
		p.t.Fatalf("Retained is not retained")
	case pattern != "" && p.Topic.Name != "" && !(driver.IsPattern(pattern) && driver.Match(pattern, p.Topic.Name)):
		p.t.Fatalf("Pattern %q is no pattern that matches the name of Topic, %q", pattern, p.Topic.Name)
	}
}

// messages is how many messages a check sends, and many how many if it is to be more than wait anywhere.
const messages, many = 20, 200

type check[M, Req, Res any] struct {
	name  string
	needs driver.Endpoint // what the check is about; skipped if it has no name
	run   func(p *pair[M, Req, Res])
}

func (s Suite[M, Req, Res]) checks() []check[M, Req, Res] {
	type p = *pair[M, Req, Res]
	given := func(there bool, ep driver.Endpoint) driver.Endpoint {
		if !there {
			return driver.Endpoint{}
		}
		return ep
	}
	interrupted := func(ep driver.Endpoint) driver.Endpoint { return given(s.Interrupt != nil, ep) }
	either := cmp.Or(s.Topic, s.Procedure)
	both := given(s.Topic.Name != "", s.Procedure)
	encoded := given(s.Encoding != nil, either)
	found := given(s.Topic.Name != "", s.Pattern)
	deletable := given(s.Delete != nil, s.Retained)

	cs := []check[M, Req, Res]{
		{"the suite describes a driver", either, p.described},

		{"messages arrive in the order they were sent", s.Topic, p.order},
		{"the same message arrives as often as it is sent", s.Topic, p.sameAgain},
		{"a message is the sender's again when Send returns", s.Topic, p.ownership},
		{"messages that are sent at once all arrive, those of each sender in order", s.Topic, p.together},
		{"so do those that two programs send on one topic at once", s.Topic, p.twoSenders},
		{"two publishers of a topic in one program both work", s.Topic, p.declaredTwice},
		{"every subscription of a topic receives it", s.Topic, p.fanOut},
		{"a subscription receives its own topic only", s.Topic, p.ownTopic},
		{"names that differ are kept apart, or refused", s.Topic, p.namesApart},
		{"a sink is called by one goroutine at a time", s.Topic, p.oneAtATime},
		{"a sink that takes its time gets each message as it was sent", s.Topic, p.slowToDecode},
		{"subscriptions start and stop all at once", s.Topic, p.allAtOnce},
		{"nothing arrives once stop has returned, or is still arriving", s.Topic, p.stop},
		{"the end of one subscription is not that of another", s.Topic, p.theOtherStays},
		{"a subscription works that starts as soon as another has stopped", s.Topic, p.atOnceAgain},
		{"a late subscriber hears nothing old", s.Topic, p.nothingOld},
		{"a message nobody takes is not kept for later", s.Topic, p.nobodyKept},
		{"nor is one for a program that has yet to open", s.Topic, p.beforeOpen},
		{"the last message arrives however seldom the reader looks", s.Topic, p.seldom},
		{"and it stays the last", s.Topic, p.staysLast},
		{"how seldom one reader looks makes no difference to another", s.Topic, p.readersApart},
		{"what Send has taken arrives although the driver closes", s.Topic, p.lastMessages},
		{"a message that is given up before it leaves does not arrive", s.Topic, p.unsent},
		{"one that is given up at any moment arrives, or was not sent, and not both", s.Topic, p.sendsCutShort},
		{"what is sent or called while a message is delivered ends with its context", s.Topic, p.fromWithin},

		{"every call gets the answer to its own request", s.Procedure, p.answers},
		{"so does every call of two programs that call at once", s.Procedure, p.twoCallers},
		{"two procedures that are called at once each give their own answers", s.Procedure, p.twoProcedures},
		{"one of two programs that serve a procedure answers, also when the other one has closed", s.Procedure, p.twoServers},
		{"each request is handled once", s.Procedure, p.once},
		{"a request whose answer takes long is not sent again", s.Procedure, p.notAgain},
		{"a call nobody answers ends", s.Procedure, p.nobody},
		{"a request nobody takes is not kept for later", s.Procedure, p.notKept},
		{"a call that is given up returns, and does not say it was not sent", s.Procedure, p.givenUp},
		{"neither does one whose time is up", s.Procedure, p.deadline},
		{"one that is given up at any moment is handled, or was not sent, and not both", s.Procedure, p.callsCutShort},
		{"one that cannot be given up any more once it has left returns the answer", s.Procedure, p.seenThrough},
		{"given up at any moment, such a call returns the answer, or was not sent", s.Procedure, p.seenThroughCutShort},
		{"a call that is given up, or whose connection is lost, was not refused", s.Procedure, p.notRefused},
		{"a call that is given up just as its answer arrives holds up nothing", s.Procedure, p.givenUpLate},
		{"a request that is given up before it leaves is not handled", s.Procedure, p.unasked},
		{"an answer that is given up before it leaves does not arrive", s.Procedure, p.unanswered},
		{"a request is the caller's again when Call returns", s.Procedure, p.requestIsCallers},
		{"a request stays as it is until Handle returns", s.Procedure, p.requestStays},
		{"an error from the handler is no answer", s.Procedure, p.refusal},
		{"a slow handler holds up nothing else", s.Procedure, p.slowHandler},
		{"nor do a hundred of them", s.Procedure, p.manyAtOnce},
		{"a handler can send and call", both, p.withinHandler},
		{"a topic and a procedure of the same name are kept apart", both, p.sameName},
		{"an answer goes to nobody but the caller", both, p.answerPlane},
		{"what was answered arrives although the driver closes", s.Procedure, p.lastAnswers},
		{"no request arrives once Close has returned", s.Procedure, p.noneAfterClose},

		{"what is given up while it is encoded does not leave", encoded, p.givenUpEncoded},
		{"what cannot be encoded was not sent, and is no answer", encoded, p.unencodable},
		{"everything works the other way round as well", either, p.otherWay},

		{"what starts without a connection works once there is one", interrupted(either), p.connectedLater},
		{"what starts without one receives each message once", interrupted(s.Topic), p.startedApart},
		{"and handles each request once", interrupted(s.Procedure), p.onceLater},
		{"a driver that says that the connection is lost also says when it is back", interrupted(either), p.saysSo},
		{"a subscription that starts later is told whether there is a connection", interrupted(s.Topic), p.toldLater},
		{"if a program cannot send for want of a connection, whatever waits in it is told", interrupted(s.Topic), p.told},
		{"so it is before there has been one", interrupted(s.Topic), p.toldFromTheStart},
		{"if a program is told that there is no connection, Send says so too", interrupted(s.Topic), p.sendSays},
		{"so does Answer, which ends with its context", interrupted(s.Procedure), p.answerSays},
		{"a handler that is told that the connection is back gets every request from then on", interrupted(s.Procedure), p.servesOnceSaid},
		{"a sink hears of the connection between two messages, and not during one", interrupted(s.Topic), p.turns},
		{"a lost connection ends no subscription and delays no message", interrupted(s.Topic), p.reconnected},
		{"every subscription and every procedure outlives losing it again and again", interrupted(either), p.severalRestored},
		{"who has stopped hears nothing any more, whatever becomes of the connection", interrupted(s.Topic), p.stoppedApart},
		{"a request is handled once at most, and never late, whatever becomes of the connection", interrupted(s.Procedure), p.handledOnce},
		{"an answer from before the connection was lost is not that of a later call", interrupted(s.Procedure), p.oldAnswers},
		{"a message that is on its way as the connection is lost arrives, or was not sent, and not both", interrupted(s.Topic), p.sendsCut},
		{"a request that is on its way then is handled, or was not sent, and not both", interrupted(s.Procedure), p.callsCut},
		{"without a connection, everything ends with its context", interrupted(either), p.endsSoon},
		{"a Send that is given up takes no other along", interrupted(s.Topic), p.othersGoOn},
		{"a driver closes without a connection", interrupted(either), p.closedApart},

		{"a driver that was never opened closes", either, p.neverOpened},
		{"nothing of a driver goes on once Close has returned", either, p.goneSoon},
		{"what is sent or called when the other program has closed ends with its context", either, p.peerGone},
	}
	if s.Retained.Name != "" {
		cs = append(cs, []check[M, Req, Res]{
			{"a late subscriber to a retained topic hears the last message", s.Retained, p.retained},
			{"it comes under the name of the topic", s.Retained, p.keptUnderItsName},
			{"whoever reads a retained topic receives every message", s.Retained, p.everyMessage},
			{"who joins while messages are sent hears them in order", s.Retained, p.joins},
			{"each of two retained topics keeps its own last message", s.Retained, p.twoRetained},
			{"a retained topic keeps a message with nothing set", s.Retained, p.nothingSet},
			{"a retained topic does not keep what is given up before it leaves", s.Retained, p.unkept},
			{"a retained message is the sender's again when Send returns", s.Retained, p.retainedIsSenders},
			{"a retained topic keeps its last message through a lost connection", interrupted(s.Retained), p.kept},
			{"the last message of a retained topic arrives although the driver closes", s.Retained, p.lastRetained},
			{"a last message that has yet to leave is not lost by closing, or that says so", interrupted(s.Retained), p.closedUnsent},
			{"nobody has the last message of a retained topic any more once it is deleted", deletable, p.deleted},
			{"everybody who had it hears that, and of which topic", deletable, p.allHearOfIt},
			{"a pattern of retained topics hears what they keep, or is refused", s.Retained, p.retainedByPattern},
		}...)
	} else {
		cs = append(cs, check[M, Req, Res]{"a retained topic is refused", s.Topic, p.refusesRetained})
	}
	if s.Pattern.Name != "" {
		cs = append(cs, []check[M, Req, Res]{
			{"a pattern receives the topics it matches, under their names", found, p.pattern},
			{"any pattern receives what driver.Match says, or is refused", found, p.matches},
			{"a pattern receives a topic that is published only later", found, p.foundLater},
			{"a pattern receives neither requests nor answers", given(s.Procedure.Name != "", found), p.patternPlanes},
			{"the last message of each topic of a pattern arrives however seldom the reader looks", found, p.patternSeldom},
		}...)
	} else {
		cs = append(cs, check[M, Req, Res]{"a pattern is refused", s.Topic, p.refusesPattern})
	}
	return cs
}

func (s Suite[M, Req, Res]) try(t testing.TB, c check[M, Req, Res]) {
	t.Helper()
	if c.needs.Name == "" {
		t.Skipf("the suite describes nothing to check this with")
	}
	if s.Patience == 0 {
		s.Patience = 10 * time.Second
	}
	if s.Settle == 0 {
		s.Settle = 100 * time.Millisecond
	}
	if s.Equal == nil {
		s.Equal = reflect.DeepEqual
	}
	// A goroutine inherits the labels of the one that starts it, so this finds
	// what the drivers started and nothing that a broker, or another test, did.
	p := &pair[M, Req, Res]{Suite: s, t: t, id: strconv.FormatUint(runs.Add(1), 10)}
	p.a, p.b = s.Pair(t)
	pprof.Do(t.Context(), pprof.Labels(label, p.id), func(ctx context.Context) {
		p.labelled = ctx
		defer p.close()
		c.run(p)
	})
	if !p.await(func() bool { return running(p.id) == "" }) {
		t.Fatalf("Close has returned, and this is still running:\n%s", running(p.id))
	}
}

const label = "threepio/drivertest"

// runs counts the checks, to tell what one of them started from the others'.
var runs atomic.Uint64

// running returns the stacks of the goroutines that were started under the
// label with that value, or by one that was.
func running(id string) string {
	var all, found strings.Builder
	// The only error is that of the writer, which has none.
	_ = pprof.Lookup("goroutine").WriteTo(&all, 1)
	mark := fmt.Sprintf("%q:%q", label, id)
	for block := range strings.SplitSeq(all.String(), "\n\n") {
		if strings.Contains(block, mark) {
			found.WriteString(block + "\n")
		}
	}
	return found.String()
}
