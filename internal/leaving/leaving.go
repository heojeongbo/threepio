// Package leaving is what the context of a request has in it that can be taken back until it leaves,
// and not after that. The program's end puts it there, and a driver asks for it.
package leaving

import (
	"context"
	"sync"
	"time"
)

type key struct{}

// until is the context of such a request. It ends with that of whoever asked, but not once the request
// has left. That one's deadline is not told, since by then it is none.
type until struct {
	context.Context // of whoever asked

	done   chan struct{}
	end    func() // closes done
	detach func() bool

	mu   sync.Mutex
	left bool // so nobody else ends it
}

// Until returns a context for one request, which ends with ctx for as long as [Now] has not let the
// request leave. It has to be released once the request is over.
func Until(ctx context.Context) (_ context.Context, release func()) {
	u := &until{Context: ctx, done: make(chan struct{})}
	u.end = sync.OnceFunc(func() { close(u.done) })
	u.detach = context.AfterFunc(ctx, u.end)
	return u, func() { u.detach() }
}

func (u *until) Deadline() (time.Time, bool) { return time.Time{}, false }

func (u *until) Done() <-chan struct{} { return u.done }

func (u *until) Err() error {
	select {
	case <-u.done:
		return u.Context.Err()
	default:
		return nil
	}
}

func (u *until) Value(k any) any {
	if k == (key{}) {
		return u
	}
	return u.Context.Value(k)
}

// Now returns why what ctx is for must not leave, if it must not. If it may, then whoever asked for it
// does not end ctx any more.
//
// A layer may have it leave more than once, because the first time came to nothing. So whoever asked is
// looked at each time.
func Now(ctx context.Context) error {
	if u, ok := ctx.Value(key{}).(*until); ok {
		if err := u.now(); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (u *until) now() error {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.detach()
	err := u.Context.Err()
	if err == nil {
		u.left = true
	} else if !u.left {
		u.end()
	}
	return err
}
