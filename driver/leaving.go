package driver

import (
	"context"

	"github.com/heojeongbo/threepio/internal/leaving"
)

// Leaving is the last look at the ctx of a [Call] before its request leaves. If it returns an error the
// request must not leave any more, and that error is for [NotSent].
//
// Some requests cannot be taken back once they have left. Whoever makes one of those can give it up until
// then, and after that wants to know what became of it, even if they have gone meanwhile. So its ctx ends
// with theirs only until Leaving has returned nil. For all others Leaving is no more than ctx.Err().
//
// So it belongs where nothing holds the request up any more: after it has been encoded, and has waited
// for its turn and for a connection. If it comes sooner, a request leaves that has been given up. If it
// never comes, whoever has gone is told that nobody knows what became of the request.
func Leaving(ctx context.Context) error { return leaving.Now(ctx) }
