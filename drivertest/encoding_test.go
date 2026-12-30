package drivertest

import (
	"context"
	"errors"

	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/internal/faulty"
)

// wrongEncoding are the faults that the checks in encoding.go find.
func wrongEncoding() []fault {
	const (
		givenUp     = "what is given up while it is encoded does not leave"
		unencodable = "what cannot be encoded was not sent, and is no answer"
	)
	return []fault{
		{
			givenUp,
			"it looks before it encodes a message, and not after that",
			faulty.Driver{OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
				if ctx.Err() != nil {
					return driver.NotSent(ctx.Err())
				}
				return next(context.WithoutCancel(ctx), m)
			})},
			"Send was given up while it encoded, and returned <nil>, which does not wrap driver.ErrNotSent",
		},
		{
			givenUp,
			"it sends the message all the same",
			faulty.Driver{OnSend: allTheSame},
			"messages were given up while they were encoded, and these arrived: [1 2 3 ",
		},
		{
			givenUp,
			"it sends the request all the same",
			faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
				m, err := next(context.WithoutCancel(ctx), req)
				if ctx.Err() != nil {
					return nil, driver.ErrNotSent
				}
				return m, err
			})},
			"a request was given up while it was encoded, and handled",
		},
		{
			givenUp,
			"it says that a request leaves before it has encoded it",
			faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
				if _, limited := ctx.Deadline(); !limited { // as only those are not that end with their context
					return next(ctx, req)
				}
				if err := driver.Leaving(ctx); err != nil {
					return nil, driver.NotSent(err)
				}
				return next(plain{context.WithoutCancel(ctx)}, req)
			})},
			"a call that is to go on once it has left was given up while it encoded, and returned <nil>",
		},
		{
			givenUp,
			"it answers all the same",
			faulty.Driver{OnHandle: answers(func(ctx context.Context, answer driver.Answer, res any, err error) error {
				return answer(context.WithoutCancel(ctx), res, err)
			})},
			"an answer was given up while it was encoded: Answer returned <nil>, and the call <nil>",
		},
		{
			unencodable,
			"it does not say that the message was not sent",
			faulty.Driver{OnSend: sending(func(ctx context.Context, m *reading, next driver.Send) error {
				if next(ctx, m) != nil {
					return errFault
				}
				return nil
			})},
			"a message could not be encoded, and Send returned fault, which does not wrap driver.ErrNotSent",
		},
		{
			unencodable,
			"it does not say that the request was not sent",
			faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
				m, err := next(ctx, req)
				if err != nil {
					err = errFault
				}
				return m, err
			})},
			"a request could not be encoded, and the call returned fault, which does not wrap driver.ErrNotSent",
		},
		{
			unencodable,
			"it says that the request was not sent when the response cannot be encoded",
			faulty.Driver{OnCall: calling(func(ctx context.Context, req *request, next driver.Call) (driver.Message, error) {
				m, err := next(ctx, req)
				if errors.Is(err, driver.ErrRefused) {
					err = driver.ErrNotSent
				}
				return m, err
			})},
			"a request was handled whose response could not be encoded, and the call returned not sent, which is not to be nil",
		},
	}
}
