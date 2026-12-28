package threepio_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/internal/faulty"
)

func TestPublisher_Send(t *testing.T) {
	t.Run("nobody has to receive it", func(t *testing.T) {
		n, _ := newPair(t)
		p := threepio.NewPublisher(n, temperature)
		open(t, n)
		send(t, p, reading{21})
	})
	t.Run("nothing is sent for a context that has ended", func(t *testing.T) {
		x := require.New(t)
		sent := 0
		n := newFaulty(t, faulty.Driver{OnSend: func(driver.Send) driver.Send {
			return func(context.Context, any) error { // which does not look at it
				sent++
				return nil
			}
		}})
		p := threepio.NewPublisher(n, temperature)
		open(t, n)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err := p.Send(ctx, &reading{21})
		x.ErrorIs(err, threepio.ErrNotSent)
		x.ErrorIs(err, context.Canceled)
		x.Zero(sent)
	})
	t.Run("nothing is not a message", func(t *testing.T) {
		x := require.New(t)
		n, _ := newPair(t)
		p := threepio.NewPublisher(n, temperature)
		open(t, n)
		err := p.Send(t.Context(), nil)
		x.ErrorIs(err, threepio.ErrNotSent)
		x.EqualError(err, `threepio: publish "greenhouse/temperature": not sent: there is no message`)
	})
	t.Run("the transport's error is passed on, and no more is claimed", func(t *testing.T) {
		x := require.New(t)
		n := newFaulty(t, faulty.Driver{OnSend: func(driver.Send) driver.Send {
			return func(context.Context, any) error { return errFault }
		}})
		p := threepio.NewPublisher(n, temperature)
		open(t, n)
		err := p.Send(t.Context(), &reading{21})
		x.ErrorIs(err, errFault)
		x.NotErrorIs(err, threepio.ErrNotSent)
		x.EqualError(err, `threepio: publish "greenhouse/temperature": fault`)
	})
	t.Run("an error says at most that it was not sent", func(t *testing.T) {
		for _, c := range []struct {
			name string
			err  error
			says []error
		}{
			{
				"it could not be encoded, for what it needs was refused",
				fmt.Errorf("%w: encode the message: %w", threepio.ErrNotSent, threepio.ErrRefused),
				[]error{threepio.ErrNotSent},
			},
			{
				"the transport failed as another one did",
				fmt.Errorf("the line is dead: %w", threepio.ErrNoAnswer),
				nil,
			},
		} {
			t.Run(c.name, func(t *testing.T) {
				x := require.New(t)
				n := newFaulty(t, faulty.Driver{OnSend: func(driver.Send) driver.Send {
					return func(context.Context, any) error { return c.err }
				}})
				p := threepio.NewPublisher(n, temperature)
				open(t, n)
				err := p.Send(t.Context(), &reading{21})
				x.Equal(c.says, outcomes(err))
				x.EqualError(err, `threepio: publish "greenhouse/temperature": `+c.err.Error())
			})
		}
	})
}
