package driver_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/internal/faulty"
)

func TestNotSent(t *testing.T) {
	x := require.New(t)
	// Why a message cannot be encoded: what it needs has been asked for, and refused.
	why := &fs.PathError{Op: "read", Path: "the door", Err: errors.Join(driver.ErrRefused, fs.ErrPermission)}
	err := fmt.Errorf("send it: %w", driver.NotSent(why))

	x.EqualError(err, "send it: not sent: read the door: refused\npermission denied")
	x.ErrorIs(err, driver.ErrNotSent)
	x.NotErrorIs(err, driver.ErrRefused, "that is not what became of this one")
	x.ErrorIs(err, fs.ErrPermission)
	x.NotErrorIs(err, fs.ErrExist)
	var path *fs.PathError
	x.ErrorAs(err, &path)
	x.Equal(why, path)
}

func TestMatch(t *testing.T) {
	for _, c := range []struct {
		pattern, name string
		want          bool
	}{
		{"room/light", "room/light", true},
		{"room/light", "room/heater", false},
		{"room/light", "room", false},
		{"room", "room/light", false},
		{"room/", "room", false},
		{"room", "room/", false},

		{"room/{id}/light", "room/3/light", true},
		{"room/{id}/light", "room/3/heater", false},
		{"room/{id}/light", "room//light", false},
		{"room/{id}/light", "room/3", false},
		{"room/{id}", "room/3", true},
		{"room/{id}", "room/3/light", false},
		{"room/{id}", "room", false},
		{"{a}/{b}", "room/3", true},

		{"/room/{id}", "/room/3", true},
		{"room/{id}", "/room/3", false},
		{"{a}/{b}", "/room", false},

		{"room/{rest...}", "room/3/light", true},
		{"room/{rest...}", "room/3", true},
		{"room/{rest...}", "room/", false},
		{"room/{rest...}", "room", false},
		{"room/{rest...}", "hall/3", false},
		{"room/{rest...}/light", "room/3/heater", false},
	} {
		t.Run(c.pattern+" and "+c.name, func(t *testing.T) {
			require.Equal(t, c.want, driver.Match(c.pattern, c.name))
		})
	}
}

func TestIsPattern(t *testing.T) {
	x := require.New(t)
	x.True(driver.IsPattern("room/{id}/light"))
	x.False(driver.IsPattern("room/3/light"))
}

type reading struct{ Celsius float64 }

func TestJSON(t *testing.T) {
	t.Run("a message comes back as it was", func(t *testing.T) {
		x := require.New(t)
		data, err := driver.JSON.Marshal(&reading{Celsius: 21.5})
		x.NoError(err)

		m := driver.Encoded{Topic: "temperature", Data: data, Codec: driver.JSON}
		var got reading
		x.NoError(m.Decode(&got))
		x.Equal(reading{Celsius: 21.5}, got)
		x.Equal("temperature", m.Name())
	})
	t.Run("what is not a message is an error", func(t *testing.T) {
		m := driver.Encoded{Data: []byte("{"), Codec: driver.JSON}
		require.Error(t, m.Decode(&reading{}))
	})
}

// line only connects.
type line struct{}

func (line) Open(context.Context) error { return nil }
func (line) Close() error               { return nil }

// bus does everything.
type bus struct{ line }

func (bus) DeclarePublisher(driver.Endpoint) (driver.Send, error) {
	return func(context.Context, any) error { return nil }, nil
}

func (bus) DeclareSubscriber(driver.Endpoint, driver.Reading) (driver.Receive, error) {
	return func(driver.Sink) (func() error, error) { return nil, nil }, nil
}

func (bus) DeclareCaller(driver.Endpoint) (driver.Call, error) {
	return func(context.Context, any) (driver.Message, error) { return nil, nil }, nil
}

func (bus) DeclareServer(driver.Endpoint, driver.Handler) error { return nil }

// mute is a layer that takes sending away and says nothing about the rest.
type mute struct{ driver.Driver }

var errMute = errors.New("not to be heard")

func (l mute) Next() driver.Driver { return l.Driver }

func (mute) DeclarePublisher(driver.Endpoint) (driver.Send, error) { return nil, errMute }

// readOnly lets a program receive, and nothing else. It has no Next, so whatever else is
// behind it is refused, and so will be what package driver has yet to get.
type readOnly struct{ driver.Driver }

func (l readOnly) DeclareSubscriber(ep driver.Endpoint, r driver.Reading) (driver.Receive, error) {
	return driver.DeclareSubscriber(l.Driver, ep, r)
}

func TestFind(t *testing.T) {
	t.Run("an operation is found behind a layer that says nothing about it", func(t *testing.T) {
		x := require.New(t)
		d := mute{mute{bus{}}}

		_, ok := any(d).(driver.Caller)
		x.False(ok, "the layer itself does not call")

		c, ok := driver.Find[driver.Caller](d)
		x.True(ok)
		x.Equal(bus{}, c)
	})
	t.Run("a layer that has something to say about it comes first", func(t *testing.T) {
		x := require.New(t)
		_, err := driver.DeclarePublisher(mute{bus{}}, driver.Endpoint{})
		x.ErrorIs(err, errMute)
	})
	t.Run("what nobody behind it does is not found", func(t *testing.T) {
		_, ok := driver.Find[driver.Caller](mute{line{}})
		require.False(t, ok)
	})
}

func TestDeclare(t *testing.T) {
	declare := map[string]func(d driver.Driver) error{
		"publish": func(d driver.Driver) error {
			_, err := driver.DeclarePublisher(d, driver.Endpoint{})
			return err
		},
		"subscribe": func(d driver.Driver) error {
			_, err := driver.DeclareSubscriber(d, driver.Endpoint{}, driver.Reading{})
			return err
		},
		"call": func(d driver.Driver) error {
			_, err := driver.DeclareCaller(d, driver.Endpoint{})
			return err
		},
		"serve": func(d driver.Driver) error { return driver.DeclareServer(d, driver.Endpoint{}, nil) },
	}
	for op, f := range declare {
		t.Run(op, func(t *testing.T) {
			x := require.New(t)
			var told driver.Endpoint
			x.NoError(f(faulty.Driver{OnDeclare: func(ep *driver.Endpoint) error { told = *ep; return nil }}.On(bus{})))
			x.Equal(driver.Endpoint{Procedure: op == "call" || op == "serve"}, told)

			err := f(line{})
			x.ErrorIs(err, errors.ErrUnsupported)
			x.ErrorContains(err, "the transport does not "+op)

			// What says nothing of what is behind it lets through what it has itself.
			if err := f(readOnly{bus{}}); op == "subscribe" {
				x.NoError(err)
			} else {
				x.ErrorIs(err, errors.ErrUnsupported)
			}
		})
	}
}
