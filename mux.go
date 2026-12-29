package threepio

import (
	"context"
	"errors"
	"slices"

	"github.com/heojeongbo/threepio/driver"
)

// Route gives the endpoints Match picks to Driver. A topic and a procedure can have the
// same name, and Endpoint.Procedure says which it is asked about.
type Route struct {
	Match  func(ep Endpoint) bool
	Driver driver.Driver
}

// Mux makes one transport of several, for a [Node] on all of them: each
// endpoint belongs to the driver of the first route that matches it, or to
// fallback if none does.
//
//	d := threepio.Mux(newer, threepio.Route{Match: isLegacy, Driver: older})
//
// That is settled when the endpoint is declared, and for good. Nothing is ever
// sent on another transport because the one it belongs to failed: whoever is on
// the other side of both would act on it twice.
//
// A pattern is one endpoint too, and reads the topics of one driver. For topics that
// are spread over several, read each with a pattern that belongs to it.
//
// Each driver appears once. Opening opens them all, and fails if one does.
func Mux(fallback driver.Driver, routes ...Route) driver.Driver {
	return &mux{fallback: fallback, routes: routes}
}

type mux struct {
	fallback driver.Driver
	routes   []Route
}

var (
	_ driver.Publisher  = (*mux)(nil)
	_ driver.Subscriber = (*mux)(nil)
	_ driver.Caller     = (*mux)(nil)
	_ driver.Server     = (*mux)(nil)
)

func (m *mux) pick(ep Endpoint) driver.Driver {
	for _, r := range m.routes {
		if r.Match(ep) {
			return r.Driver
		}
	}
	return m.fallback
}

func (m *mux) drivers() []driver.Driver {
	ds := []driver.Driver{m.fallback}
	for _, r := range m.routes {
		ds = append(ds, r.Driver)
	}
	return ds
}

func (m *mux) Open(ctx context.Context) error {
	for _, d := range m.drivers() {
		if err := ctx.Err(); err != nil { // the one before has taken its time
			return err
		}
		if err := d.Open(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (m *mux) Close() error {
	var errs []error
	for _, d := range slices.Backward(m.drivers()) {
		errs = append(errs, d.Close())
	}
	return errors.Join(errs...)
}

func (m *mux) DeclarePublisher(ep Endpoint) (driver.Send, error) {
	return driver.DeclarePublisher(m.pick(ep), ep)
}

func (m *mux) DeclareSubscriber(ep Endpoint, r driver.Reading) (driver.Receive, error) {
	return driver.DeclareSubscriber(m.pick(ep), ep, r)
}

func (m *mux) DeclareCaller(ep Endpoint) (driver.Call, error) {
	return driver.DeclareCaller(m.pick(ep), ep)
}

func (m *mux) DeclareServer(ep Endpoint, h driver.Handler) error {
	return driver.DeclareServer(m.pick(ep), ep, h)
}
