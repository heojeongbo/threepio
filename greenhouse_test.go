package threepio_test

import (
	"context"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/internal/faulty"
	"github.com/heojeongbo/threepio/memory"
)

type reading struct{ Celsius int }

type position struct{ Open bool }

type valveRequest struct{ Percent int }

type valveResponse struct{ Percent int }

var (
	temperature = threepio.Topic[reading]{Name: "greenhouse/temperature"}
	door        = threepio.Topic[position]{Name: "greenhouse/door", Retained: true}
	setValve    = threepio.Procedure[valveRequest, valveResponse]{Name: "greenhouse/valve/set"}
)

func set(_ context.Context, req *valveRequest) (*valveResponse, error) {
	return (*valveResponse)(req), nil
}

// newPair returns two nodes on one network, which close when the test ends.
func newPair(t *testing.T) (a, b *threepio.Node) {
	net := memory.NewNetwork(driver.JSON)
	return newNode(t, net.Driver()), newNode(t, net.Driver())
}

func newNode(t *testing.T, d driver.Driver) *threepio.Node {
	n := threepio.New(d)
	t.Cleanup(func() { _ = n.Close() })
	return n
}

// newFaulty returns a node whose driver has the fault, on a network of its own.
func newFaulty(t *testing.T, fault faulty.Driver) *threepio.Node {
	return newNode(t, fault.On(memory.NewNetwork(driver.JSON).Driver()))
}

func open(t *testing.T, nodes ...*threepio.Node) {
	t.Helper()
	for _, n := range nodes {
		require.NoError(t, n.Open(t.Context()))
	}
}

func send[T any](t *testing.T, p *threepio.Publisher[T], v T) {
	t.Helper()
	require.NoError(t, p.Send(t.Context(), &v))
}

// queued returns what a subscription holds right now.
func queued[T any](s *threepio.Subscription[T]) []T {
	var vs []T
	for range len(s.C) {
		vs = append(vs, *(<-s.C).Value)
	}
	return vs
}

// log collects what hooks are told.
type log struct {
	mu   sync.Mutex
	said []string
}

func (l *log) add(_ threepio.Endpoint, err error) { l.say(err.Error()) }

func (l *log) recovered(ep threepio.Endpoint) { l.say(ep.Name + " works again") }

// trouble returns the hooks that tell l what fails and what works again.
func (l *log) trouble() threepio.Hooks {
	return threepio.Hooks{Failing: l.add, Recovered: l.recovered}
}

func (l *log) say(what string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.said = append(l.said, what)
}

func (l *log) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.said)
}
