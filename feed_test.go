package threepio

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/memory"
)

// TestGarbled looks at what a pattern remembers of the topics it cannot decode, which
// nobody sees from outside.
func TestGarbled(t *testing.T) {
	ignore := func(Endpoint, error) {}
	for _, c := range []struct {
		name  string
		hooks Hooks
		want  int
	}{
		{"nothing, if nobody wants to hear of them", Hooks{Unavailable: ignore}, 0},
		{"each, for whoever hears that they fail", Hooks{Failing: ignore}, 100},
		{"each, for whoever hears that they work again", Hooks{Recovered: func(Endpoint) {}}, 100},
	} {
		t.Run(c.name, func(t *testing.T) {
			x := require.New(t)
			n := New(memory.NewNetwork(driver.JSON).Driver())
			defer n.Close()
			all := NewStream(n, Topic[int]{Name: "house/{name}"})
			n.Hooks = c.hooks // as a main does that gets the program from a constructor
			x.NoError(n.Open(t.Context()))
			sub, err := all.Subscribe(1)
			x.NoError(err)

			deliver := func(data string) {
				for i := range 100 {
					sink[int]{all.f}.Deliver(driver.Encoded{Topic: fmt.Sprint("house/", i), Data: []byte(data), Codec: driver.JSON})
				}
			}
			deliver(`"warm"`)
			x.Len(all.f.garbled, c.want)
			deliver("21")
			x.Empty(all.f.garbled, "they work again")

			deliver(`"warm"`)
			x.NoError(sub.Close())
			x.Len(all.f.garbled, c.want, "nothing says that they do")
			x.NoError(n.Close())
			x.Empty(all.f.garbled)
		})
	}
}
