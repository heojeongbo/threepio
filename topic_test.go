package threepio_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio"
)

func TestUnder(t *testing.T) {
	for _, c := range []struct{ prefix, name, want string }{
		{"house/3", "greenhouse/temperature", "house/3/greenhouse/temperature"},
		{"house/3/", "greenhouse/temperature", "house/3/greenhouse/temperature"},
		{"house/3", "/greenhouse/temperature", "house/3/greenhouse/temperature"},
		{"/house/3", "/greenhouse/temperature", "/house/3/greenhouse/temperature"},
		{"", "greenhouse/temperature", "greenhouse/temperature"},
		{"", "/greenhouse/temperature", "/greenhouse/temperature"},
		{"house/3", "", ""}, // which Open refuses
	} {
		t.Run(c.name+" under "+c.prefix, func(t *testing.T) {
			x := require.New(t)
			x.Equal(c.want, threepio.Topic[reading]{Name: c.name}.Under(c.prefix).Name)
			x.Equal(c.want, threepio.Procedure[valveRequest, valveResponse]{Name: c.name}.Under(c.prefix).Name)
		})
	}
	t.Run("only the name changes, and only in the copy", func(t *testing.T) {
		x := require.New(t)
		of3 := door.Under("house/3")
		x.True(of3.Retained)
		x.Equal("greenhouse/door", door.Name)
	})
}

// A name with a slip in it would be received by nobody, without a word.
func TestTopic_Name(t *testing.T) {
	const neither, notLast = " in it is neither a text nor a {word}", " in it is not the last part"
	for name, want := range map[string]string{
		"{house}/{rest...}":   "",
		"{rest...}":           "",
		"":                    "it has no name",
		"{house/temperature":  `"{house"` + neither,
		"house}/temperature":  `"house}"` + neither,
		"house{id}":           `"house{id}"` + neither,
		"{id}s":               `"{id}s"` + neither,
		"{}/temperature":      `"{}"` + neither,
		"{...}":               `"{...}"` + neither,
		"{rest..}":            `"{rest..}"` + neither,
		"{rest...}/":          `"{rest...}"` + notLast,
		"{all...}/{house}":    `"{all...}"` + notLast,
		"greenhouse/{a}{b}/x": `"{a}{b}"` + neither,
	} {
		t.Run("reading "+name, func(t *testing.T) {
			n, _ := newPair(t)
			err := threepio.NewStream(n, threepio.Topic[reading]{Name: name}).Err()
			if want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, want)
		})
	}
	t.Run("whatever is declared", func(t *testing.T) {
		x := require.New(t)
		n, _ := newPair(t)
		x.ErrorContains(threepio.NewPublisher(n, temperature.Under("house{3}")).Err(), neither)
		x.ErrorContains(threepio.NewClient(n, setValve.Under("house{3}"), time.Second).Err(), neither)
	})
}
