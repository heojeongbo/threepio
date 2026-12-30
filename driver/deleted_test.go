package driver_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/heojeongbo/threepio/driver"
)

func TestDeleted(t *testing.T) {
	x := require.New(t)
	m := driver.Deleted{Topic: "greenhouse/door"}
	x.Equal("greenhouse/door", m.Name())
	v := 1
	x.ErrorIs(m.Decode(&v), driver.ErrDeleted)
	x.Equal(1, v)
}
