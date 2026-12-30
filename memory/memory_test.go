package memory_test

import (
	"testing"
	"time"

	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/drivertest"
	"github.com/heojeongbo/threepio/memory"
)

type reading struct{ Celsius float64 }

type request struct{ Percent int }

type response struct{ Percent int }

func TestNetwork_Conforms(t *testing.T) {
	var net *memory.Network // of the check that runs
	codec := &drivertest.Codec{Codec: driver.JSON}
	drivertest.Suite[reading, request, response]{
		Pair: func(testing.TB) (a, b driver.Driver) {
			net = memory.NewNetwork(codec)
			return net.Driver(), net.Driver()
		},
		Encoding:  codec.Encoding,
		Topic:     driver.Endpoint{Name: "greenhouse/temperature"},
		Retained:  driver.Endpoint{Name: "greenhouse/door", Retained: true},
		Pattern:   driver.Endpoint{Name: "{where}/temperature"},
		Message:   func(i int) *reading { return &reading{Celsius: float64(i)} },
		Procedure: driver.Endpoint{Name: "greenhouse/valve/set"},
		Request:   func(i int) *request { return &request{Percent: i} },
		Response:  func(req *request) *response { return &response{Percent: req.Percent * 2} },
		Interrupt: func(testing.TB, driver.Driver, driver.Driver) (mend func()) { return net.Interrupt() },
		Delete:    func(testing.TB, driver.Driver, driver.Driver) { net.Delete("greenhouse/door") },
		Settle:    5 * time.Millisecond,
	}.Run(t)
}
