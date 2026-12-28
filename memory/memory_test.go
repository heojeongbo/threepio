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

func suite() drivertest.Suite[reading, request, response] {
	return drivertest.Suite[reading, request, response]{
		Pair: func(testing.TB) (a, b driver.Driver) {
			n := memory.NewNetwork(driver.JSON)
			return n.Driver(), n.Driver()
		},
		Topic:    driver.Endpoint{Name: "/greenhouse/temperature"},
		Retained: driver.Endpoint{Name: "/greenhouse/door", Retained: true},
		Pattern:  driver.Endpoint{Name: "/{where}/temperature"},
		Message:  func(i int) *reading { return &reading{Celsius: float64(i)} },
		Service:  driver.Endpoint{Name: "/greenhouse/valve/set"},
		Request:  func(i int) *request { return &request{Percent: i} },
		Response: func(req *request) *response { return &response{Percent: req.Percent * 2} },
		Settle:   5 * time.Millisecond,
	}
}

func TestNetwork_Conforms(t *testing.T) { suite().Run(t) }
