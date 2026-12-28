// Package greenhouse is what the programs of a greenhouse say to each other.
//
// It is a contract and nothing else: every program imports it, and it imports
// no transport.
package greenhouse

import "github.com/heojeongbo/threepio"

type Reading struct{ Celsius float64 }

type Door struct{ Open bool }

type ValveRequest struct{ Percent int }

type ValveResponse struct{ Percent int }

var (
	Temperature = threepio.Topic[Reading]{Name: "/greenhouse/temperature"}
	DoorState   = threepio.Topic[Door]{Name: "/greenhouse/door", Retained: true}
	SetValve    = threepio.Service[ValveRequest, ValveResponse]{Name: "/greenhouse/valve/set"}
)
