package natsdriver

import (
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// slow is a connection on which each write takes so long.
type slow struct {
	net.Conn
	takes time.Duration
	ended chan struct{}
}

func (s slow) Write(data []byte) (int, error) {
	select {
	case <-time.After(s.takes):
		return len(data), nil
	case <-s.ended:
		return 0, net.ErrClosed
	}
}

func (s slow) Close() error {
	close(s.ended)
	return s.Conn.Close()
}

// The network has as long for each piece of a message as the program says, whatever it took for the one
// before. Only a link by itself can be tested by an exact clock: nats.go shares its timers with all others.
func TestGivesEachPieceItsTime(t *testing.T) {
	const taking, looks, pieces = 4 * time.Second, 500 * time.Millisecond, 10 // it looks so long before that is over
	for name, takes := range map[string]time.Duration{
		"and no less": taking - time.Millisecond,
		"nor is one taken for the next if it leaves just as the link looks": taking - looks,
		"and no more": taking + time.Millisecond,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				here, there := net.Pipe()
				k := (&conn{taking: taking}).newLink(slow{here, takes, make(chan struct{})}, time.Hour)
				defer k.Close()
				go func() { _, _ = io.Copy(there, there) }()   // which ends with k
				require.NoError(t, k.SetDeadline(time.Time{})) // as nats.go does once the two are connected

				begun := time.Now()
				n, err := k.Write(make([]byte, pieces*piece))
				if takes > taking {
					require.ErrorContains(t, err, "takes nothing")
					require.InDelta(t, taking, time.Since(begun), 1)
					return
				}
				require.NoError(t, err)
				require.Equal(t, pieces*piece, n)
				require.Equal(t, pieces*takes, time.Since(begun))
				time.Sleep(taking)
				require.False(t, k.isOver(), "there is nothing left to take")
			})
		})
	}
}
