//go:build unix

package mqttdriver_test

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/packets"
	"github.com/heojeongbo/threepio"
	"github.com/stretchr/testify/require"
)

// A program can stand still for a while, such as on a machine that does. The broker has said nothing
// then since nobody has asked it, and unless it ends the connection that is as good as before.
func TestStaysConnectedIfTheProgramStandsStill(t *testing.T) {
	t.Parallel()
	const patience = 1500 * time.Millisecond                 // which is one and a half times the KeepAlive
	if address := os.Getenv("STANDS_STILL"); address != "" { // so this is that program
		n := threepio.New(program(address, func(cfg *autopaho.ClientConfig) { cfg.KeepAlive = 1 }))
		reads, said := threepio.NewStream(n, temperature), hear(n)
		require.NoError(t, n.Open(t.Context()))
		defer n.Close()
		sub, err := reads.Subscribe(10)
		require.NoError(t, err)
		for ends := time.After(10 * time.Second); ; {
			select {
			case m := <-sub.C:
				fmt.Println(m.Value.N)
			case s := <-said:
				fmt.Println(s)
			case <-ends:
				return
			}
		}
	}

	there := make(chan func(), 1) // sends it a number
	b := listen(t, "127.0.0.1:0")
	b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
		put(t, there, func() { send(c, ask, packets.Publish{Topic: temperature.Name, Payload: []byte(`{"N":5}`)}) })
		return granted(n, ask, c)
	}
	b.serve(t)
	other := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")
	other.Env = append(os.Environ(), "STANDS_STILL="+b.Addr().String())
	out, err := other.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, other.Start())
	t.Cleanup(func() { _ = other.Wait() })
	says := make(chan string, 100)
	go func() {
		for lines := bufio.NewScanner(out); lines.Scan(); {
			says <- lines.Text()
		}
	}()

	number := next(t, there)
	time.Sleep(patience * 11 / 10) // for so long all is well, and it has read what there was to read
	require.NoError(t, other.Process.Signal(syscall.SIGSTOP))
	time.Sleep(patience * 5 / 4)
	require.NoError(t, other.Process.Signal(syscall.SIGCONT))
	time.Sleep(time.Second)
	number()
	require.Equal(t, "5", next(t, says))
	require.Empty(t, says)
}
