//go:build unix

package mqttdriver_test

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/packets"
	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/stretchr/testify/require"
)

// A program can stand still for a while, such as on a machine that does. The broker has said nothing
// then since nobody has asked it, and what was about to leave has yet to. Unless the broker ends the
// connection, that is as good as before.
func TestStaysConnectedIfTheProgramStandsStill(t *testing.T) {
	const patience = 1500 * time.Millisecond // which is one and a half times the KeepAlive
	for name, writes := range map[string]bool{"and has nothing to say": false, "while it says something": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if address := os.Getenv("STANDS_STILL"); address != "" { // so this is that program
				network := line{close: func() {}, write: func(data []byte) error {
					for range len(data) / 1000 { // bit by bit, so that some of that is left when the program goes on
						time.Sleep(patience / 100)
					}
					return nil
				}}
				n := threepio.New(speaking(driver.JSON, address, func(cfg *autopaho.ClientConfig) { cfg.KeepAlive = 1 },
					over(network, func(autopaho.ClientConfig) error { return nil })))
				reads, said := threepio.NewStream(n, temperature), hear(n)
				photo := threepio.NewPublisher(n, threepio.Topic[string]{Name: "photo"})
				require.NoError(t, n.Open(t.Context()))
				defer n.Close()
				sub, err := reads.Subscribe(10)
				require.NoError(t, err)
				go func() {
					for writes && photo.Send(t.Context(), new(strings.Repeat("x", 10_000))) == nil {
					}
				}()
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
			b.got = make(chan *packets.Publish, 1000)
			b.subscribe = func(n int, ask *packets.Subscribe, c net.Conn) (byte, bool) {
				put(t, there, func() { send(c, ask, packets.Publish{Topic: temperature.Name, Payload: []byte(`{"N":5}`)}) })
				return granted(n, ask, c)
			}
			b.serve(t)
			other := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+strings.ReplaceAll(t.Name(), "/", "$/^")+"$")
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
		})
	}
}
