//go:build unix

package natsdriver_test

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/heojeongbo/threepio/driver"
	"github.com/heojeongbo/threepio/examples/brokers/natsdriver"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
)

// A program can stand still for a while, such as on a machine that does. The server has said nothing
// then since nobody has asked it, and what was about to leave has yet to. The connection is as good as
// before.
func TestStaysConnectedIfTheProgramStandsStill(t *testing.T) {
	const patience = 2 * time.Second
	for name, writes := range map[string]bool{"and has nothing to say": false, "while it says something": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if server := os.Getenv("STANDS_STILL"); server != "" { // so this is that program
				network := line{close: func() {}, write: func(data []byte) error {
					for range len(data) / 1000 { // bit by bit, so that some of that is left when the program goes on
						time.Sleep(patience / 100)
					}
					return nil
				}}
				n := open(t, natsdriver.New(server, driver.JSON, soon, nats.SetCustomDialer(network),
					nats.PingInterval(patience/2), nats.MaxPingsOutstanding(1), nats.FlusherTimeout(patience)))
				sub, err := n.temperature.Subscribe(10)
				require.NoError(t, err)
				go func() {
					for writes && n.Send(t.Context(), &reading{Of: strings.Repeat("x", 10_000)}) == nil {
					}
				}()
				for ends := time.After(10 * time.Second); ; {
					select {
					case m := <-sub.C:
						if m.Value.N > 0 {
							fmt.Println(m.Value.N)
						}
					case s := <-n.said:
						fmt.Println(s)
					case <-ends:
						return
					}
				}
			}

			there := make(chan *connection, 1)
			s := serve(t, func(c *connection) bool {
				if c.subjects["temperature"] {
					select {
					case there <- c:
					default:
					}
				}
				return true
			})
			program := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+strings.ReplaceAll(t.Name(), "/", "$/^")+"$")
			program.Env = append(os.Environ(), "STANDS_STILL="+s.Addr().String())
			out, err := program.StdoutPipe()
			require.NoError(t, err)
			require.NoError(t, program.Start())
			t.Cleanup(func() { _ = program.Wait() })
			says := make(chan string, 100)
			go func() {
				for lines := bufio.NewScanner(out); lines.Scan(); {
					says <- lines.Text()
				}
			}()

			c := next(t, there)
			time.Sleep(patience * 11 / 10) // for so long all is well, and it has read what there was to read
			require.NoError(t, program.Process.Signal(syscall.SIGSTOP))
			time.Sleep(patience * 5 / 4)
			require.NoError(t, program.Process.Signal(syscall.SIGCONT))
			time.Sleep(time.Second)
			_, err = fmt.Fprint(c, "MSG temperature 1 7\r\n{\"N\":5}\r\n")
			require.NoError(t, err)
			require.Equal(t, "5", next(t, says))
			require.Empty(t, says)
		})
	}
}
