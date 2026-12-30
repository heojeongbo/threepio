package mqttdriver_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/packets"
	"github.com/gorilla/websocket"
	"github.com/heojeongbo/threepio"
	"github.com/heojeongbo/threepio/driver"
	"github.com/stretchr/testify/require"
)

// identity returns what a server has to say who it is, and what somebody has who believes that.
func identity() (server, client *tls.Config) {
	s := httptest.NewTLSServer(nil)
	defer s.Close()
	trusted := x509.NewCertPool()
	trusted.AddCert(s.Certificate())
	return &tls.Config{Certificates: s.TLS.Certificates}, &tls.Config{RootCAs: trusted}
}

// sockets is a listener for websockets.
type sockets struct {
	net.Listener
	came chan net.Conn
	over <-chan struct{}
}

// upgrade returns l as one for websockets, which calls asked with what each asks for.
func upgrade(t *testing.T, l net.Listener, asked func(r *http.Request)) net.Listener {
	s := sockets{l, make(chan net.Conn), t.Context().Done()}
	mqtt := websocket.Upgrader{Subprotocols: []string{"mqtt"}}
	server := http.Server{ErrorLog: log.New(io.Discard, "", 0), Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked(r)
		if c, err := mqtt.Upgrade(w, r, nil); err == nil && c.Subprotocol() == "mqtt" {
			put[net.Conn](t, s.came, socket{c, websocket.JoinMessages(c, "")})
		}
	})}
	go func() { _ = server.Serve(l) }()
	return s
}

func (s sockets) Accept() (net.Conn, error) {
	select {
	case c := <-s.came:
		return c, nil
	case <-s.over:
		return nil, net.ErrClosed
	}
}

type socket struct {
	*websocket.Conn
	io.Reader
}

func (socket) SetDeadline(time.Time) error { return nil }
func (s socket) Write(data []byte) (int, error) {
	return len(data), s.WriteMessage(websocket.BinaryMessage, data)
}

// proxy is what a program goes through if the environment says so. The library that the driver has for
// that reads the environment once, so there is one for all the tests.
var proxy = sync.OnceValue(func() (p struct {
	address string
	asked   *sync.Map // a chan error for each place where somebody wanted to go, with how that has ended
}) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	p.address, p.asked = l.Addr().String(), new(sync.Map)
	go func() {
		for c, err := l.Accept(); err == nil; c, err = l.Accept() {
			go func() {
				defer c.Close()
				to, ended := socks(c), make(chan error, 1)
				p.asked.Store(to, ended)
				far, err := net.Dial("tcp", to)
				if err != nil {
					return
				}
				defer far.Close()
				go func() {
					defer c.Close()
					_, _ = io.Copy(c, far)
				}()
				_, err = io.Copy(far, c)
				ended <- err
			}()
		}
	}()
	return p
})

// socks agrees with whoever is at the other end of c to connect them, and returns to whom.
func socks(c net.Conn) (address string) {
	read := func(n byte) []byte {
		data := make([]byte, n)
		_, _ = io.ReadFull(c, data)
		return data
	}
	read(read(2)[1]) // how they could say who they are
	_, _ = c.Write([]byte{5, 0})
	var host string
	switch kind := read(4)[3]; kind {
	case 1:
		host = net.IP(read(4)).String()
	case 3:
		host = string(read(read(1)[0]))
	}
	port := binary.BigEndian.Uint16(read(2))
	_, _ = c.Write([]byte{5, 0, 0, 1, 0, 0, 0, 0, 0, 0})
	return net.JoinHostPort(host, strconv.Itoa(int(port)))
}

// proxied has the environment say whether there is a proxy, for as long as t runs.
func proxied(t *testing.T, is bool) {
	for _, name := range []string{"ALL_PROXY", "all_proxy", "NO_PROXY", "no_proxy"} {
		t.Setenv(name, "")
	}
	if is {
		t.Setenv("all_proxy", "socks5://"+proxy().address)
	}
}

// The driver goes where the address says, in the way that this, the environment and the program say.
func TestConnects(t *testing.T) {
	server, trusts := identity()
	named := trusts.Clone()
	named.ServerName = "example.com" // which that server is as well
	for name, tc := range map[string]struct {
		scheme  string
		client  *tls.Config
		proxied bool
	}{
		"if the address does not say how": {"", nil, false},
		"mqtt":                            {"mqtt", nil, false},
		"tcp":                             {"tcp", nil, false},
		"mqtts":                           {"mqtts", trusts, false},
		"mqtt+ssl":                        {"mqtt+ssl", trusts, false},
		"ssl":                             {"ssl", trusts, false},
		"tls":                             {"tls", trusts, false},
		"tcps":                            {"tcps", trusts, false},
		"ws":                              {"ws", nil, false},
		"wss":                             {"wss", trusts, false},
		"mqtts, to another name":          {"mqtts", named, false},
		"mqtt, through a proxy":           {"mqtt", nil, true},
		"mqtts, through a proxy":          {"mqtts", trusts, true},
	} {
		t.Run(name, func(t *testing.T) {
			proxied(t, tc.proxied)
			b := listen(t, "127.0.0.1:0")
			address, called := b.Addr().String(), make(chan string, 1)
			proxy().asked.Delete(address) // where another one may have been, some time ago
			if tc.client != nil {
				server := server.Clone()
				server.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
					called <- hello.ServerName
					return nil, nil
				}
				b.Listener = tls.NewListener(b.Listener, server)
			}
			if strings.HasPrefix(tc.scheme, "ws") {
				b.Listener = upgrade(t, b.Listener, func(*http.Request) {})
			}
			b.serve(t)

			n := threepio.New(program(address, func(cfg *autopaho.ClientConfig) {
				cfg.ServerUrls[0].Scheme, cfg.TlsCfg = tc.scheme, tc.client
			}))
			photo := threepio.Procedure[string, string]{Name: "greenhouse/photo"}
			threepio.Handle(n, photo, func(_ context.Context, s *string) (*string, error) { return s, nil })
			client := threepio.NewClient(n, photo, 10*time.Second)
			require.NoError(t, n.Open(t.Context()))
			defer n.Close()
			large := strings.Repeat("x", 200_000) // which is written in pieces
			answer, err := client.Call(t.Context(), &large)
			require.NoError(t, err)
			require.Equal(t, large, *answer)
			if tc.client != nil {
				require.Equal(t, tc.client.ServerName, next(t, called))
			}
			_, asked := proxy().asked.LoadAndDelete(address)
			require.Equal(t, tc.proxied, asked)
		})
	}
}

// What the system has yet to send on a connection that is given up is not for a proxy either, which would
// bring it to the broker.
func TestLeavesNothingToAProxy(t *testing.T) {
	proxied(t, true)
	server, trusts := identity()
	b := listen(t, "127.0.0.1:0")
	address := b.Addr().String()
	b.Listener = tls.NewListener(b.Listener, server)
	ends := make(chan struct{})
	b.heard = func(p *packets.ControlPacket, _ net.Conn) {
		// Nothing is to go back then. A system says only once that a connection was reset, and whoever
		// brings something back could be told in place of whoever reads.
		if p.Type == packets.PINGREQ {
			wait(t, ends)
		}
	}
	b.serve(t)
	d := program(address, func(cfg *autopaho.ClientConfig) {
		cfg.ServerUrls[0].Scheme, cfg.TlsCfg, cfg.KeepAlive = "mqtts", trusts, 1
		cfg.ReconnectBackoff = autopaho.NewConstantBackoff(time.Hour)
	})
	require.NoError(t, d.Open(t.Context()))
	defer d.Close()
	defer close(ends)
	ended, _ := proxy().asked.Load(address)
	require.ErrorIs(t, next(t, ended.(chan error)), syscall.ECONNRESET)
}

// Whoever cannot show that they are the broker is sent nothing, and the program hears why.
func TestConnectsToNobodyElse(t *testing.T) {
	server, _ := identity()
	for _, scheme := range []string{"mqtts", "wss"} {
		t.Run(scheme, func(t *testing.T) {
			b := listen(t, "127.0.0.1:0")
			address := b.Addr().String()
			b.Listener = tls.NewListener(b.Listener, server)
			if scheme == "wss" {
				b.Listener = upgrade(t, b.Listener, func(*http.Request) {})
			}
			b.serve(t)
			d := program(address, func(cfg *autopaho.ClientConfig) {
				cfg.ServerUrls[0].Scheme, cfg.TlsCfg = scheme, &tls.Config{RootCAs: x509.NewCertPool()}
			})
			receive, err := driver.DeclareSubscriber(d, driver.Endpoint{Name: "door"}, driver.Reading{})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			told := make(sink, 1)
			_, err = receive(told)
			require.NoError(t, err)
			var untrusted *tls.CertificateVerificationError
			require.ErrorAs(t, next(t, told), &untrusted)
			require.Empty(t, b.asked)
		})
	}
}

// A program can say how it connects by websocket, and what it says to the server then.
func TestConnectsByWebsocketAsTheProgramSays(t *testing.T) {
	type dials func(network, address string) (net.Conn, error)
	for name, tc := range map[string]struct {
		header bool
		dialer func(elsewhere dials) *websocket.Dialer
	}{
		"with a header": {true, nil},
		"with a dialer": {false, func(elsewhere dials) *websocket.Dialer {
			return &websocket.Dialer{Subprotocols: []string{"mqtt"}, NetDialContext: func(_ context.Context, network, address string) (net.Conn, error) {
				return elsewhere(network, address)
			}}
		}},
		"with both, and one that knows no context": {true, func(elsewhere dials) *websocket.Dialer {
			return &websocket.Dialer{Subprotocols: []string{"mqtt"}, NetDial: elsewhere}
		}},
		"with none after all": {false, func(dials) *websocket.Dialer { return nil }},
	} {
		t.Run(name, func(t *testing.T) {
			b := listen(t, "127.0.0.1:0")
			address, asked := b.Addr().String(), make(chan *http.Request, 1)
			b.Listener = upgrade(t, b.Listener, func(r *http.Request) { asked <- r })
			b.serve(t)
			elsewhere := func(network, to string) (net.Conn, error) {
				if to != "broker.invalid:80" {
					return nil, errors.New(to)
				}
				return net.Dial(network, address)
			}
			d := program("broker.invalid", func(cfg *autopaho.ClientConfig) {
				cfg.ServerUrls[0].Scheme, cfg.ServerUrls[0].Path = "ws", "/mqtt"
				cfg.WebSocketCfg = new(autopaho.WebSocketConfig)
				if tc.header {
					cfg.WebSocketCfg.Header = func(*url.URL, *tls.Config) http.Header { return http.Header{"Authorization": {"Bearer me"}} }
				}
				if tc.dialer != nil {
					cfg.WebSocketCfg.Dialer = func(*url.URL, *tls.Config) *websocket.Dialer { return tc.dialer(elsewhere) }
				}
				if tc.dialer == nil || tc.dialer(elsewhere) == nil {
					cfg.ServerUrls[0].Host = address
				}
			})
			send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "door"})
			require.NoError(t, err)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			require.NoError(t, send(t.Context(), &reading{}))
			next(t, b.got)
			r := next(t, asked)
			require.Equal(t, "/mqtt", r.URL.Path)
			require.Equal(t, tc.header, r.Header.Get("Authorization") == "Bearer me")
		})
	}
}

// Somebody can take a connection and say nothing, however the two would talk to each other. Then the
// driver tries again. And Close does not wait for them, however long the program would.
func TestGivesUpOnWhoSaysNothing(t *testing.T) {
	for name, tc := range map[string]struct {
		scheme  string
		proxied bool
	}{
		"mqtt":                   {"mqtt", false},
		"mqtts":                  {"mqtts", false},
		"ws":                     {"ws", false},
		"wss":                    {"wss", false},
		"mqtt, through a proxy":  {"mqtt", true},
		"mqtts, through a proxy": {"mqtts", true},
	} {
		connects := func(t *testing.T, timeout time.Duration) (d driver.Driver, came <-chan net.Conn) {
			proxied(t, tc.proxied)
			quiet, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			t.Cleanup(func() { quiet.Close() })
			conns := make(chan net.Conn, 1000)
			go func() {
				for c, err := quiet.Accept(); err == nil; c, err = quiet.Accept() {
					context.AfterFunc(t.Context(), func() { c.Close() })
					conns <- c
				}
			}()
			return program(quiet.Addr().String(), func(cfg *autopaho.ClientConfig) {
				cfg.ServerUrls[0].Scheme, cfg.ConnectTimeout = tc.scheme, timeout
			}), conns
		}
		t.Run(name, func(t *testing.T) {
			d, came := connects(t, 20*time.Millisecond)
			require.NoError(t, d.Open(t.Context()))
			defer d.Close()
			for range 3 {
				next(t, came)
			}
		})
		t.Run(name+", as it is closed", func(t *testing.T) {
			d, came := connects(t, time.Hour)
			ctx, cancel := context.WithCancel(t.Context())
			opened, closed := make(chan error, 1), make(chan error, 1)
			go func() { opened <- d.Open(ctx) }()
			_, _ = next(t, came).Read(make([]byte, 1)) // what a program begins with
			cancel()
			require.ErrorIs(t, next(t, opened), context.Canceled)
			go func() { closed <- d.Close() }()
			require.NoError(t, next(t, closed))
		})
	}
	t.Run("since the network takes nothing", func(t *testing.T) {
		b, ended := listen(t, "127.0.0.1:0"), make(chan struct{})
		b.serve(t)
		network := line{close: sync.OnceFunc(func() { close(ended) }), write: func([]byte) error { <-ended; return nil }}
		d := program(b.Addr().String(), over(network, func(autopaho.ClientConfig) error { return nil }),
			func(cfg *autopaho.ClientConfig) { cfg.ConnectTimeout = 50 * time.Millisecond })
		send, err := driver.DeclarePublisher(d, driver.Endpoint{Name: "door"})
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		require.NoError(t, d.Open(ctx))
		defer d.Close()
		require.Eventually(t, func() bool { return send(t.Context(), &reading{}) == nil }, 10*time.Second, time.Millisecond)
	})
}
