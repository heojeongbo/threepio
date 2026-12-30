package mqttdriver

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/gorilla/websocket"
	"golang.org/x/net/proxy"
)

// unusable returns what is wrong with the addresses, which waiting does not mend. One that is of use
// is enough.
func unusable(addresses []*url.URL) (err error) {
	for _, u := range addresses {
		wrong := usable(u)
		if wrong == nil {
			return nil
		}
		err = errors.Join(err, fmt.Errorf("nobody can be reached at %q: %w", u.Redacted(), wrong))
	}
	return err
}

// usable returns what is wrong with one of them.
func usable(u *url.URL) error {
	switch strings.ToLower(u.Scheme) {
	case "", "mqtt", "tcp", "mqtts", "mqtt+ssl", "ssl", "tls", "tcps":
	case "ws", "wss":
		if u.User != nil {
			return errors.New("a websocket has no user in its address")
		}
		if u.Host == "" {
			return errors.New("there is no host in it")
		}
		if u.Host == u.Hostname() || strings.HasSuffix(u.Host, "]") {
			return nil // since these have a port of their own
		}
	default:
		return fmt.Errorf("MQTT does not travel over %q", u.Scheme)
	}
	_, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		return err
	}
	if n, _ := net.LookupPort("tcp", port); n == 0 {
		return fmt.Errorf("there is no port %q", port)
	}
	return nil
}

// dial connects to a broker as the client library would. But it gives up when ctx ends, however far
// it has come by then, and has the system keep no more than room of what is written.
func dial(ctx context.Context, cfg autopaho.ClientConfig, u *url.URL) (net.Conn, error) {
	if err := usable(u); err != nil {
		return nil, err
	}
	ctx, done := context.WithTimeout(ctx, cfg.ConnectTimeout)
	defer done()
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "ws":
		return dialWebsocket(ctx, nil, cfg.WebSocketCfg, u)
	case "wss":
		return dialWebsocket(ctx, cfg.TlsCfg, cfg.WebSocketCfg, u)
	}
	conn, err := dialTCP(ctx, u.Host)
	if err != nil || scheme == "" || scheme == "mqtt" || scheme == "tcp" {
		return conn, err
	}
	of := &tls.Config{}
	if cfg.TlsCfg != nil {
		of = cfg.TlsCfg.Clone()
	}
	of.ServerName = cmp.Or(of.ServerName, u.Hostname())
	secure := tls.Client(conn, of)
	if err := secure.HandshakeContext(ctx); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return secure, nil
}

// dialTCP connects by way of a proxy if the environment names one, as the client library does.
func dialTCP(ctx context.Context, address string) (net.Conn, error) {
	if os.Getenv("all_proxy") == "" {
		return direct{}.DialContext(ctx, "tcp", address)
	}
	var to net.Conn
	if d, ok := proxy.FromEnvironmentUsing(direct{&to}).(proxy.ContextDialer); ok {
		conn, err := d.DialContext(ctx, "tcp", address)
		return proxied{conn, to}, err
	}
	return proxy.Dial(ctx, "tcp", address) // which leaves one that knows of no ctx to itself
}

// proxied is a connection by way of a proxy. By itself that does not say which one it goes by.
type proxied struct {
	net.Conn
	to net.Conn // the proxy
}

func (p proxied) NetConn() net.Conn { return p.to }

// room is how many bytes the system is to keep of what is written. Left to itself, it comes to keep
// megabytes. On a slow network a ping behind those takes longer than a broker has to answer it.
const room = 128 << 10

// direct is a [proxy.Dialer] that uses none.
type direct struct{ made *net.Conn } // is set to what it has made, if there is one

func (d direct) Dial(network, address string) (net.Conn, error) {
	return d.DialContext(context.Background(), network, address)
}

func (d direct) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	conn, err := new(net.Dialer).DialContext(ctx, network, address)
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetWriteBuffer(room)
	}
	if d.made != nil {
		*d.made = conn
	}
	return conn, err
}

// dialWebsocket connects with what the program says of websockets.
func dialWebsocket(ctx context.Context, of *tls.Config, cfg *autopaho.WebSocketConfig, u *url.URL) (net.Conn, error) {
	d := *websocket.DefaultDialer
	d.TLSClientConfig, d.Subprotocols = of, []string{"mqtt"}
	var header http.Header
	if cfg != nil && cfg.Dialer != nil {
		if own := cfg.Dialer(u, of); own != nil {
			d = *own
		}
	}
	if cfg != nil && cfg.Header != nil {
		header = cfg.Header(u, of)
	}
	// Once it is connected, the other library waits for the broker to answer until a time that ctx may
	// have, and does not hear that ctx has ended.
	stop := func() bool { return true }
	if d.NetDial == nil && d.NetDialContext == nil && d.NetDialTLSContext == nil {
		outer := ctx // as the one below ends when it is connected
		d.NetDialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, err := direct{}.DialContext(ctx, network, address)
			if err == nil {
				stop = context.AfterFunc(outer, func() { _ = conn.Close() })
			}
			return conn, err
		}
	}
	conn, _, err := d.DialContext(ctx, u.String(), header)
	if err != nil {
		return nil, fmt.Errorf("connect by websocket: %w", err)
	}
	if !stop() { // it has ended just now
		_ = conn.Close()
		return nil, ctx.Err()
	}
	return framed{conn, websocket.JoinMessages(conn, "")}, nil
}

// framed is a websocket as a connection. What comes in one message of it can go on in the next.
type framed struct {
	*websocket.Conn
	io.Reader
}

func (f framed) Write(data []byte) (int, error) {
	if err := f.WriteMessage(websocket.BinaryMessage, data); err != nil {
		return 0, err
	}
	return len(data), nil
}

func (f framed) SetDeadline(t time.Time) error {
	return errors.Join(f.SetReadDeadline(t), f.SetWriteDeadline(t))
}
