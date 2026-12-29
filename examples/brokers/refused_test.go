package brokers_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/heojeongbo/threepio"
	"github.com/stretchr/testify/require"
)

// permissions are scripts that write what a broker reads when it starts.
type permissions struct {
	refuse string // nobody may read secret, serve it, or read an answer
	says   string // and that is what the broker says of it
	allow  string // everybody may do everything
	reload string // has it read that right away, if it can
}

// permitted has them for each kind of broker, by what starts it.
var permitted = map[string]permissions{
	"mosquitto": {
		refuse: `
			printf 'listener 1883\nallow_anonymous true\nplugin %s\nplugin_opt_config_file %s\n' \
				/usr/lib/mosquitto_dynamic_security.so /permissions.json >/broker.conf
			echo '{
				"clients": [],
				"anonymousGroup": "anybody",
				"groups": [{"groupname": "anybody", "roles": [{"rolename": "reader"}]}],
				"roles": [{"rolename": "reader", "acls": [
					{"acltype": "subscribeLiteral", "topic": "secret", "allow": false},
					{"acltype": "subscribeLiteral", "topic": "$share/servers/requests/secret", "allow": false},
					{"acltype": "subscribePattern", "topic": "answers/#", "allow": false}
				]}],
				"defaultACLAccess": {
					"publishClientSend": true, "publishClientReceive": true, "subscribe": true, "unsubscribe": true
				}
			}' >/permissions.json`,
		says:  "Not authorized",
		allow: `printf 'listener 1883\nallow_anonymous true\n' >/broker.conf`,
	},
	"nats-server": {
		refuse: `echo '
			no_auth_user: anybody
			authorization: {users: [{user: anybody, password: "", permissions: {
				subscribe: {deny: ["secret", "requests.secret", "_INBOX.>"]}
			}}]}' >/broker.conf`,
		says: "Permissions Violation",
		allow: `echo '
			no_auth_user: anybody
			authorization: {users: [{user: anybody, password: ""}]}' >/broker.conf`,
		reload: `pkill -HUP nats-server`,
	},
}

// A broker can refuse a subscription and leave the connection. Whoever has subscribed is said
// to fail then, and why, for as long as that is so. Nobody else is, and once the broker lets
// everybody in again they all work.
func TestRefused(t *testing.T) {
	onEach(t, func(t *testing.T, b broker) {
		permits := permitted[b.command[0]]
		restart := func(script string) {
			t.Helper()
			start := b.kill(t)
			docker(t, "exec", b.name, "sh", "-c", script)
			start()
		}
		restart(permits.refuse)

		// Each is a topic, and a procedure.
		names := []string{"door", "secret"}
		var (
			said = make(chan string, 100)
			send = map[string]*threepio.Publisher[reading]{}
			now  = map[string]*threepio.State[reading]{}
			ask  = map[string]*threepio.Client[reading, reading]{}
		)
		b.node(t, func(n *threepio.Node) {
			say := func(ep threepio.Endpoint, what string) {
				if ep.Procedure {
					what += ", as a procedure"
				}
				said <- ep.Name + what
			}
			n.Hooks.Failing = func(ep threepio.Endpoint, err error) {
				if strings.Contains(err.Error(), permits.says) {
					say(ep, " is refused")
				} else {
					say(ep, " fails")
				}
			}
			n.Hooks.Recovered = func(ep threepio.Endpoint) { say(ep, " works") }
			for _, name := range names {
				topic, procedure := threepio.Topic[reading]{Name: name}, threepio.Procedure[reading, reading]{Name: name}
				send[name] = threepio.NewPublisher(n, topic)
				now[name] = threepio.NewState(n, topic, threepio.NeverStale)
				ask[name] = threepio.NewClient(n, procedure, 500*time.Millisecond)
				threepio.Handle(n, procedure, func(_ context.Context, r *reading) (*reading, error) { return r, nil })
			}
		})
		// hears fails unless the program is told these, in any order, and nothing else.
		hears := func(what ...string) {
			t.Helper()
			var heard []string
			for wait := 10 * time.Second; wait > 0; {
				if len(heard) >= len(what) {
					wait = 200 * time.Millisecond
				}
				select {
				case s := <-said:
					heard = append(heard, s)
				case <-time.After(wait):
					wait = 0
				}
			}
			require.ElementsMatch(t, what, heard)
		}
		arrives := func(name string, n int) {
			t.Helper()
			require.NoError(t, send[name].Send(t.Context(), &reading{n}))
			require.Eventually(t, func() bool { r, ok := now[name].Get(); return ok && r.N == n }, 10*time.Second, time.Millisecond)
		}
		// answers waits until a call of each ends like that.
		answers := func(like error) {
			t.Helper()
			for _, name := range names {
				require.Eventually(t, func() bool {
					_, err := ask[name].Call(t.Context(), &reading{})
					return errors.Is(err, like)
				}, 10*time.Second, time.Millisecond)
			}
		}

		hears("secret is refused", "secret is refused, as a procedure")
		arrives("door", 1)
		answers(threepio.ErrNotSent) // since nobody would read them

		restart(permits.refuse)
		hears("door fails", "door fails, as a procedure", "door works", "door works, as a procedure")
		arrives("door", 2)
		answers(threepio.ErrNotSent)

		restart(permits.allow)
		hears("door fails", "door fails, as a procedure", "door works", "door works, as a procedure",
			"secret works", "secret works, as a procedure")
		arrives("door", 3)
		arrives("secret", 3)
		answers(nil)

		if permits.reload == "" {
			return
		}
		reload := func(script string) { docker(t, "exec", b.name, "sh", "-c", script+"\n"+permits.reload) }
		reload(permits.refuse)
		hears("secret is refused", "secret is refused, as a procedure")
		arrives("door", 4)
		answers(threepio.ErrNotSent)

		// The program asks again when it has another connection, and not before.
		reload(permits.allow)
		hears()
		restart(permits.allow)
		hears("door fails", "door fails, as a procedure", "door works", "door works, as a procedure",
			"secret works", "secret works, as a procedure")
		arrives("secret", 5)
		answers(nil)
	})
}
