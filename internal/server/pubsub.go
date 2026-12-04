package server

import (
	"net"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/tzar-beep/Halyard/internal/command"
	"github.com/tzar-beep/Halyard/internal/resp"
)

// Pub/Sub is handled per node, outside the keyspace: messages are not replicated or persisted.
// shortcut: PUBLISH reaches subscribers on this node only; Redis Cluster broadcasts it to
// every node over its bus. Fan it out over the Raft transport if subscribers span nodes.

type subscriber struct {
	mu    *sync.Mutex // the connection's write lock, shared with its handler loop
	w     *resp.Writer
	c     net.Conn
	chans map[string]bool
	pats  map[string]bool
}

func (s *subscriber) count() int { return len(s.chans) + len(s.pats) }

type pubsub struct {
	mu    sync.RWMutex
	chans map[string]map[*subscriber]bool
	pats  map[string]map[*subscriber]bool
}

func newPubSub() *pubsub {
	return &pubsub{chans: map[string]map[*subscriber]bool{}, pats: map[string]map[*subscriber]bool{}}
}

// pubsubCommands are the only commands a connection may run while subscribed.
var pubsubCommands = map[string]bool{"subscribe": true, "unsubscribe": true, "psubscribe": true, "punsubscribe": true, "ping": true}

// pubsubCmd runs a Pub/Sub command, or rejects a command in subscribed mode.
// It reports false when the command is not its business.
func (s *Server) pubsubCmd(sub *subscriber, sess *command.Session, name string, args [][]byte) bool {
	w := sub.w
	switch name {
	case "subscribe", "unsubscribe", "psubscribe", "punsubscribe", "publish", "pubsub":
	case "ping":
		if sub.count() == 0 {
			return false
		}
		w.ArrayHeader(2) // RESP2 subscribed-mode PING reply
		w.Bulk([]byte("pong"))
		if len(args) > 1 {
			w.Bulk(args[1])
		} else {
			w.Bulk(nil)
		}
		return true
	default:
		if sub.count() > 0 {
			w.Error("ERR Can't execute '" + name + "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context")
			return true
		}
		return false
	}
	if s.authRequired() {
		need := command.RoleRead
		if name == "publish" {
			need = command.RoleWrite
		}
		switch {
		case !sess.Authed:
			w.Error("NOAUTH Authentication required.")
			return true
		case sess.Role < need:
			w.Error("NOPERM User " + sess.User + " has no permissions to run the '" + name + "' command")
			return true
		}
	}
	if (name == "subscribe" || name == "psubscribe" || name == "publish" || name == "pubsub") && len(args) < 2 ||
		name == "publish" && len(args) != 3 {
		w.Error("ERR wrong number of arguments for '" + name + "' command")
		return true
	}
	if name == "pubsub" {
		s.ps.introspect(w, args)
		return true
	}
	if name == "publish" {
		w.Integer(int64(s.ps.publish(string(args[1]), args[2])))
		return true
	}
	pattern := name[0] == 'p'
	if strings.HasSuffix(name, "unsubscribe") {
		s.ps.unsubscribe(sub, pattern, args[1:], true)
	} else {
		s.ps.subscribe(sub, pattern, args[1:])
	}
	return true
}

func (p *pubsub) subscribe(sub *subscriber, pattern bool, names [][]byte) {
	kind, mine, all := "subscribe", sub.chans, p.chans
	if pattern {
		kind, mine, all = "psubscribe", sub.pats, p.pats
	}
	p.mu.Lock()
	for _, b := range names {
		n := string(b)
		if all[n] == nil {
			all[n] = map[*subscriber]bool{}
		}
		all[n][sub] = true
		mine[n] = true
		reply(sub.w, kind, b, sub.count())
	}
	p.mu.Unlock()
}

// unsubscribe removes the named channels (or patterns), or all of them when names is empty.
func (p *pubsub) unsubscribe(sub *subscriber, pattern bool, names [][]byte, ack bool) {
	kind, mine, all := "unsubscribe", sub.chans, p.chans
	if pattern {
		kind, mine, all = "punsubscribe", sub.pats, p.pats
	}
	if len(names) == 0 {
		for n := range mine {
			names = append(names, []byte(n))
		}
		sort.Slice(names, func(i, j int) bool { return string(names[i]) < string(names[j]) })
		if len(names) == 0 && ack {
			reply(sub.w, kind, nil, sub.count())
			return
		}
	}
	p.mu.Lock()
	for _, b := range names {
		n := string(b)
		delete(mine, n)
		if subs := all[n]; subs != nil {
			if delete(subs, sub); len(subs) == 0 {
				delete(all, n)
			}
		}
		if ack {
			reply(sub.w, kind, b, sub.count())
		}
	}
	p.mu.Unlock()
}

func reply(w *resp.Writer, kind string, name []byte, n int) {
	w.ArrayHeader(3)
	w.Bulk([]byte(kind))
	if name == nil {
		w.NullBulk()
	} else {
		w.Bulk(name)
	}
	w.Integer(int64(n))
}

type delivery struct {
	sub     *subscriber
	pattern string // "" for a channel subscription
}

// publish delivers msg and returns the number of receivers.
func (p *pubsub) publish(ch string, msg []byte) int {
	// Collect receivers first: delivering takes each connection's write lock, and a
	// subscribing connection holds its own lock while it waits for p.mu.
	var ds []delivery
	p.mu.RLock()
	for sub := range p.chans[ch] {
		ds = append(ds, delivery{sub, ""})
	}
	for pat, subs := range p.pats {
		if command.GlobMatch(pat, ch) {
			for sub := range subs {
				ds = append(ds, delivery{sub, pat})
			}
		}
	}
	p.mu.RUnlock()
	for _, d := range ds {
		d.sub.mu.Lock()
		w := d.sub.w
		if d.pattern == "" {
			w.ArrayHeader(3)
			w.Bulk([]byte("message"))
		} else {
			w.ArrayHeader(4)
			w.Bulk([]byte("pmessage"))
			w.Bulk([]byte(d.pattern))
		}
		w.Bulk([]byte(ch))
		w.Bulk(msg)
		// A subscriber that stops reading must not stall publishers: drop it instead.
		d.sub.c.SetWriteDeadline(time.Now().Add(time.Second))
		if w.Flush() != nil {
			d.sub.c.Close()
		}
		d.sub.c.SetWriteDeadline(time.Time{})
		d.sub.mu.Unlock()
	}
	return len(ds)
}

func (p *pubsub) introspect(w *resp.Writer, args [][]byte) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	switch strings.ToLower(string(args[1])) {
	case "channels":
		var out []string
		for ch := range p.chans {
			if len(args) < 3 || command.GlobMatch(string(args[2]), ch) {
				out = append(out, ch)
			}
		}
		sort.Strings(out)
		w.ArrayHeader(len(out))
		for _, ch := range out {
			w.Bulk([]byte(ch))
		}
	case "numsub":
		w.ArrayHeader(2 * (len(args) - 2))
		for _, ch := range args[2:] {
			w.Bulk(ch)
			w.Integer(int64(len(p.chans[string(ch)])))
		}
	case "numpat":
		w.Integer(int64(len(p.pats)))
	default:
		w.Error("ERR unknown subcommand '" + string(args[1]) + "'. Try PUBSUB HELP.")
	}
}
