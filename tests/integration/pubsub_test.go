package integration

import (
	"io"
	"testing"
	"time"

	"github.com/tzar-beep/Halyard/internal/server"
)

func TestPubSub(t *testing.T) {
	addr := start(t)
	sc, sr := dial(t, addr) // subscriber
	pc, pr := dial(t, addr) // publisher

	roundtrip(t, sc, sr, "SUBSCRIBE news sport\r\n",
		"*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n*3\r\n$9\r\nsubscribe\r\n$5\r\nsport\r\n:2\r\n")
	roundtrip(t, sc, sr, "PSUBSCRIBE n*\r\n", "*3\r\n$10\r\npsubscribe\r\n$2\r\nn*\r\n:3\r\n")
	roundtrip(t, sc, sr, "GET k\r\n",
		"-ERR Can't execute 'get': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n")
	roundtrip(t, sc, sr, "PING\r\n", "*2\r\n$4\r\npong\r\n$0\r\n\r\n")

	roundtrip(t, pc, pr, "PUBLISH news hi\r\n", ":2\r\n") // channel + pattern
	roundtrip(t, sc, sr, "", "*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$2\r\nhi\r\n*4\r\n$8\r\npmessage\r\n$2\r\nn*\r\n$4\r\nnews\r\n$2\r\nhi\r\n")
	roundtrip(t, pc, pr, "PUBLISH nobody x\r\n", ":1\r\n") // pattern only
	roundtrip(t, sc, sr, "", "*4\r\n$8\r\npmessage\r\n$2\r\nn*\r\n$6\r\nnobody\r\n$1\r\nx\r\n")
	roundtrip(t, pc, pr, "PUBLISH other x\r\n", ":0\r\n")

	roundtrip(t, pc, pr, "PUBSUB CHANNELS\r\n", "*2\r\n$4\r\nnews\r\n$5\r\nsport\r\n")
	roundtrip(t, pc, pr, "PUBSUB NUMSUB news zzz\r\n", "*4\r\n$4\r\nnews\r\n:1\r\n$3\r\nzzz\r\n:0\r\n")
	roundtrip(t, pc, pr, "PUBSUB NUMPAT\r\n", ":1\r\n")

	roundtrip(t, sc, sr, "UNSUBSCRIBE\r\n",
		"*3\r\n$11\r\nunsubscribe\r\n$4\r\nnews\r\n:2\r\n*3\r\n$11\r\nunsubscribe\r\n$5\r\nsport\r\n:1\r\n")
	roundtrip(t, sc, sr, "PUNSUBSCRIBE\r\n", "*3\r\n$12\r\npunsubscribe\r\n$2\r\nn*\r\n:0\r\n")
	roundtrip(t, sc, sr, "PING\r\n", "+PONG\r\n") // back to normal mode
	roundtrip(t, pc, pr, "PUBLISH news hi\r\n", ":0\r\n")

	// A closed subscriber is forgotten.
	roundtrip(t, sc, sr, "SUBSCRIBE gone\r\n", "*3\r\n$9\r\nsubscribe\r\n$4\r\ngone\r\n:1\r\n")
	sc.Close()
	for i := 0; i < 100; i++ {
		pc.Write([]byte("PUBSUB NUMSUB gone\r\n"))
		got := make([]byte, len("*2\r\n$4\r\ngone\r\n:0\r\n"))
		if _, err := io.ReadFull(pr, got); err != nil {
			t.Fatal(err)
		}
		if string(got) == "*2\r\n$4\r\ngone\r\n:0\r\n" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("closed subscriber still counted")
}

func TestPubSubACL(t *testing.T) {
	addr := startWith(t, server.Config{Password: "pw"})
	c, r := dial(t, addr)
	roundtrip(t, c, r, "SUBSCRIBE x\r\n", "-NOAUTH Authentication required.\r\n")
	roundtrip(t, c, r, "AUTH pw\r\n", "+OK\r\n")
	roundtrip(t, c, r, "PUBLISH x y\r\n", ":0\r\n")
}
