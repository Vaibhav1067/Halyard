package shard

import (
	"strings"
	"testing"

	"github.com/tzar-beep/Halyard/internal/command"
	"github.com/tzar-beep/Halyard/internal/store"
)

// These tests drive two groups' state machines through a migration step by step.

func newSM(t *testing.T, id uint32) *GroupSM {
	st := store.NewReplicatedStore()
	t.Cleanup(st.Close)
	sm := NewGroupSM(id, 2, st, command.NewDispatcher(st, ""))
	sm.addrOf = func(g uint32) string { return "group" + string(rune('0'+g)) }
	sm.metaOf = func(int) Route { return Route{Owner: 1, Migrating: 2} }
	return sm
}

func apply(sm *GroupSM, line string, extra ...string) string {
	var args [][]byte
	for _, a := range append(strings.Fields(line), extra...) {
		args = append(args, []byte(a))
	}
	return strings.TrimSuffix(string(sm.ApplyCommand(1000, args)), "\r\n")
}

func expect(t *testing.T, sm *GroupSM, want, line string, extra ...string) {
	t.Helper()
	if got := apply(sm, line, extra...); !strings.HasPrefix(got, want) {
		t.Fatalf("group %d: %s = %q, want %q", sm.id, line, got, want)
	}
}

// Slot 5061 ("bar") belongs to group 1 of 2.
func startMigration(t *testing.T) (src, dst *GroupSM) {
	src, dst = newSM(t, 1), newSM(t, 2)
	expect(t, src, "+OK", "SET {bar}k v1")
	expect(t, dst, "+OK", "SETSLOT 5061 importing 1")
	expect(t, src, "+OK", "SETSLOT 5061 migrating 2")
	return
}

func dumpOf(t *testing.T, reply string) string {
	t.Helper()
	_, dump, ok := strings.Cut(reply, "\r\n")
	if !ok {
		t.Fatalf("not a dump: %q", reply)
	}
	return dump
}

func TestKeyFrozenDuringHandOver(t *testing.T) {
	src, dst := startMigration(t)
	dump := dumpOf(t, apply(src, "MOVEKEY {bar}k"))
	expect(t, dst, "+OK", "IMPORTKEY {bar}k", dump)
	expect(t, src, "-TRYAGAIN", "DEL {bar}k") // the target already holds a copy
	expect(t, src, "-TRYAGAIN", "SET {bar}k v2")

	// The freeze is replicated state: it must survive a snapshot.
	src2 := newSM(t, 1)
	if err := src2.Restore(src.Snapshot()); err != nil {
		t.Fatal(err)
	}
	expect(t, src2, "-TRYAGAIN", "DEL {bar}k")

	expect(t, src2, ":1", "DELIFEQ {bar}k", dump)
	expect(t, src2, "-ASK 5061 group2", "DEL {bar}k")
	expect(t, dst, ":1", "ASKING DEL {bar}k")
	if len(src2.moving) != 0 || src2.Snapshot()[0] == movingTag {
		t.Fatal("key still frozen after the hand-over")
	}
}

func TestLateImportKeepsNewerWrite(t *testing.T) {
	src, dst := startMigration(t)
	dump := dumpOf(t, apply(src, "MOVEKEY {bar}k"))
	expect(t, dst, "+OK", "IMPORTKEY {bar}k", dump)
	expect(t, src, ":1", "DELIFEQ {bar}k", dump)
	expect(t, dst, "+OK", "ASKING SET {bar}k v2")
	expect(t, dst, "+OK", "IMPORTKEY {bar}k", dump) // a second coordinator, or a retry
	expect(t, dst, "$2\r\nv2", "ASKING GET {bar}k")
	expect(t, dst, "+OK", "SETSLOT 5061 owned 0")
	expect(t, dst, "-ERR slot is not importing", "IMPORTKEY {bar}k", dump)
}

func TestTransactionSplitByMigration(t *testing.T) {
	src, _ := startMigration(t)
	cmds := func(lines ...string) (out [][][]byte) {
		for _, l := range lines {
			var args [][]byte
			for _, a := range strings.Fields(l) {
				args = append(args, []byte(a))
			}
			out = append(out, args)
		}
		return
	}
	check := func(want string, lines ...string) {
		t.Helper()
		src.store.View(func(tx *store.Tx) {
			if got := src.guard(tx, cmds(lines...), false); !strings.HasPrefix(got, want) || (want == "" && got != "") {
				t.Fatalf("%q: got %q want %q", lines, got, want)
			}
		})
	}
	check("", "APPEND {bar}k x")
	check("TRYAGAIN", "APPEND {bar}k x", "SET {bar}new y") // one key here, one there
	check("ASK", "SET {bar}new y", "SET {bar}new2 y")
	apply(src, "MOVEKEY {bar}k")
	check("", "GET {bar}k")
	check("TRYAGAIN", "GET {bar}k", "APPEND {bar}k x")
}

func TestMetaRejectsConflictingMigrations(t *testing.T) {
	m := NewMetaSM(3)
	step := func(want, line string) {
		t.Helper()
		var args [][]byte
		for _, a := range strings.Fields(line) {
			args = append(args, []byte(a))
		}
		if got := string(m.ApplyCommand(0, args)); !strings.HasPrefix(got, want) {
			t.Fatalf("%s = %q, want %q", line, got, want)
		}
	}
	step("-ERR", "METASET 7 2 3") // stale table: group 1 owns slot 7
	step("+OK", "METASET 7 1 2")
	step("+OK", "METASET 7 1 2")  // retry
	step("-ERR", "METASET 7 1 3") // already moving to group 2
	step("-ERR", "METASET 7 3 0")
	step("+OK", "METASET 7 2 0")
	step("+OK", "METASET 7 2 0") // retry
	step("-ERR", "METASET 7 1 3")
	if r := m.Route(7); r != (Route{Owner: 2}) {
		t.Fatalf("route %+v", r)
	}
}
