package sharding

import "testing"

func TestConsistentRingMovesOnlyAccountsWhoseOwnerChanges(t *testing.T) {
	a := map[string]*Shard{"shard-a": {ID: "shard-a"}, "shard-b": {ID: "shard-b"}}
	b := map[string]*Shard{"shard-a": {ID: "shard-a"}, "shard-b": {ID: "shard-b"}, "shard-c": {ID: "shard-c"}}
	oldRing, newRing := buildRing(a, 128), buildRing(b, 128)
	moved, stable := 0, 0
	for i := 0; i < 10_000; i++ {
		id := "account-" + itoa(i)
		oldOwner, newOwner := ownerFor(oldRing, id), ownerFor(newRing, id)
		if oldOwner != newOwner {
			moved++
			if oldOwner == "shard-c" || newOwner != "shard-c" {
				t.Fatalf("adding shard-c moved %s from %s to %s; only keys newly owned by c may move", id, oldOwner, newOwner)
			}
		} else {
			stable++
		}
	}
	if moved == 0 || stable == 0 {
		t.Fatalf("adding a shard must move some keys and preserve others: moved=%d stable=%d", moved, stable)
	}
	removedRing := buildRing(a, 128)
	for i := 0; i < 10_000; i++ {
		id := "account-" + itoa(i)
		oldOwner, newOwner := ownerFor(newRing, id), ownerFor(removedRing, id)
		if oldOwner != newOwner && oldOwner != "shard-c" {
			t.Fatalf("removing shard-c moved %s from surviving shard %s to %s", id, oldOwner, newOwner)
		}
	}
}

func TestParseNodesSplitsOnlyAtFirstEquals(t *testing.T) {
	nodes := ParseNodes("shard-a=postgres://bank:p@host/db?x=a%3Db, shard-b=postgres://bank:p@host2/db")
	if len(nodes) != 2 || nodes["shard-a"] != "postgres://bank:p@host/db?x=a%3Db" {
		t.Fatalf("unexpected nodes: %#v", nodes)
	}
}

func TestHashIsStable(t *testing.T) {
	if hash64("account-42") != hash64("account-42") {
		t.Fatal("hash changed for stable key")
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var digits [20]byte
	pos := len(digits)
	for i > 0 {
		pos--
		digits[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(digits[pos:])
}
