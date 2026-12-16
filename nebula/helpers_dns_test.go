package nebula

import (
	"net/netip"
	"testing"
)

func TestMemberAddrs(t *testing.T) {
	got := MemberAddrs(Membership{Members: []Member{
		{Node: "a@x", Addr: "100.64.0.2/24"},
		{Node: "b@y", Addr: "bad"},
	}})
	if len(got) != 1 || got["a@x"][0] != netip.MustParseAddr("100.64.0.2") {
		t.Fatalf("%v", got)
	}
	if MemberAddrs("other") != nil {
		t.Fatal("not a Membership")
	}
}
