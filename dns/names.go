package dns

import (
	"strings"

	"ergo.services/ergo/gen"
)

// NodeName returns a node's name in the zone: "exec@host-a" is
// "exec.host-a.node.<zone>".
func NodeName(node gen.Atom, zone string) string {
	name, host, _ := strings.Cut(string(node), "@")
	return strings.ToLower(name + "." + strings.TrimSuffix(host, ".") + ".node." + zone)
}

// query is what a name in the zone asks for.
type query struct {
	kind    string // "apex", "node", "app", "svc", "srv"
	node    gen.Atom
	app     gen.Atom
	tag     gen.Atom
	service string
}

// parse reads a lower-case, fully qualified name in zone.
func parse(name, zone string) (query, bool) {
	if name == zone {
		return query{kind: "apex"}, true
	}
	rest, ok := strings.CutSuffix(name, "."+zone)
	if ok == false {
		return query{}, false
	}
	labels := strings.Split(rest, ".")
	n := len(labels)
	switch {
	case n >= 3 && labels[n-1] == "node":
		// <name>.<host...>.node
		return query{kind: "node", node: gen.Atom(labels[0] + "@" + strings.Join(labels[1:n-1], "."))}, true
	case n == 2 && labels[1] == "app":
		return query{kind: "app", app: gen.Atom(labels[0])}, true
	case n == 3 && labels[2] == "app":
		// <tag>.<app>.app
		return query{kind: "app", app: gen.Atom(labels[1]), tag: gen.Atom(labels[0])}, true
	case n == 2 && labels[1] == "svc":
		return query{kind: "svc", service: labels[0]}, true
	case n == 2 && labels[1] == "_tcp" && strings.HasPrefix(labels[0], "_"):
		return query{kind: "srv", service: labels[0][1:]}, true
	}
	return query{}, false
}
