// Command nebula runs the pod network over Nebula. -role hub runs the
// signer, lighthouse and relay (and a raft voter, so the group has three);
// -role worker runs containerd's pods with an nginx pod, cni giving it an
// address from the node's own subnet, and nebula routing every node's
// subnet. Each worker's pod calls the others' by address.
package main

import (
	"flag"
	"fmt"
	"net/netip"
	"os"
	"regexp"
	"strings"

	"ergo.services/ergo"
	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/cni"
	"github.com/paulgrammer/ergo/cni/examples/podnet"
	"github.com/paulgrammer/ergo/cri"
	"github.com/paulgrammer/ergo/nebula"
	"github.com/paulgrammer/ergo/raft"
)

func main() {
	role := flag.String("role", "worker", "hub or worker")
	hubHost := flag.String("hub", "hub", "the hub's host")
	peers := flag.String("peers", "hub,w1,w2", "the hosts of the raft group's voters")
	flag.Parse()

	host, _ := os.Hostname()
	self, hub := podnet.Name(host), podnet.Name(*hubHost)
	var voters []gen.Atom
	for _, h := range strings.Split(*peers, ",") {
		voters = append(voters, podnet.Name(h))
	}

	var options nebula.Options
	if *role == "hub" {
		options = nebula.Options{
			AmLighthouse: true,
			AmRelay:      true,
			TunDisabled:  true, // it runs the network; the pods don't use it
			Authority: &nebula.AuthorityOptions{
				Network: netip.MustParsePrefix("100.64.0.0/24"),
				// The workers' pod subnets go in their certificates.
				UnsafeNetworks: []netip.Prefix{podnet.Cluster},
				Lighthouses: []nebula.Lighthouse{{
					Node: hub, Addr: "100.64.0.1", Underlay: []string{fmt.Sprintf("%s:%d", *hubHost, nebula.DefaultLighthousePort)},
				}},
			},
			Enrollment: &nebula.Enrollment{Signers: []gen.Atom{hub}},
		}
	} else {
		options = nebula.Options{Enrollment: &nebula.Enrollment{
			Signers:      []gen.Atom{hub},
			RouteMembers: true, // Ergo between the workers goes over Nebula
			RouteUnsafe:  true, // and so do the other workers' pod subnets
		}}
	}

	nopt := gen.NodeOptions{}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Network.Cookie = "cni-example"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}
	nopt.Applications = []gen.ApplicationBehavior{
		nebula.CreateApp(options),
		raft.CreateApp(raft.Options{Groups: []raft.Group{{Name: "pods", Peers: voters}}}),
	}
	if *role != "hub" {
		nopt.Applications = append(nopt.Applications,
			cri.CreateApp(cri.Options{Pods: []cri.Pod{podnet.WebPod()}}),
			cni.CreateApp(cni.Options{Group: "pods", ClusterCIDR: podnet.Cluster, Backend: cni.BackendNebula}),
		)
	}
	node, err := ergo.StartNode(self, nopt)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	// The hub is reached on the underlay, and reaches the workers there.
	for _, v := range voters {
		if v == self || (*role != "hub" && v != hub) {
			continue
		}
		route := gen.NetworkRoute{Route: gen.Route{Host: strings.TrimPrefix(string(v), "node@"), Port: gen.DefaultPort}}
		if err := node.Network().AddRoute("^"+regexp.QuoteMeta(string(v))+"$", route, 10); err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
	}
	if *role != "hub" {
		if _, err := node.SpawnRegister("caller", func() gen.ProcessBehavior { return &podnet.Caller{} }, gen.ProcessOptions{}); err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
	}
	node.Wait()
}
