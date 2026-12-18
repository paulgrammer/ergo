// Command tailscale runs the pod network over Tailscale, with Headscale as
// the control server. Each worker runs containerd's pods with an nginx
// pod, cni giving it an address from the node's own subnet, and tailscale
// advertising the subnet (Headscale approves it) and accepting the others'.
// Each worker's pod calls the others' by address.
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	"ergo.services/ergo"
	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/cni"
	"github.com/paulgrammer/ergo/cni/examples/podnet"
	"github.com/paulgrammer/ergo/cri"
	"github.com/paulgrammer/ergo/raft"
	"github.com/paulgrammer/ergo/tailscale"
	"tailscale.com/ipn/store/mem"
)

func main() {
	control := flag.String("control", "http://headscale:8080", "the control server")
	keyFile := flag.String("authkey", "/keys/authkey", "a file with the pre-auth key")
	peers := flag.String("peers", "w1,w2,w3", "the hosts of the raft group's voters")
	flag.Parse()

	host, _ := os.Hostname()
	var voters []gen.Atom
	for _, h := range strings.Split(*peers, ",") {
		voters = append(voters, podnet.Name(h))
	}
	key, err := os.ReadFile(*keyFile)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	nopt := gen.NodeOptions{}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Network.Cookie = "cni-example"
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}
	nopt.Applications = []gen.ApplicationBehavior{
		tailscale.CreateApp(tailscale.Options{
			AuthKey:      strings.TrimSpace(string(key)),
			ControlURL:   *control,
			Ephemeral:    true,
			Store:        new(mem.Store),
			Tun:          true, // a subnet router forwards in the kernel
			AcceptRoutes: true, // the other workers' pod subnets
			NoSNAT:       true, // pods see each other's own addresses
			RoutePeers:   true, // Ergo between the workers goes over the tailnet
		}),
		raft.CreateApp(raft.Options{Groups: []raft.Group{{Name: "pods", Peers: voters}}}),
		cri.CreateApp(cri.Options{Pods: []cri.Pod{podnet.WebPod()}}),
		cni.CreateApp(cni.Options{Group: "pods", ClusterCIDR: podnet.Cluster, Backend: cni.BackendTailscale}),
	}
	node, err := ergo.StartNode(podnet.Name(host), nopt)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if _, err := node.SpawnRegister("caller", func() gen.ProcessBehavior { return &podnet.Caller{} }, gen.ProcessOptions{}); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	node.Wait()
}
