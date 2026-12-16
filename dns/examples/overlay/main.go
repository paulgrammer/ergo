// Command overlay gives the hosts of a Nebula network names: the dns
// application answers with their overlay addresses, from the membership the
// Nebula signer publishes, so plain programs (curl, ssh, ping) reach each
// other over Nebula by name.
//
//	overlay controller  the Nebula signer and lighthouse, and the DNS server:
//	                    host.<name>.node.ergo.internal is <name>'s overlay
//	                    address. No registrar needed.
//	overlay host        a Nebula host (it gets a tun interface) with an
//	                    HTTP server on :8080, for the others to reach by name.
package main

import (
	"flag"
	"fmt"
	"net/http"
	"net/netip"
	"os"
	"regexp"

	"ergo.services/ergo"
	"ergo.services/ergo/gen"

	"github.com/paulgrammer/ergo/dns"
	"github.com/paulgrammer/ergo/nebula"
)

func main() {
	role := flag.String("role", "", "controller or host")
	controller := flag.String("controller", "controller@controller", "the controller's node name")
	controllerAddr := flag.String("controller-addr", "controller", "the controller's host on the underlay")
	network := flag.String("network", "100.64.0.0/24", "the Nebula network")
	flag.Parse()

	hostname, _ := os.Hostname()
	ctrl := gen.Atom(*controller)
	nopt := gen.NodeOptions{}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Log.DefaultLogger.DisableBanner = true
	nopt.Network.Cookie = "overlay"

	switch *role {
	case "controller":
		prefix := netip.MustParsePrefix(*network)
		nopt.Applications = []gen.ApplicationBehavior{
			nebula.CreateApp(nebula.Options{
				AmLighthouse: true,
				TunDisabled:  true,
				Authority: &nebula.AuthorityOptions{
					Network: prefix,
					Store:   nebula.NewMemoryStore(),
					Lighthouses: []nebula.Lighthouse{{
						Node:     ctrl,
						Addr:     prefix.Addr().Next().String(),
						Underlay: []string{fmt.Sprintf("%s:%d", *controllerAddr, nebula.DefaultLighthousePort)},
					}},
				},
				// The controller is a member too: it signs its own certificate.
				Enrollment: &nebula.Enrollment{Signers: []gen.Atom{ctrl}},
			}),
			dns.CreateApp(dns.Options{
				Listen: "0.0.0.0:53",
				// The members' overlay addresses, as the signer (this node)
				// publishes them.
				Overlay: &dns.Overlay{Event: nebula.MembershipOn(ctrl), Addrs: nebula.MemberAddrs},
				Forward: []string{"127.0.0.11:53"},
			}),
		}
		nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}
		node, err := ergo.StartNode(ctrl, nopt)
		fail(err)
		node.Wait()

	case "host":
		name := "host@" + hostname
		nopt.Applications = []gen.ApplicationBehavior{
			nebula.CreateApp(nebula.Options{Enrollment: &nebula.Enrollment{Signers: []gen.Atom{ctrl}}}),
		}
		node, err := ergo.StartNode(gen.Atom(name), nopt)
		fail(err)
		route := gen.NetworkRoute{Route: gen.Route{Host: *controllerAddr, Port: gen.DefaultPort}}
		fail(node.Network().AddRoute("^"+regexp.QuoteMeta(*controller)+"$", route, 10))
		go http.ListenAndServe(":8080", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, "hello from %s, you came from %s\n", name, r.RemoteAddr)
		}))
		node.Wait()

	default:
		fmt.Fprintln(os.Stderr, "-role must be controller or host")
		os.Exit(2)
	}
}

func fail(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
