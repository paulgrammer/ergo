// Command node runs one node of the video platform. The role picks what it
// does:
//
//	hub         signer (issues Nebula certificates), Nebula lighthouse and relay
//	api         HTTP API (:8090): takes live and VOD jobs, schedules them on
//	            the workers, tracks them
//	transcoder  worker: ffprobe and ffmpeg (Ergo ports). Live jobs stream
//	            MPEG-TS over UDP to a packager; VOD jobs encode MP4 renditions,
//	            served to packagers over HTTP (:8081)
//	packager    worker: Shaka Packager (an Ergo port). Live jobs read the UDP
//	            stream; VOD jobs fetch the renditions. Serves DASH/HLS (:8080)
//
// The api, transcoder and packager sit on three networks that can't reach
// each other; all of them reach the hub. None has a certificate configured:
// they enroll with the hub, and then everything between them - Ergo calls,
// the UDP stream, the file transfer - goes over Nebula.
package main

import (
	"flag"
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"regexp"
	"strconv"
	"time"

	"github.com/paulgrammer/ergo/nebula/examples/videoplatform/api"
	"github.com/paulgrammer/ergo/nebula/examples/videoplatform/packager"
	"github.com/paulgrammer/ergo/nebula/examples/videoplatform/transcoder"

	"ergo.services/ergo"
	"ergo.services/ergo/gen"

	"github.com/paulgrammer/ergo/nebula"
)

func main() {
	role := flag.String("role", "", "hub, api, transcoder or packager")
	name := flag.String("name", "", "Ergo node name (default: <role>@<hostname>)")
	hub := flag.String("hub", "hub@hub", "the hub's Ergo node name")
	hubAddr := flag.String("hub-addr", "hub", "the hub's underlay host (Ergo and Nebula)")
	lighthousePort := flag.Int("lighthouse-port", nebula.DefaultLighthousePort, "the hub's Nebula UDP port")
	network := flag.String("network", "100.64.0.0/24", "Nebula network")
	apiPort := flag.Uint("api-port", 8090, "HTTP API port (api)")
	apiURL := flag.String("api-url", "http://localhost:8090", "where browsers reach the api, for the player links (api)")
	work := flag.String("work", "/work", "directory for VOD renditions (transcoder)")
	workPort := flag.Uint("work-port", 8081, "port serving VOD renditions to packagers, over Nebula (transcoder)")
	out := flag.String("out", "/out", "packaged output directory (packager)")
	httpPort := flag.Uint("http-port", 8080, "port serving the packaged output (packager)")
	publicURL := flag.String("public-url", "http://localhost:8080", "where players reach the packaged output (packager)")
	slots := flag.Int("slots", 2, "jobs a worker runs at once (transcoder, packager)")
	udpPorts := flag.String("udp-ports", "5000-5099", "UDP port range for live streams (packager)")
	cookie := flag.String("cookie", envOr("ERGO_COOKIE", "nebula-example"), "Ergo cookie")
	flag.Parse()

	if *name == "" {
		host, _ := os.Hostname()
		*name = *role + "@" + host
	}
	hubNode := gen.Atom(*hub)
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})).
		With("component", "nebula")

	var options nebula.Options
	var apps []gen.ApplicationBehavior

	switch *role {
	case "hub":
		// The hub is the one node everybody can reach: it issues certificates
		// and is the lighthouse and relay. It needs no tun device.
		options = nebula.Options{
			AmLighthouse: true,
			AmRelay:      true,
			ListenPort:   *lighthousePort,
			TunDisabled:  true,
			Logger:       logger,
			Authority: &nebula.AuthorityOptions{
				Network: netip.MustParsePrefix(*network),
				Lighthouses: []nebula.Lighthouse{{
					Node:     hubNode,
					Addr:     "100.64.0.1",
					Underlay: []string{fmt.Sprintf("%s:%d", *hubAddr, *lighthousePort)},
				}},
				CertTTL: 2 * time.Minute, // short, so the example shows renewals
			},
			Enrollment: &nebula.Enrollment{Signers: []gen.Atom{hubNode}, Groups: []string{"hub"}},
		}

	case "api", "transcoder", "packager":
		// No PKI configured: the key is generated here and the hub signs it.
		options = nebula.Options{
			// 1316-byte datagrams + 28 bytes of IP/UDP must fit unfragmented;
			// Nebula's own overhead still fits a 1500-byte underlay.
			MTU:      1400,
			Logger:   logger,
			Firewall: firewall(*role, *udpPorts, uint16(*workPort)),
			Enrollment: &nebula.Enrollment{
				Signers: []gen.Atom{hubNode},
				Groups:  []string{*role},
				// Every other member gets an Ergo route over Nebula.
				RouteMembers: true,
			},
		}
		switch *role {
		case "api":
			apps = append(apps, api.CreateApp(hubNode, uint16(*apiPort), *apiURL))
		case "transcoder":
			apps = append(apps, transcoder.CreateApp(*work, uint16(*workPort), *slots))
		case "packager":
			udp, err := packager.ParsePortRange(*udpPorts)
			fail(err)
			apps = append(apps, packager.CreateApp(*out, uint16(*httpPort), *publicURL, *slots, udp))
		}

	default:
		fmt.Fprintln(os.Stderr, "-role must be hub, api, transcoder or packager")
		os.Exit(2)
	}

	nopt := gen.NodeOptions{
		Applications: append([]gen.ApplicationBehavior{nebula.CreateApp(options)}, apps...),
	}
	nopt.Log.Level = gen.LogLevelInfo
	nopt.Network.Cookie = *cookie
	// Listen on every interface: the underlay for the hub, the Nebula (tun)
	// address for members reached over Nebula.
	nopt.Network.Acceptors = []gen.AcceptorOptions{{Host: "0.0.0.0", Port: gen.DefaultPort}}

	node, err := ergo.StartNode(gen.Atom(*name), nopt)
	fail(err)

	if *role != "hub" {
		// Enrollment travels over the underlay: Nebula is not up yet.
		route := gen.NetworkRoute{Route: gen.Route{Host: *hubAddr, Port: gen.DefaultPort}}
		fail(node.Network().AddRoute("^"+regexp.QuoteMeta(*hub)+"$", route, 10))
	}

	node.Wait()
}

// firewall is a member's Nebula firewall: instead of allowing everything,
// each role opens only what the others use, and only to the roles that use it.
func firewall(role, udpPorts string, workPort uint16) *nebula.Firewall {
	fw := &nebula.Firewall{
		Outbound: []nebula.FirewallRule{{Port: nebula.FirewallAny, Proto: nebula.FirewallAny, Host: nebula.FirewallAny}},
		Inbound: []nebula.FirewallRule{
			{Port: nebula.FirewallAny, Proto: "icmp", Host: nebula.FirewallAny},
			// Ergo: the api calls the workers, the workers report back.
			{Port: strconv.Itoa(int(gen.DefaultPort)), Proto: "tcp", Host: nebula.FirewallAny},
		},
	}
	switch role {
	case "packager":
		// Live streams, from transcoders only.
		fw.Inbound = append(fw.Inbound, nebula.FirewallRule{Port: udpPorts, Proto: "udp", Group: "transcoder"})
	case "transcoder":
		// VOD renditions, fetched by packagers only.
		fw.Inbound = append(fw.Inbound, nebula.FirewallRule{Port: strconv.Itoa(int(workPort)), Proto: "tcp", Group: "packager"})
	}
	return fw
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func fail(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
