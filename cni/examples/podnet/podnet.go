// Package podnet is what the examples' workers share: an nginx pod that
// says who called it, and an actor that has the pod call every other
// node's pod by address.
package podnet

import (
	"fmt"
	"net/netip"
	"strings"
	"time"

	"ergo.services/ergo/act"
	"ergo.services/ergo/gen"
	"github.com/paulgrammer/ergo/cni"
	"github.com/paulgrammer/ergo/cri"
)

// Pod is the name of each worker's pod.
const Pod = "web"

// Cluster is the range every pod address comes from.
var Cluster = netip.MustParsePrefix("10.244.0.0/16")

// nginx answers with the pod's host name and the address the request came
// from: the calling pod's own, as nothing on the way rewrites it.
const nginx = `cat > /etc/nginx/conf.d/default.conf <<'CONF'
server {
    listen 80;
    location / {
        default_type text/plain;
        return 200 "hello from $hostname ($server_addr), you came from $remote_addr\n";
    }
}
CONF
exec nginx -g 'daemon off;'`

// WebPod is the worker's pod, kept running by the cri application.
func WebPod() cri.Pod {
	return cri.Pod{Name: Pod, Containers: []cri.Container{{
		Name: "nginx", Image: "docker.io/library/nginx:1.27", Command: []string{"sh", "-c", nginx},
	}}}
}

// Caller has the local pod call the pod of every other node holding a
// subnet, every few seconds, and logs what came back.
type Caller struct {
	act.Actor
}

type tick struct{}

func (c *Caller) Init(args ...any) error {
	if _, err := cni.Monitor(c); err != nil {
		return err
	}
	_, err := c.SendAfter(c.PID(), tick{}, 5*time.Second)
	return err
}

// HandleEvent logs the pod network's events.
func (c *Caller) HandleEvent(message gen.MessageEvent) error {
	switch m := message.Message.(type) {
	case cni.SubnetAssigned:
		c.Log().Info("podnet: this node's pod subnet is %s", m.Lease.Subnet)
	case cni.NetworkReady:
		c.Log().Info("podnet: pod network ready")
	case cni.NetworkDown:
		c.Log().Info("podnet: pod network not ready: %s", m.Reason)
	}
	return nil
}

func (c *Caller) HandleMessage(from gen.PID, message any) error {
	if _, ok := message.(tick); ok == false {
		return nil
	}
	defer c.SendAfter(c.PID(), tick{}, 5*time.Second) //nolint:errcheck // stops with the node
	mine, err := cri.Get(c, Pod)
	if err != nil || mine.IP == "" {
		return nil
	}
	leases, err := cni.Leases(c)
	if err != nil {
		c.Log().Warning("podnet: leases: %s", err)
		return nil
	}
	for _, l := range leases {
		if l.Node == c.Node().Name() {
			continue
		}
		// The other node's pod, asked over the Ergo network.
		theirs, err := cri.GetOn(c, l.Node, Pod)
		if err != nil || theirs.IP == "" {
			continue
		}
		r, err := cri.ExecSync(c, Pod, "nginx",
			[]string{"curl", "-sS", "-m", "3", "http://" + theirs.IP + "/"}, 10*time.Second)
		switch {
		case err != nil:
			c.Log().Warning("podnet: %s -> %s: %s", mine.IP, theirs.IP, err)
		case r.ExitCode != 0:
			c.Log().Warning("podnet: pod %s -> pod %s on %s: %s", mine.IP, theirs.IP, l.Node, strings.TrimSpace(string(r.Stderr)))
		default:
			c.Log().Info("podnet: pod %s -> pod %s on %s (subnet %s): %s",
				mine.IP, theirs.IP, l.Node, l.Subnet, strings.TrimSpace(string(r.Stdout)))
		}
	}
	return nil
}

// Name is a node name for a host.
func Name(host string) gen.Atom {
	return gen.Atom(fmt.Sprintf("node@%s", host))
}
