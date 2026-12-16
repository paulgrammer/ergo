package dns

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"ergo.services/ergo/gen"
)

// directory answers what the server asks: node addresses and application
// instances from the registrar and the overlay, and services' healthy
// instances as the zone actor last checked them. The server's goroutines
// and the actor share it.
type directory struct {
	node    gen.Node
	options Options

	overlay  atomic.Pointer[map[gen.Atom][]netip.Addr] // lower-case node names
	services atomic.Pointer[map[string][]instance]     // healthy instances

	mu    sync.Mutex
	cache map[gen.Atom]cachedAddrs
}

type instance struct {
	node   gen.Atom
	addrs  []netip.Addr
	weight int
}

type cachedAddrs struct {
	addrs   []netip.Addr
	err     error
	expires time.Time
}

// errNoName: the zone has no such name.
var errNoName = errors.New("no such name")

func newDirectory(node gen.Node, options Options) *directory {
	d := &directory{node: node, options: options, cache: map[gen.Atom]cachedAddrs{}}
	empty := map[gen.Atom][]netip.Addr{}
	d.overlay.Store(&empty)
	none := map[string][]instance{}
	d.services.Store(&none)
	return d
}

func (d *directory) resolver() (gen.Resolver, error) {
	r, err := d.node.Network().Registrar()
	if err != nil {
		return nil, err
	}
	return r.Resolver(), nil
}

func (d *directory) setOverlay(addrs map[gen.Atom][]netip.Addr) {
	m := make(map[gen.Atom][]netip.Addr, len(addrs))
	for node, a := range addrs {
		m[gen.Atom(strings.ToLower(string(node)))] = a
	}
	d.overlay.Store(&m)
}

// nodeAddrs returns a node's addresses: on the overlay if it's there,
// otherwise the hosts of its registrar routes (looked up if they are names).
func (d *directory) nodeAddrs(node gen.Atom) ([]netip.Addr, error) {
	node = gen.Atom(strings.ToLower(string(node)))
	if a := (*d.overlay.Load())[node]; len(a) > 0 {
		return a, nil
	}
	d.mu.Lock()
	c, ok := d.cache[node]
	d.mu.Unlock()
	if ok && time.Now().Before(c.expires) {
		return c.addrs, c.err
	}
	addrs, err := d.routeAddrs(node)
	d.mu.Lock()
	d.cache[node] = cachedAddrs{addrs: addrs, err: err, expires: time.Now().Add(d.options.TTL)}
	d.mu.Unlock()
	return addrs, err
}

func (d *directory) routeAddrs(node gen.Atom) ([]netip.Addr, error) {
	r, err := d.resolver()
	if err != nil {
		return nil, err
	}
	routes, err := r.Resolve(node)
	if errors.Is(err, gen.ErrNoRoute) || (err == nil && len(routes) == 0) {
		return nil, errNoName
	}
	if err != nil {
		return nil, err
	}
	var addrs []netip.Addr
	for _, route := range routes {
		host := route.Host
		if host == "" {
			host = node.Host() // a route without a host is at the node's own
		}
		if a, err := netip.ParseAddr(host); err == nil {
			addrs = append(addrs, a.Unmap())
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), DefaultLookupTimeout)
		found, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		cancel()
		if err != nil {
			continue
		}
		for _, a := range found {
			addrs = append(addrs, a.Unmap())
		}
	}
	slices.SortFunc(addrs, func(a, b netip.Addr) int { return a.Compare(b) })
	return slices.Compact(addrs), nil
}

// appRoutes returns where an application runs and is in rotation.
func (d *directory) appRoutes(app, tag gen.Atom, tags []gen.Atom) ([]gen.ApplicationRoute, error) {
	r, err := d.resolver()
	if err != nil {
		return nil, err
	}
	routes, err := r.ResolveApplication(app)
	if err != nil {
		return nil, err
	}
	if tag != "" {
		tags = append(slices.Clone(tags), tag)
	}
	var out []gen.ApplicationRoute
	for _, route := range routes.WithTags(tags...) {
		if route.State != gen.ApplicationStateRunning || route.Weight < 0 {
			continue
		}
		out = append(out, route)
	}
	return out, nil
}

// appAddrs returns the addresses of the nodes running an application.
func (d *directory) appAddrs(app, tag gen.Atom) ([]netip.Addr, error) {
	routes, err := d.appRoutes(app, tag, nil)
	if err != nil {
		return nil, err
	}
	var addrs []netip.Addr
	for _, route := range routes {
		a, err := d.nodeAddrs(route.Node)
		if err != nil {
			continue
		}
		addrs = append(addrs, a...)
	}
	slices.SortFunc(addrs, func(a, b netip.Addr) int { return a.Compare(b) })
	return slices.Compact(addrs), nil
}

// check finds each service's instances and keeps the healthy ones, with why
// the others aren't.
func (d *directory) check() (map[string][]instance, map[string]map[gen.Atom]string) {
	healthy := map[string][]instance{}
	why := map[string]map[gen.Atom]string{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for name, svc := range d.options.Services {
		healthy[name] = nil
		why[name] = map[gen.Atom]string{}
		routes, err := d.appRoutes(svc.Application, "", svc.Tags)
		if err != nil {
			continue
		}
		for _, route := range routes {
			addrs, err := d.nodeAddrs(route.Node)
			if err != nil || len(addrs) == 0 {
				mu.Lock()
				why[name][route.Node] = "no address"
				mu.Unlock()
				continue
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				err := d.probe(name, svc, route.Node, addrs[0])
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					why[name][route.Node] = err.Error()
					return
				}
				healthy[name] = append(healthy[name], instance{node: route.Node, addrs: addrs, weight: route.Weight})
			}()
		}
	}
	wg.Wait()
	for name := range healthy {
		slices.SortFunc(healthy[name], func(a, b instance) int { return strings.Compare(string(a.node), string(b.node)) })
	}
	return healthy, why
}

func (d *directory) probe(name string, svc Service, node gen.Atom, addr netip.Addr) error {
	ctx, cancel := context.WithTimeout(context.Background(), d.options.CheckTimeout)
	defer cancel()
	if svc.Probe != nil {
		return svc.Probe(ctx, node, addr)
	}
	if svc.Check == "" {
		return nil
	}
	host := addr.String()
	if addr.Is6() {
		host = "[" + host + "]"
	}
	target := strings.NewReplacer("{addr}", host, "{port}", fmt.Sprint(svc.Port), "{node}", string(node)).Replace(svc.Check)
	if hostport, ok := strings.CutPrefix(target, "tcp://"); ok {
		var dialer net.Dialer
		c, err := dialer.DialContext(ctx, "tcp", hostport)
		if err != nil {
			return err
		}
		return c.Close()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("%s: %s", target, resp.Status)
	}
	return nil
}
