package tailscale

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"time"
)

// identity is what a node answers on IdentityPort: the Ergo node it runs and
// how to reach that node's acceptor.
type identity struct {
	Node    string `json:"node"`
	Port    uint16 `json:"port"`
	TLS     bool   `json:"tls"`
	Version string `json:"version"`
}

// identityPath is the HTTP path the identity is served on.
const identityPath = "/ergo/identity"

// maxIdentitySize bounds an identity reply: a peer must not make us read an
// unbounded body.
const maxIdentitySize = 4096

// serveIdentity answers identity requests on l until the server is closed.
func serveIdentity(l net.Listener, id identity) *http.Server {
	body, _ := json.Marshal(id)
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+identityPath, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(body)
	})
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	go srv.Serve(l)
	return srv
}

// fetchIdentity asks the node at addr (a tailnet address) who it is, over
// dial.
func fetchIdentity(ctx context.Context, dial func(ctx context.Context, network, addr string) (net.Conn, error), addr string, port uint16) (identity, error) {
	client := &http.Client{
		Transport: &http.Transport{
			DialContext:       dial,
			DisableKeepAlives: true,
		},
	}
	url := "http://" + net.JoinHostPort(addr, strconv.Itoa(int(port))) + identityPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return identity{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return identity{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return identity{}, fmt.Errorf("identity: %s", resp.Status)
	}
	var id identity
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxIdentitySize)).Decode(&id); err != nil {
		return identity{}, fmt.Errorf("identity: %w", err)
	}
	if id.Node == "" {
		return identity{}, errors.New("identity: no node name")
	}
	return id, nil
}
