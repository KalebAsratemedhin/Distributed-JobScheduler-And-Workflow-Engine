// Package dockerctl is a minimal client for the Docker Engine API, spoken
// over the daemon's unix socket with net/http. It covers what fault
// injection needs (list a compose project's containers, kill, stop, start,
// pause, unpause, read logs) without pulling in the Docker SDK.
//
// Access to the Docker socket is root on the host. Only the opt-in demo
// service (and, later, the chaos tool) use this package; the engine never
// does.
//
// API reference: https://docs.docker.com/reference/api/engine/
package dockerctl

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ErrNotFound: no such container.
var ErrNotFound = errors.New("dockerctl: no such container")

// Client talks to one Docker daemon.
type Client struct {
	base string // http://docker, or a test server's URL
	http *http.Client
}

// New returns a Client for the daemon listening on the unix socket at
// socketPath (normally /var/run/docker.sock).
func New(socketPath string) *Client {
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", socketPath)
		},
	}
	// The host part is ignored by the dialer; it only has to be valid.
	return &Client{base: "http://docker", http: &http.Client{Transport: tr}}
}

// newWithHTTP returns a Client on an ordinary HTTP base URL (tests).
func newWithHTTP(base string, hc *http.Client) *Client {
	return &Client{base: base, http: hc}
}

// Container is one container of a compose project.
type Container struct {
	ID      string // full ID; its first 12 characters are the container's hostname
	Name    string // e.g. workflow-engine-worker-2
	Service string // compose service, e.g. worker
	Number  int    // compose replica number
	State   string // created, running, paused, restarting, exited, dead
	Status  string // human-readable, e.g. "Up 3 minutes (Paused)"
}

// ShortID is the 12-character ID, which Docker also uses as the hostname.
func (c Container) ShortID() string {
	if len(c.ID) > 12 {
		return c.ID[:12]
	}
	return c.ID
}

// List returns every container (running or not) of compose project,
// sorted by service and replica number.
func (c *Client) List(ctx context.Context, project string) ([]Container, error) {
	filters, _ := json.Marshal(map[string][]string{"label": {"com.docker.compose.project=" + project}})
	q := url.Values{"all": {"1"}, "filters": {string(filters)}}
	var raw []struct {
		ID     string            `json:"Id"`
		Names  []string          `json:"Names"`
		State  string            `json:"State"`
		Status string            `json:"Status"`
		Labels map[string]string `json:"Labels"`
	}
	if err := c.do(ctx, http.MethodGet, "/containers/json?"+q.Encode(), &raw); err != nil {
		return nil, fmt.Errorf("list containers: %w", err)
	}
	out := make([]Container, 0, len(raw))
	for _, r := range raw {
		name := ""
		if len(r.Names) > 0 {
			name = strings.TrimPrefix(r.Names[0], "/")
		}
		n, _ := strconv.Atoi(r.Labels["com.docker.compose.container-number"])
		out = append(out, Container{
			ID: r.ID, Name: name, Service: r.Labels["com.docker.compose.service"], Number: n,
			State: r.State, Status: r.Status,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Service != out[j].Service {
			return out[i].Service < out[j].Service
		}
		return out[i].Number < out[j].Number
	})
	return out, nil
}

// Kill sends SIGKILL: the process dies at once, with no graceful shutdown.
func (c *Client) Kill(ctx context.Context, id string) error {
	return c.action(ctx, id, "kill", nil)
}

// Stop sends SIGTERM and waits up to grace before SIGKILL, like docker
// stop. It returns once the container has stopped.
func (c *Client) Stop(ctx context.Context, id string, grace time.Duration) error {
	return c.action(ctx, id, "stop", url.Values{"t": {strconv.Itoa(int(grace.Seconds()))}})
}

// Start starts a stopped container.
func (c *Client) Start(ctx context.Context, id string) error {
	return c.action(ctx, id, "start", nil)
}

// Pause freezes every process of the container (cgroup freezer): like a
// long GC pause or a stopped VM, the process can't run timers or notice
// anything until Unpause.
func (c *Client) Pause(ctx context.Context, id string) error {
	return c.action(ctx, id, "pause", nil)
}

// Unpause resumes a paused container.
func (c *Client) Unpause(ctx context.Context, id string) error {
	return c.action(ctx, id, "unpause", nil)
}

// Disconnect removes the container from network (a network partition: the
// process keeps running but can reach nothing on that network, the
// database included). Force also works on a paused or stopped container.
func (c *Client) Disconnect(ctx context.Context, network, id string) error {
	body := map[string]any{"Container": id, "Force": true}
	if err := c.doBody(ctx, http.MethodPost, "/networks/"+url.PathEscape(network)+"/disconnect", body); err != nil {
		return fmt.Errorf("disconnect %s from %s: %w", id, network, err)
	}
	return nil
}

// Connect attaches the container to network again. aliases are its DNS
// names on that network; pass the compose service name so other services
// (Prometheus) still resolve it after a partition heals.
func (c *Client) Connect(ctx context.Context, network, id string, aliases ...string) error {
	body := map[string]any{"Container": id}
	if len(aliases) > 0 {
		body["EndpointConfig"] = map[string]any{"Aliases": aliases}
	}
	if err := c.doBody(ctx, http.MethodPost, "/networks/"+url.PathEscape(network)+"/connect", body); err != nil {
		return fmt.Errorf("connect %s to %s: %w", id, network, err)
	}
	return nil
}

func (c *Client) action(ctx context.Context, id, verb string, q url.Values) error {
	path := "/containers/" + url.PathEscape(id) + "/" + verb
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	if err := c.do(ctx, http.MethodPost, path, nil); err != nil {
		return fmt.Errorf("%s %s: %w", verb, id, err)
	}
	return nil
}

// Logs returns the container's log lines (stdout and stderr) written since
// since.
func (c *Client) Logs(ctx context.Context, id string, since time.Time) ([]string, error) {
	q := url.Values{"stdout": {"1"}, "stderr": {"1"}, "since": {strconv.FormatInt(since.Unix(), 10)}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		c.base+"/containers/"+url.PathEscape(id)+"/logs?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("logs %s: %w", id, err)
	}
	defer resp.Body.Close()
	if err := checkStatus(resp); err != nil {
		return nil, fmt.Errorf("logs %s: %w", id, err)
	}
	// Our containers have no TTY, so the stream is multiplexed. Read it
	// whole: logs are bounded by since.
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("logs %s: %w", id, err)
	}
	return splitLines(demux(body)), nil
}

// demux strips the 8-byte frame headers of a multiplexed log stream:
// [stream type, 0, 0, 0, payload length (uint32, big endian)] + payload.
// A stream that doesn't start with a valid header (a TTY container) is
// returned as is.
func demux(b []byte) []byte {
	if len(b) < 8 || b[0] > 2 || b[1] != 0 || b[2] != 0 || b[3] != 0 {
		return b
	}
	var out bytes.Buffer
	for len(b) >= 8 {
		n := int(binary.BigEndian.Uint32(b[4:8]))
		b = b[8:]
		if n > len(b) {
			n = len(b)
		}
		out.Write(b[:n])
		b = b[n:]
	}
	return out.Bytes()
}

func splitLines(b []byte) []string {
	var lines []string
	sc := bufio.NewScanner(bytes.NewReader(b))
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		if l := sc.Text(); l != "" {
			lines = append(lines, l)
		}
	}
	return lines
}

// do sends a request and decodes a JSON response into out (if non-nil).
func (c *Client) do(ctx context.Context, method, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if err := checkStatus(resp); err != nil {
		return err
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// doBody sends a request with a JSON body and discards the response body.
func (c *Client) doBody(ctx context.Context, method, path string, body any) error {
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if err := checkStatus(resp); err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

// checkStatus maps the daemon's answer to an error. 304 is "already in
// that state" (start a running container, stop a stopped one): not an
// error for us.
func checkStatus(resp *http.Response) error {
	switch {
	case resp.StatusCode < 300 || resp.StatusCode == http.StatusNotModified:
		return nil
	case resp.StatusCode == http.StatusNotFound:
		return ErrNotFound
	}
	var body struct {
		Message string `json:"message"`
	}
	_ = json.NewDecoder(io.LimitReader(resp.Body, 4<<10)).Decode(&body)
	if body.Message == "" {
		body.Message = resp.Status
	}
	return fmt.Errorf("docker: %s", body.Message)
}
