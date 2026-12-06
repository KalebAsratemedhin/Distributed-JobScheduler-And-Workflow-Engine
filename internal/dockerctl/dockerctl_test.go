package dockerctl

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func frame(stream byte, payload string) []byte {
	h := make([]byte, 8)
	h[0] = stream
	binary.BigEndian.PutUint32(h[4:], uint32(len(payload)))
	return append(h, payload...)
}

func TestDemux(t *testing.T) {
	var stream []byte
	stream = append(stream, frame(1, "line one\nline ")...)
	stream = append(stream, frame(2, "two\n")...)
	got := splitLines(demux(stream))
	if len(got) != 2 || got[0] != "line one" || got[1] != "line two" {
		t.Errorf("lines = %q", got)
	}
	// A TTY stream has no headers and passes through.
	if got := splitLines(demux([]byte("plain\ntext\n"))); len(got) != 2 {
		t.Errorf("tty lines = %q", got)
	}
}

func TestListAndActions(t *testing.T) {
	var gotFilter, gotStop string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/containers/json":
			gotFilter = r.URL.Query().Get("filters")
			w.Write([]byte(`[
				{"Id":"bbbbbbbbbbbbffff","Names":["/p-worker-2"],"State":"running","Status":"Up","Labels":{"com.docker.compose.service":"worker","com.docker.compose.container-number":"2"}},
				{"Id":"aaaaaaaaaaaaffff","Names":["/p-worker-1"],"State":"paused","Status":"Up (Paused)","Labels":{"com.docker.compose.service":"worker","com.docker.compose.container-number":"1"}}]`))
		case r.URL.Path == "/containers/missing/kill":
			w.WriteHeader(404)
			w.Write([]byte(`{"message":"No such container: missing"}`))
		case r.URL.Path == "/containers/x/pause":
			w.WriteHeader(409)
			w.Write([]byte(`{"message":"container is already paused"}`))
		case r.URL.Path == "/containers/x/start":
			w.WriteHeader(304) // already running
		case r.URL.Path == "/containers/x/stop":
			gotStop = r.URL.Query().Get("t")
			w.WriteHeader(204)
		default:
			w.WriteHeader(204)
		}
	}))
	defer srv.Close()
	c := newWithHTTP(srv.URL, srv.Client())
	ctx := context.Background()

	cs, err := c.List(ctx, "p")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(gotFilter, "com.docker.compose.project=p") {
		t.Errorf("filter = %s", gotFilter)
	}
	if len(cs) != 2 || cs[0].Name != "p-worker-1" || cs[0].ShortID() != "aaaaaaaaaaaa" || cs[0].State != "paused" {
		t.Errorf("containers = %+v, want sorted by replica number", cs)
	}

	if err := c.Kill(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("kill missing: %v, want ErrNotFound", err)
	}
	if err := c.Pause(ctx, "x"); err == nil || !strings.Contains(err.Error(), "already paused") {
		t.Errorf("pause conflict: %v", err)
	}
	if err := c.Start(ctx, "x"); err != nil {
		t.Errorf("start of a running container: %v, want nil (304)", err)
	}
	if err := c.Stop(ctx, "x", 40*time.Second); err != nil || gotStop != "40" {
		t.Errorf("stop: %v, t=%q", err, gotStop)
	}
}

func TestLogs(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("since") == "" || r.URL.Query().Get("stdout") != "1" {
			t.Errorf("query = %s", r.URL.RawQuery)
		}
		w.Write(frame(1, "{\"msg\":\"a\"}\n{\"msg\":\"b\"}\n"))
	}))
	defer srv.Close()
	lines, err := newWithHTTP(srv.URL, srv.Client()).Logs(context.Background(), "x", time.Now().Add(-time.Minute))
	if err != nil || len(lines) != 2 || lines[1] != `{"msg":"b"}` {
		t.Errorf("lines = %q, err %v", lines, err)
	}
}

func TestNetworkConnectDisconnect(t *testing.T) {
	var paths, bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		paths = append(paths, r.Method+" "+r.URL.Path)
		bodies = append(bodies, string(b))
		w.WriteHeader(200)
	}))
	defer srv.Close()
	c := newWithHTTP(srv.URL, srv.Client())
	ctx := context.Background()

	if err := c.Disconnect(ctx, "p_default", "abc"); err != nil {
		t.Fatal(err)
	}
	if err := c.Connect(ctx, "p_default", "abc", "worker"); err != nil {
		t.Fatal(err)
	}
	if paths[0] != "POST /networks/p_default/disconnect" || paths[1] != "POST /networks/p_default/connect" {
		t.Errorf("paths = %q", paths)
	}
	if !strings.Contains(bodies[0], `"Force":true`) || !strings.Contains(bodies[0], `"Container":"abc"`) {
		t.Errorf("disconnect body = %s", bodies[0])
	}
	if !strings.Contains(bodies[1], `"Aliases":["worker"]`) {
		t.Errorf("connect body = %s", bodies[1])
	}
}
