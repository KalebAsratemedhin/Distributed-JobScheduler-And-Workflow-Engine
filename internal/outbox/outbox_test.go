package outbox_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/outbox"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

func event() store.OutboxEvent {
	return store.OutboxEvent{
		ID: uuid.New(), Type: store.EventRunFinished, Attempt: 1,
		Payload: json.RawMessage(`{"run_id":"r","state":"SUCCEEDED"}`), CreatedAt: time.Now(),
	}
}

func sinkStats(t *testing.T, url string) outbox.SinkStats {
	t.Helper()
	resp, err := http.Get(url + "/events")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var st outbox.SinkStats
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	return st
}

// The same event delivered three times is processed once and acknowledged
// every time.
func TestSinkDedupesByEventID(t *testing.T) {
	srv := httptest.NewServer((&outbox.Sink{}).Handler())
	defer srv.Close()
	send := outbox.NewHTTPSender(srv.URL + "/events")

	ev := event()
	for i := range 3 {
		ev.Attempt = i + 1
		if err := send.Send(t.Context(), ev); err != nil {
			t.Fatalf("delivery %d: %v", i+1, err)
		}
	}
	if err := send.Send(t.Context(), event()); err != nil {
		t.Fatal(err)
	}

	st := sinkStats(t, srv.URL)
	if st.Unique != 2 || st.Deliveries != 4 || st.Duplicates != 2 {
		t.Errorf("stats = unique %d, deliveries %d, duplicates %d; want 2, 4, 2", st.Unique, st.Deliveries, st.Duplicates)
	}
	got := st.Events[0]
	if got.ID != ev.ID || got.Type != ev.Type || got.Attempt != 1 || string(got.Data) != string(ev.Payload) {
		t.Errorf("recorded %+v, want the first delivery of %+v", got, ev)
	}
}

// Lost ack: the sink processes the event but answers 500. The sender sees
// a failure; the redelivery is a duplicate and succeeds.
func TestSinkLostAck(t *testing.T) {
	sink := &outbox.Sink{FailRate: 1, Rand: func() float64 { return 0 }}
	srv := httptest.NewServer(sink.Handler())
	defer srv.Close()
	send := outbox.NewHTTPSender(srv.URL + "/events")

	ev := event()
	err := send.Send(t.Context(), ev)
	if err == nil || !strings.Contains(err.Error(), "500") {
		t.Fatalf("first delivery error = %v, want a 500", err)
	}
	if err := send.Send(t.Context(), ev); err != nil {
		t.Fatalf("redelivery: %v, want success (duplicate)", err)
	}
	if st := sinkStats(t, srv.URL); st.Unique != 1 || st.Duplicates != 1 {
		t.Errorf("stats = %+v, want 1 unique, 1 duplicate", st)
	}
}

func TestHTTPSenderRequest(t *testing.T) {
	var gotKey, gotType string
	var got outbox.Envelope
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey, gotType = r.Header.Get("Idempotency-Key"), r.Header.Get("Content-Type")
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	ev := event()
	if err := outbox.NewHTTPSender(srv.URL).Send(t.Context(), ev); err != nil {
		t.Fatalf("Send: %v (202 is a success)", err)
	}
	if gotKey != ev.ID.String() || gotType != "application/json" {
		t.Errorf("headers: Idempotency-Key %q, Content-Type %q", gotKey, gotType)
	}
	if got.ID != ev.ID || got.Type != ev.Type || string(got.Data) != string(ev.Payload) {
		t.Errorf("body = %+v", got)
	}
}

func TestSinkRejectsEventWithoutID(t *testing.T) {
	srv := httptest.NewServer((&outbox.Sink{}).Handler())
	defer srv.Close()
	for _, body := range []string{`{"type":"x"}`, `not json`} {
		resp, err := http.Post(srv.URL+"/events", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", body, resp.StatusCode)
		}
	}
}
