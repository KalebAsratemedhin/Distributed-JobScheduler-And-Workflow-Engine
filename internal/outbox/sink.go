package outbox

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Sink is a demo webhook consumer: it records the events it receives and
// dedupes them by event ID.
//
// FailRate makes it answer 500 to that fraction of *new* events after
// recording them: the "lost ack" case, where the consumer did the work but
// the producer never heard. The relay then redelivers, and the dedupe is
// what keeps the event from being processed twice. With FailRate 0 you only
// see duplicates from relay crashes, which are rare.
//
// The seen-set is in memory, so it forgets on restart. A real consumer
// stores processed IDs durably, ideally in the same transaction as the
// effect of processing the event (an inbox table: the outbox's mirror).
type Sink struct {
	FailRate float64
	Rand     func() float64 // in [0, 1); must be safe for concurrent use
	Log      *slog.Logger

	mu         sync.Mutex
	seen       map[uuid.UUID]bool
	events     []ReceivedEvent
	deliveries int
	duplicates int
}

// ReceivedEvent is one unique event as the sink recorded it.
type ReceivedEvent struct {
	Envelope
	ReceivedAt time.Time `json:"received_at"`
}

// SinkStats is the GET /events response.
type SinkStats struct {
	Unique     int             `json:"unique"`     // distinct event IDs processed
	Deliveries int             `json:"deliveries"` // POSTs received, including duplicates
	Duplicates int             `json:"duplicates"` // POSTs for an ID already processed
	Events     []ReceivedEvent `json:"events"`     // in arrival order
}

// Handler returns the sink's routes:
//
//	POST /events   receive one event (Envelope JSON)
//	GET  /events   SinkStats
//	GET  /healthz
func (s *Sink) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", s.receive)
	mux.HandleFunc("GET /events", s.stats)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func (s *Sink) receive(w http.ResponseWriter, r *http.Request) {
	var ev Envelope
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&ev); err != nil || ev.ID == uuid.Nil {
		http.Error(w, "body must be an event with an id", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	s.deliveries++
	dup := s.seen[ev.ID]
	if dup {
		s.duplicates++
	} else {
		if s.seen == nil {
			s.seen = map[uuid.UUID]bool{}
		}
		s.seen[ev.ID] = true
		s.events = append(s.events, ReceivedEvent{Envelope: ev, ReceivedAt: time.Now()})
	}
	s.mu.Unlock()

	log := s.log().With("event_id", ev.ID, "type", ev.Type, "attempt", ev.Attempt)
	if dup {
		// Already processed: acknowledge without doing it again. 200, not
		// an error: the producer must stop retrying.
		log.Info("duplicate event ignored")
		w.WriteHeader(http.StatusOK)
		return
	}
	if s.FailRate > 0 && s.Rand != nil && s.Rand() < s.FailRate {
		log.Info("event processed, simulating a lost ack (500)")
		http.Error(w, "simulated failure after processing", http.StatusInternalServerError)
		return
	}
	log.Info("event processed")
	w.WriteHeader(http.StatusOK)
}

func (s *Sink) stats(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	st := SinkStats{
		Unique: len(s.events), Deliveries: s.deliveries, Duplicates: s.duplicates,
		Events: append([]ReceivedEvent{}, s.events...),
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(st)
}

func (s *Sink) log() *slog.Logger {
	if s.Log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return s.Log
}
