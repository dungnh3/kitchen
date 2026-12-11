package envelope_test

import (
	"encoding/json"
	"sync"
	"testing"

	"github.com/dungnh3/kitchen/ids"
	"github.com/dungnh3/kitchen/sse"
	"github.com/dungnh3/kitchen/sse/envelope"
)

// TestBuilderEventIDConcurrent checks that builders on many goroutines
// produce unique, canonical UUIDv7 event IDs, increasing per builder.
func TestBuilderEventIDConcurrent(t *testing.T) {
	const workers, per = 8, 500
	results := make([][]string, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			b := envelope.NewBuilder("run", "app", "user")
			for range per {
				e, err := b.BuildText(sse.TypeToken, "x")
				if err != nil {
					t.Error(err)
					return
				}
				results[w] = append(results[w], e.EventID)
			}
		})
	}
	wg.Wait()

	seen := make(map[string]bool, workers*per)
	for w, out := range results {
		for i, s := range out {
			id, err := ids.Parse(s)
			if err != nil || id.Version() != 7 || id.String() != s {
				t.Fatalf("worker %d: event_id %q is not a canonical UUIDv7: %v", w, s, err)
			}
			if i > 0 && s <= out[i-1] {
				t.Fatalf("worker %d: event_id not increasing: %s then %s", w, out[i-1], s)
			}
			if seen[s] {
				t.Fatalf("duplicate event_id %s", s)
			}
			seen[s] = true
		}
	}
}

// TestEncoderResumeIDIsStreamID checks that the SSE id a client sends back
// as Last-Event-ID is the transport (stream) ID, not the envelope
// event_id, so resume does not depend on event_id order across the ULID to
// UUIDv7 switch.
func TestEncoderResumeIDIsStreamID(t *testing.T) {
	tests := []struct {
		name    string
		eventID string
	}{
		{"uuidv7 event_id", ids.New().String()},
		{"legacy ULID event_id", "01JD49BP00AAAAAAAAAAAAAAAA"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e, err := envelope.NewBuilder("run", "app", "user").WithEventID(tt.eventID).BuildText(sse.TypeToken, "hi")
			if err != nil {
				t.Fatal(err)
			}
			data, err := json.Marshal(e)
			if err != nil {
				t.Fatal(err)
			}
			const streamID = "1700000000000-0"
			got := envelope.NewEncoder().Encode(nil, sse.Message{ID: streamID, Type: sse.TypeToken, Data: data})
			if len(got) != 1 || got[0].ID != streamID || string(got[0].Data) != "hi" {
				t.Fatalf("Encode = %+v", got)
			}
		})
	}
}
