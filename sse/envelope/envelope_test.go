package envelope_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"go.uber.org/goleak"

	"github.com/dungnh3/kitchen/ids"
	"github.com/dungnh3/kitchen/log"
	"github.com/dungnh3/kitchen/sse"
	"github.com/dungnh3/kitchen/sse/envelope"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestBuilderAndParse(t *testing.T) {
	b := envelope.NewBuilder("run1", "app", "u1").WithSource("pod-1")
	e, err := b.BuildText(sse.TypeToken, "hello")
	if err != nil {
		t.Fatal(err)
	}
	if e.TenantID != envelope.DefaultTenant || e.SchemaVersion != "v1" || len(e.EventID) != 36 {
		t.Fatalf("envelope = %+v", e)
	}
	m, err := e.Message()
	if err != nil || m.Type != sse.TypeToken {
		t.Fatalf("Message = %+v, %v", m, err)
	}
	got, err := envelope.Parse(m.Data)
	if err != nil || got.EventID != e.EventID || string(got.Data) != `"hello"` {
		t.Fatalf("Parse = %+v, %v", got, err)
	}

	fixed, err := b.WithEventID("evt-1").BuildJSON("run.started", map[string]int{"n": 1})
	if err != nil || fixed.EventID != "evt-1" {
		t.Fatalf("WithEventID: %+v, %v", fixed, err)
	}
	next, _ := b.BuildJSON("run.started", nil)
	if next.EventID == "evt-1" {
		t.Fatal("WithEventID must apply to one build only")
	}
	if _, err := b.Build("x", json.RawMessage("{bad")); err == nil {
		t.Fatal("invalid JSON accepted")
	}
	if _, err := envelope.NewBuilder("", "a", "u").BuildText("x", ""); !errors.Is(err, envelope.ErrMissingField) {
		t.Fatalf("missing session: %v", err)
	}
	bad := envelope.Envelope{SchemaVersion: "v9", EventID: "1", SessionID: "s", AppID: "a", UserID: "u", EventType: "t"}
	if _, err := bad.Marshal(); !errors.Is(err, envelope.ErrUnsupportedSchema) {
		t.Fatalf("schema: %v", err)
	}
}

// TestBuilderEventID checks that Build fills EventID with an ids.ID
// (UUIDv7) that increases from one event to the next, also within a
// millisecond, and that WithEventID overrides it once.
func TestBuilderEventID(t *testing.T) {
	b := envelope.NewBuilder("r", "a", "u")
	tests := []struct {
		name  string
		fixed string
	}{
		{"generated", ""},
		{"fixed once", "evt-replay-1"},
		{"generated after fixed", ""},
	}
	var prev ids.ID
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.fixed != "" {
				b.WithEventID(tt.fixed)
			}
			e, err := b.BuildText(sse.TypeToken, "x")
			if err != nil {
				t.Fatal(err)
			}
			if tt.fixed != "" {
				if e.EventID != tt.fixed {
					t.Fatalf("EventID = %q, want %q", e.EventID, tt.fixed)
				}
				return
			}
			id, err := ids.Parse(e.EventID)
			if err != nil || id.Version() != 7 {
				t.Fatalf("EventID %q is not a UUIDv7: %v", e.EventID, err)
			}
			if id.Compare(prev) <= 0 {
				t.Fatalf("EventID not increasing: %s then %s", prev, id)
			}
			prev = id
		})
	}
}

func TestBuilderEventIDMonotonic(t *testing.T) {
	b := envelope.NewBuilder("r", "a", "u")
	prev := ""
	for range 1000 {
		e, err := b.BuildText(sse.TypeToken, "x")
		if err != nil {
			t.Fatal(err)
		}
		if e.EventID <= prev {
			t.Fatalf("not monotonic: %s then %s", prev, e.EventID)
		}
		prev = e.EventID
	}
}

func TestEncoderUnwrapsTokens(t *testing.T) {
	e, _ := envelope.NewBuilder("r", "a", "u").BuildText(sse.TypeToken, "Hi\nthere")
	m, _ := e.Message()
	m.ID = "1-0"
	j, _ := envelope.NewBuilder("r", "a", "u").BuildJSON("run.started", map[string]string{"k": "v"})
	jm, _ := j.Message()
	enc := envelope.NewEncoder()
	evs := enc.Encode(nil, m)
	evs = enc.Encode(evs, jm)
	evs = enc.Encode(evs, sse.Message{ID: "3-0", Type: sse.TypeToken, Data: []byte("raw")})
	evs = enc.End(evs, sse.EndDone)
	if string(evs[0].Data) != "Hi\nthere" || evs[0].ID != "1-0" {
		t.Fatalf("token = %+v", evs[0])
	}
	if !strings.Contains(string(evs[1].Data), `"event_type":"run.started"`) {
		t.Fatalf("non-token must keep the envelope: %s", evs[1].Data)
	}
	if string(evs[2].Data) != "raw" || evs[3].Type != sse.TypeDone {
		t.Fatalf("events = %+v", evs)
	}
}

func TestContextValidator(t *testing.T) {
	type ctxKey struct{}
	f := envelope.ContextValidator(envelope.ValidatorConfig{
		Resolve: func(ctx context.Context) envelope.Rule { return ctx.Value(ctxKey{}).(envelope.Rule) },
		Logger:  log.Discard(),
	})
	tok := func(user string) sse.Message {
		e, _ := envelope.NewBuilder("r1", "app", user).BuildText(sse.TypeToken, "x")
		m, _ := e.Message()
		return m
	}
	raw := func(typ string) sse.Message { return sse.Message{Type: typ, Data: []byte("plain")} }
	wrongType := tok("u1")
	wrongType.Type = "run.started"

	tests := []struct {
		rule envelope.Rule
		m    sse.Message
		want sse.Action
	}{
		{envelope.Rule{UserIDs: []string{"u1"}}, tok("u1"), sse.ActionPass},
		{envelope.Rule{UserIDs: []string{"u1"}}, tok("u2"), sse.ActionSkip},
		{envelope.Rule{SessionIDs: []string{"other"}}, tok("u1"), sse.ActionSkip},
		{envelope.Rule{TenantIDs: []string{"t9"}}, tok("u1"), sse.ActionSkip},
		{envelope.Rule{AppIDs: []string{"app"}}, tok("u1"), sse.ActionPass},
		{envelope.Rule{}, tok("u1"), sse.ActionSkip}, // no rule: fail closed
		{envelope.Rule{AllowAll: true}, tok("u1"), sse.ActionPass},
		{envelope.Rule{AllowAll: true, UserIDs: []string{"u1"}}, tok("u2"), sse.ActionSkip},
		{envelope.Rule{AllowAll: true}, wrongType, sse.ActionSkip},
		{envelope.Rule{}, wrongType, sse.ActionSkip},
		{envelope.Rule{}, raw(sse.TypeToken), sse.ActionSkip}, // secure default
		{envelope.Rule{}, raw("presentation.slide"), sse.ActionPass},
		{envelope.Rule{Raw: envelope.RawRejectAll}, raw("presentation.slide"), sse.ActionSkip},
		{envelope.Rule{Raw: envelope.RawPass}, raw(sse.TypeToken), sse.ActionPass},
	}
	for i, tt := range tests {
		ctx := context.WithValue(context.Background(), ctxKey{}, tt.rule)
		m := tt.m
		got, err := f(ctx)(ctx, &m)
		if err != nil || got != tt.want {
			t.Errorf("case %d: action = %v, %v; want %v", i, got, err, tt.want)
		}
	}
}

func ExampleBuilder() {
	b := envelope.NewBuilder("run_1", "chat", "user_1")
	e, _ := b.WithEventID("0193b8a2-7c4e-7d3a-9f1e-2b6c8d0e4f5a").BuildText(sse.TypeToken, "Hello")
	fmt.Println(e.EventType, e.SessionID, string(e.Data))
	// Output: stream.token run_1 "Hello"
}
