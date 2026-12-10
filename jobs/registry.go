package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

// Registry maps job kinds to their workers. Build it at start-up with
// [Register]; a [Client] only claims the kinds in its registry, so a job
// enqueued by a newer deploy waits instead of failing on an older worker.
type Registry struct {
	mu       sync.RWMutex
	entries  map[string]*entry
	periodic []Periodic // from PeriodicFunc
}

type entry struct {
	kind    string
	timeout time.Duration // 0: client default; <0: none
	work    func(ctx context.Context, row Row) error
}

// NewRegistry returns an empty Registry.
func NewRegistry() *Registry { return &Registry{entries: map[string]*entry{}} }

// Register adds w as the worker of T's kind. It fails when the kind is
// invalid or already registered.
func Register[T Args](r *Registry, w Worker[T]) error {
	if r == nil || w == nil {
		return errors.New("jobs: nil registry or worker")
	}
	var zero T
	kind := zero.Kind()
	if !kindRE.MatchString(kind) {
		return fmt.Errorf("jobs: invalid kind %q", kind)
	}
	e := &entry{kind: kind}
	if t, ok := any(w).(interface{ Timeout() time.Duration }); ok {
		e.timeout = t.Timeout()
	}
	e.work = func(ctx context.Context, row Row) error {
		j := &Job[T]{Row: row}
		if err := json.Unmarshal(row.RawArgs, &j.Args); err != nil {
			return Cancel(fmt.Errorf("decode args of kind %q: %w", kind, err))
		}
		return w.Work(ctx, j)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.add(e)
}

// add stores e. r.mu is held.
func (r *Registry) add(e *entry) error {
	if _, dup := r.entries[e.kind]; dup {
		return fmt.Errorf("jobs: kind %q already registered", e.kind)
	}
	r.entries[e.kind] = e
	return nil
}

// PeriodicFunc registers fn as the worker of kind and runs it every interval
// (at least 1 second), once across all replicas, on every [Client] built with
// r. It is [Register] and [Every] in one call, for a task without arguments;
// use those two for a task that needs its own timeout or insert options.
// Call it before [NewClient].
func PeriodicFunc(r *Registry, kind string, interval time.Duration, fn func(context.Context) error) error {
	if r == nil || fn == nil {
		return errors.New("jobs: nil registry or func")
	}
	if !kindRE.MatchString(kind) {
		return fmt.Errorf("jobs: invalid kind %q", kind)
	}
	if interval < time.Second {
		return fmt.Errorf("jobs: kind %q: interval %s is shorter than 1s", kind, interval)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.add(&entry{kind: kind, work: func(ctx context.Context, _ Row) error { return fn(ctx) }}); err != nil {
		return err
	}
	r.periodic = append(r.periodic, Every(interval, func() Args { return funcArgs{kind} }))
	return nil
}

// funcArgs are the args of a [PeriodicFunc] run: none.
type funcArgs struct{ kind string }

func (a funcArgs) Kind() string { return a.kind }

func (r *Registry) schedules() []Periodic {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return slices.Clone(r.periodic)
}

func (r *Registry) get(kind string) *entry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.entries[kind]
}

// Kinds returns the registered kinds, sorted.
func (r *Registry) Kinds() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.entries))
	for k := range r.entries {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
