// Package adapters defines wake adapters that deliver Agent Mesh messages
// directly to local coding-agent sessions without waiting for a hook turn.
package adapters

import "context"

// Target identifies a live local session that an adapter may be able to wake.
type Target struct {
	Tool              string
	ExternalSessionID string
	Surface           string
	State             string
	Cwd               string
	TmuxPane          string
	Pid               int
}

// Adapter knows how to deliver a rendered mesh message directly to matching
// local sessions.
type Adapter interface {
	Name() string
	Available() bool
	CanWake(t Target) bool
	Wake(ctx context.Context, t Target, text string) error
}

// Registry holds wake adapters in priority order.
type Registry struct {
	adapters []Adapter
}

// NewRegistry returns a Registry that evaluates adapters in the order given.
func NewRegistry(adapters ...Adapter) *Registry {
	list := make([]Adapter, 0, len(adapters))
	for _, a := range adapters {
		if a != nil {
			list = append(list, a)
		}
	}
	return &Registry{adapters: list}
}

// For returns the first adapter in priority order that is currently Available
// and CanWake target t, or nil if none applies.
func (r *Registry) For(t Target) Adapter {
	if r == nil {
		return nil
	}
	for _, a := range r.adapters {
		if a.Available() && a.CanWake(t) {
			return a
		}
	}
	return nil
}

// Capabilities returns "wake:<name>" for every adapter in the registry that is
// currently Available, preserving registration order without duplicates.
func (r *Registry) Capabilities() []string {
	if r == nil {
		return nil
	}
	var caps []string
	seen := make(map[string]bool, len(r.adapters))
	for _, a := range r.adapters {
		if !a.Available() {
			continue
		}
		capName := "wake:" + a.Name()
		if !seen[capName] {
			seen[capName] = true
			caps = append(caps, capName)
		}
	}
	return caps
}
