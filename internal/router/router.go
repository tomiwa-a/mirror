package router

import (
	"fmt"
	"path"
	"slices"
)

type Route struct {
	Pattern string
	Sink    string
}

type Router struct {
	routes []Route
}

func New(routes []Route) (*Router, error) {
	for _, route := range routes {
		if _, err := path.Match(route.Pattern, ""); err != nil {
			return nil, fmt.Errorf("route %q: %w", route.Pattern, err)
		}
	}
	return &Router{routes: routes}, nil
}

// Match returns every sink with a matching route, in config order and without
// repeats. An event can fan out to several sinks; none means it is unrouted.
func (r *Router) Match(eventType string) []string {
	var sinks []string
	for _, route := range r.routes {
		if ok, _ := path.Match(route.Pattern, eventType); ok && !slices.Contains(sinks, route.Sink) {
			sinks = append(sinks, route.Sink)
		}
	}
	return sinks
}
