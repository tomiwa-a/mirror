package router

import (
	"fmt"
	"path"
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

func (r *Router) Match(eventType string) (string, bool) {
	for _, route := range r.routes {
		if ok, _ := path.Match(route.Pattern, eventType); ok {
			return route.Sink, true
		}
	}
	return "", false
}
