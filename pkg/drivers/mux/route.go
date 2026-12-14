package mux

import (
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

const registry = "/registry/"

// collection returns a resource's exact storage root and resource name.
// Neither namespace nor object name participates in the route.
func collection(key string) (root, name string) {
	path, ok := strings.CutPrefix(key, registry)
	if !ok {
		return "", "default"
	}
	first, rest, _ := strings.Cut(path, "/")
	switch {
	case first == "services":
		second, _, _ := strings.Cut(rest, "/")
		if second == "specs" || second == "endpoints" {
			return registry + first + "/" + second, first + "_" + second
		}
	case strings.Contains(first, "."):
		resource, _, _ := strings.Cut(rest, "/")
		if len(validation.IsDNS1123Subdomain(first)) == 0 && len(validation.IsDNS1035Label(resource)) == 0 {
			return registry + first + "/" + resource, strings.ReplaceAll(first, ".", "_") + "_" + resource
		}
	case first == "health" || first == "ranges":
		return registry + first, "default"
	case len(validation.IsDNS1035Label(first)) == 0:
		if first == "default" {
			return registry + first, "resource__default"
		}
		return registry + first, first
	}
	return "", "default"
}

func route(key, end string) (string, error) {
	if key == "" {
		return "", crossRange
	}
	root, name := collection(key)
	if end == "" || end == key+"\x00" {
		return name, nil
	}
	// Intervals entirely outside the registry use the default backend.
	if key >= "/registry0" || (end != "\x00" && end <= registry) {
		return "default", nil
	}
	// Within the registry, require the entire interval to fit the collection.
	// Appending '0' gives the exclusive bytewise upper bound of root + "/".
	if root != "" && key != root && end != "\x00" && end <= root+"0" {
		return name, nil
	}
	return "", crossRange
}
