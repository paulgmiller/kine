package mux

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
)

const registry = "/registry/"

// collection returns a resource's exact storage root and database name.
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

// The double underscore cannot occur in a name derived from valid DNS labels.
func shorten(name string, limit int) string {
	if len(name) <= limit {
		return name
	}
	sum := sha256.Sum256([]byte(name))
	return name[:limit-18] + "__" + hex.EncodeToString(sum[:8])
}

func route(key, end string) (string, error) {
	if key == "" {
		return "", crossRange
	}
	root, name := collection(key)
	if end == "" || end == key+"\x00" {
		return name, nil
	}
	// Intervals entirely outside the registry use the default database.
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
