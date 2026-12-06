package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"regexp"

	"go.yaml.in/yaml/v4"
)

// envRef matches $$ (a literal $), ${NAME} and ${NAME:-default}.
var envRef = regexp.MustCompile(`\$\$|\$\{([A-Za-z_][A-Za-z0-9_]*)(:-([^}]*))?\}`)

// expandEnv replaces environment references in the YAML's scalar values, so
// secrets can stay out of the file. Comments are left alone. A reference to
// an unset variable without a default is an error, never an empty string.
func expandEnv(b []byte) ([]byte, error) {
	if !bytes.Contains(b, []byte("$")) {
		return b, nil // keeps the file as written, so error line numbers match
	}
	var root yaml.Node
	if err := yaml.Unmarshal(b, &root); err != nil {
		return nil, err
	}
	if root.Kind == 0 {
		return b, nil // empty file: Load reports it
	}
	var errs []error
	var walk func(n *yaml.Node)
	walk = func(n *yaml.Node) {
		if n.Kind == yaml.ScalarNode && envRef.MatchString(n.Value) {
			n.Value = envRef.ReplaceAllStringFunc(n.Value, func(m string) string {
				if m == "$$" {
					return "$"
				}
				sub := envRef.FindStringSubmatch(m)
				v, ok := os.LookupEnv(sub[1])
				switch {
				case sub[2] != "" && v == "":
					return sub[3]
				case !ok:
					errs = append(errs, fmt.Errorf("line %d: environment variable %s is not set", n.Line, sub[1]))
				}
				return v
			})
			if n.Style == 0 {
				n.Tag = "" // unquoted: let the expanded value resolve, e.g. to an int
			}
		}
		for _, c := range n.Content {
			walk(c)
		}
	}
	walk(&root)
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return yaml.Marshal(&root)
}
