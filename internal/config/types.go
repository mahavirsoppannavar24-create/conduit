package config

import (
	"fmt"
	"os"
	"regexp"
	"time"

	"go.yaml.in/yaml/v3"
)

// Secret is a reference to an environment variable holding a secret value.
// The YAML form is the string "${env:NAME}"; literal values are rejected so
// that secrets cannot be committed in configuration files.
type Secret struct {
	Env string
}

var secretRE = regexp.MustCompile(`^\$\{env:([A-Za-z_][A-Za-z0-9_]*)\}$`)

// UnmarshalYAML implements yaml.Unmarshaler.
func (s *Secret) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode {
		return fmt.Errorf("line %d: secret must be a string", n.Line)
	}
	if n.Value == "" {
		*s = Secret{}
		return nil
	}
	m := secretRE.FindStringSubmatch(n.Value)
	if m == nil {
		return fmt.Errorf("line %d: secrets must be environment references like ${env:NAME}, not literal values", n.Line)
	}
	s.Env = m[1]
	return nil
}

// MarshalYAML implements yaml.Marshaler.
func (s Secret) MarshalYAML() (any, error) {
	if s.Env == "" {
		return "", nil
	}
	return "${env:" + s.Env + "}", nil
}

// IsZero reports whether no secret is configured.
func (s Secret) IsZero() bool { return s.Env == "" }

// Value reads the secret from the environment at the time of the call.
func (s Secret) Value() (string, error) {
	if s.Env == "" {
		return "", fmt.Errorf("config: secret not configured")
	}
	v, ok := os.LookupEnv(s.Env)
	if !ok || v == "" {
		return "", fmt.Errorf("config: environment variable %s is not set", s.Env)
	}
	return v, nil
}

// String never reveals the value.
func (s Secret) String() string {
	if s.Env == "" {
		return "<unset>"
	}
	return "${env:" + s.Env + "}"
}

// Duration is a time.Duration written as a Go duration string ("90s", "15m").
type Duration struct {
	D time.Duration
}

// UnmarshalYAML implements yaml.Unmarshaler.
func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode {
		return fmt.Errorf("line %d: duration must be a string", n.Line)
	}
	v, err := time.ParseDuration(n.Value)
	if err != nil {
		return fmt.Errorf("line %d: %w", n.Line, err)
	}
	if v < 0 {
		return fmt.Errorf("line %d: negative duration", n.Line)
	}
	d.D = v
	return nil
}

// MarshalYAML implements yaml.Marshaler.
func (d Duration) MarshalYAML() (any, error) { return d.D.String(), nil }
