package flagutil

import (
	"flag"
	"fmt"
	"os"
	"strings"
)

// New returns a FlagSet that reports parsing errors to stderr like the top-level commands do.
func New(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	return fs
}

func RequireString(name string, value string, detail string) error {
	if strings.TrimSpace(value) != "" {
		return nil
	}
	return MissingRequired(name, detail)
}

func MissingRequired(name string, detail string) error {
	if detail == "" {
		return fmt.Errorf("missing required -%s", name)
	}
	return fmt.Errorf("missing required -%s %s", name, detail)
}

func ParseCommaSeparated(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	values := parts[:0]
	for _, part := range parts {
		value := strings.TrimSpace(part)
		if value != "" {
			values = append(values, value)
		}
	}
	return values
}
