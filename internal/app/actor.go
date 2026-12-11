package app

import (
	"os"
	"os/user"
)

// Actor names who runs a command, for audit entries: CONDUIT_ACTOR when set
// (an operator name or a job id), otherwise the operating-system user.
func Actor(getenv func(string) string) string {
	if v := getenv("CONDUIT_ACTOR"); v != "" {
		return v
	}
	if u, err := user.Current(); err == nil && u.Username != "" {
		return u.Username
	}
	if v := getenv("USER"); v != "" {
		return v
	}
	h, _ := os.Hostname()
	return "operator@" + h
}
