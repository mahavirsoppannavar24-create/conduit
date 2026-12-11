package oauth

// SetBeforeCommit installs a hook that runs after a refreshed token was
// written and before COMMIT, to model a crash in that window.
func SetBeforeCommit(m *Manager, f func(connectionID string) error) { m.beforeCommit = f }
