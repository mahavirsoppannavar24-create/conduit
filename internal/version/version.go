// Package version carries the build version, set at link time with
// -ldflags "-X github.com/conduitsync/conduit/internal/version.Version=...".
package version

// Version is the release version of this build.
var Version = "dev"
