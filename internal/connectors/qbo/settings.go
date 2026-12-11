package qbo

import (
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strings"
)

// Settings are the connector settings of a QuickBooks Online connection.
//
//	settings:
//	  realm_id: "9130000000000000"
//	  environment: production        # production | sandbox
//	  minor_version: 75
//	  objects: [Customer, Vendor]
//	  inactive_as_deleted: true      # Active=false is reported as a tombstone
type Settings struct {
	RealmID      string   `yaml:"realm_id"`
	Environment  string   `yaml:"environment"`
	MinorVersion int      `yaml:"minor_version"`
	Objects      []string `yaml:"objects"`
	// InactiveAsDeleted reports deactivated records as tombstones. QuickBooks
	// name-list entities cannot be hard-deleted through the API; deactivation
	// is their deletion (and the connector's delete action). Default true.
	InactiveAsDeleted *bool `yaml:"inactive_as_deleted"`
	// APIBase overrides the environment's API host (for example a regional
	// or proxy endpoint). It must be https, except for loopback test hosts.
	APIBase string `yaml:"api_base"`
}

const (
	productionBase = "https://quickbooks.api.intuit.com"
	sandboxBase    = "https://sandbox-quickbooks.api.intuit.com"
	// defaultMinorVersion is sent with every request. Intuit discontinued
	// minor versions 1-74 on 2025-08-01 and answers them as 75.
	defaultMinorVersion = 75
)

// objectInfo describes a supported entity.
type objectInfo struct {
	// name is the entity name as used in queries, CDC and response wrappers.
	name string
	// resource is the lower-case path segment for create and update.
	resource string
}

// supportedObjects are the name-list entities this connector synchronises.
// They share the properties the write protocol relies on: a unique
// DisplayName across Customer, Vendor and Employee (natural key for create
// verification), an Active flag (deactivate as delete), SyncToken
// (conditional update), CDC and webhook support.
var supportedObjects = map[string]objectInfo{
	"Customer": {name: "Customer", resource: "customer"},
	"Vendor":   {name: "Vendor", resource: "vendor"},
	"Employee": {name: "Employee", resource: "employee"},
}

var realmRE = regexp.MustCompile(`^[0-9]{1,32}$`)

func (s *Settings) validate(connID string) error {
	var errs []string
	add := func(f string, a ...any) { errs = append(errs, fmt.Sprintf(f, a...)) }
	if !realmRE.MatchString(s.RealmID) {
		add("realm_id must be the numeric QuickBooks company id")
	}
	switch s.Environment {
	case "":
		s.Environment = "production"
	case "production", "sandbox":
	default:
		add("environment must be production or sandbox, got %q", s.Environment)
	}
	if s.MinorVersion == 0 {
		s.MinorVersion = defaultMinorVersion
	} else if s.MinorVersion < defaultMinorVersion {
		add("minor_version %d is retired (Intuit answers it as %d); use %d or later", s.MinorVersion, defaultMinorVersion, defaultMinorVersion)
	}
	if len(s.Objects) == 0 {
		add("objects must list at least one of Customer, Vendor, Employee")
	}
	seen := map[string]bool{}
	for _, o := range s.Objects {
		if _, ok := supportedObjects[o]; !ok {
			add("object %q is not supported (Customer, Vendor, Employee)", o)
		}
		if seen[o] {
			add("object %q listed twice", o)
		}
		seen[o] = true
	}
	if s.InactiveAsDeleted == nil {
		t := true
		s.InactiveAsDeleted = &t
	}
	if s.APIBase != "" {
		if err := checkBase(s.APIBase); err != nil {
			add("api_base: %v", err)
		}
		s.APIBase = strings.TrimRight(s.APIBase, "/")
	}
	if len(errs) > 0 {
		return fmt.Errorf("qbo: connection %s settings: %s", connID, strings.Join(errs, "; "))
	}
	return nil
}

func (s *Settings) baseURL() string {
	switch {
	case s.APIBase != "":
		return s.APIBase
	case s.Environment == "sandbox":
		return sandboxBase
	}
	return productionBase
}

func checkBase(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Path != "" && u.Path != "/") || u.RawQuery != "" {
		return fmt.Errorf("%q must be a scheme and host only", raw)
	}
	if u.Scheme == "https" {
		return nil
	}
	if u.Scheme == "http" {
		if ip := net.ParseIP(u.Hostname()); (ip != nil && ip.IsLoopback()) || u.Hostname() == "localhost" {
			return nil
		}
	}
	return fmt.Errorf("%q must use https", raw)
}
