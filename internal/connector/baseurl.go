package connector

import (
	"fmt"
	"net"
	"net/url"
)

// CheckAPIBase validates a provider API base URL taken from configuration.
// Requests to it carry bearer tokens or personal API tokens, so it must use
// https. Plain http is accepted only for loopback hosts (localhost,
// 127.0.0.0/8, ::1), where traffic never leaves the machine; that covers
// local test servers and sidecar proxies that terminate TLS themselves.
func CheckAPIBase(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return fmt.Errorf("%q must be an absolute URL", raw)
	}
	switch u.Scheme {
	case "https":
		return nil
	case "http":
		host := u.Hostname()
		if ip := net.ParseIP(host); (ip != nil && ip.IsLoopback()) || host == "localhost" {
			return nil
		}
	}
	return fmt.Errorf("%q must use https (plain http is accepted only for loopback hosts)", raw)
}
