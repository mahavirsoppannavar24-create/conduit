package connector

import "testing"

func TestCheckAPIBase(t *testing.T) {
	ok := []string{
		"https://api.hubapi.com",
		"https://api.clickup.com/api",
		"http://127.0.0.1:8080",
		"http://127.1.2.3",
		"http://[::1]:9000/api",
		"http://localhost:3000",
	}
	for _, raw := range ok {
		if err := CheckAPIBase(raw); err != nil {
			t.Errorf("CheckAPIBase(%q) = %v, want nil", raw, err)
		}
	}
	bad := []string{
		"http://api.hubapi.com",
		"http://10.0.0.5:8080",
		"http://localhost.example.com",
		"ftp://api.example.com",
		"api.hubapi.com",
		"/relative",
		"",
	}
	for _, raw := range bad {
		if err := CheckAPIBase(raw); err == nil {
			t.Errorf("CheckAPIBase(%q) = nil, want an error", raw)
		}
	}
}
