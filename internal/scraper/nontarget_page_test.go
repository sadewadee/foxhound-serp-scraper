//go:build playwright

package scraper

import (
	"slices"
	"testing"
)

func TestFilterEmails_RejectsGovernment(t *testing.T) {
	in := []string{
		"info@health.gov.in", "a@medicalboard.ok.gov", "b@sop.gov.pl",
		"c@minhacienda.gov.co", "d@x.go.th", "e@agency.mil", "f@ec.europa.eu",
		"teacher@school.edu", "t@uni.ac.uk", "x@x.edu.vn", "yoga@gmail.com", "hello@studio.com",
	}
	got := FilterEmails(in)
	want := []string{"teacher@school.edu", "t@uni.ac.uk", "x@x.edu.vn", "yoga@gmail.com", "hello@studio.com"}
	if !slices.Equal(got, want) {
		t.Errorf("FilterEmails = %v, want %v", got, want)
	}
}

func TestNonTargetPage(t *testing.T) {
	cases := []struct {
		name, html, want string
	}{
		{"title", `<html><head><title>TUNAI777 Situs Link Slot Gacor</title></head><body>x</body></html>`, "gambling"},
		{"meta description", `<html><head><title>Home</title><meta name="description" content="Best online casino bonus"></head></html>`, "gambling"},
		{"og description", `<html><head><title>Home</title><meta property="og:description" content="Daftar togel resmi"></head></html>`, "gambling"},
		{"h1", `<html><head><title>Home</title></head><body><h1>Situs Slot Gacor</h1></body></html>`, "gambling"},
		{"yoga", `<html><head><title>Hot Yoga Studio</title><meta name="description" content="Book your slot online"></head><body><h1>Welcome</h1></body></html>`, ""},
		{"empty", ``, ""},
	}
	for _, c := range cases {
		if got := NonTargetPage([]byte(c.html)); got != c.want {
			t.Errorf("%s: NonTargetPage = %q, want %q", c.name, got, c.want)
		}
	}
}
