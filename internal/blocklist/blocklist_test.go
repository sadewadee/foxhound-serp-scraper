package blocklist

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNormalize(t *testing.T) {
	cases := []struct{ in, want string }{
		{"example.com", "example.com"},
		{"  Example.COM  ", "example.com"},
		{"0.0.0.0 bad.example.org", "bad.example.org"},
		{"127.0.0.1\tbad.example.org", "bad.example.org"},
		{"0.0.0.0", ""},
		{"0.0.0.0 localhost", ""},
		{"localhost", ""},
		{"# comment", ""},
		{"// comment", ""},
		{"", ""},
		{"gov", ""}, // dotless entry
		{"mil", ""},
		{".leading.example.net", "leading.example.net"},
		{"*.wild.example.net", "wild.example.net"},
		{"www.site.example.net", "site.example.net"},
		{"trail.example.net.", "trail.example.net"},
		{"host.example.org # inline", "host.example.org"},
	}
	for _, c := range cases {
		if got := normalize(c.in); got != c.want {
			t.Errorf("normalize(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestParsers(t *testing.T) {
	collect := func(f func(add func(string)) error) []string {
		var out []string
		if err := f(func(h string) { out = append(out, h) }); err != nil {
			t.Fatal(err)
		}
		return out
	}
	join := func(s []string) string { return strings.Join(s, ",") }

	hosts := collect(func(add func(string)) error {
		return scanLines(strings.NewReader("# Title\n0.0.0.0 a.example.com\n0.0.0.0 b.example.com\n\n0.0.0.0 localhost\n"), add)
	})
	if join(hosts) != "a.example.com,b.example.com" {
		t.Errorf("hosts format = %v", hosts)
	}

	plain := collect(func(add func(string)) error {
		return scanLines(strings.NewReader("# c\n*.wild.example.com\nwww.x.example.com\n.dot.example.com\n"), add)
	})
	if join(plain) != "wild.example.com,x.example.com,dot.example.com" {
		t.Errorf("plain format = %v", plain)
	}

	gman := collect(func(add func(string)) error {
		return scanLines(strings.NewReader("// Canada\ngov\nmil\ncity.example.ca\n\n// Germany\nstadt.example.de\n"), add)
	})
	if join(gman) != "city.example.ca,stadt.example.de" {
		t.Errorf("gman format = %v", gman)
	}

	univ := collect(func(add func(string)) error {
		return parseUniversities(strings.NewReader(`[
		  {"name":"A","domains":["uni-a.example.edu","www.uni-a.example.org"],"web_pages":["x"]},
		  {"name":"B","domains":["uni-b.example.es"]},
		  {"name":"C","domains":[]}
		]`), add)
	})
	if join(univ) != "uni-a.example.edu,uni-a.example.org,uni-b.example.es" {
		t.Errorf("hipo json = %v", univ)
	}
}

func set(hosts ...string) map[string]struct{} {
	m := map[string]struct{}{}
	for _, h := range hosts {
		m[h] = struct{}{}
	}
	return m
}

func TestFailOpenBeforeLoad(t *testing.T) {
	cur.Store(nil)
	if got := Category("anything.gov.example"); got != "" {
		t.Errorf("Category before load = %q, want empty", got)
	}
	if IsGovernment("anything.gov.example") {
		t.Error("IsGovernment before load = true, want false")
	}
}

func TestParentWalkAndExactAdult(t *testing.T) {
	cur.Store(&data{
		gov:   set("city.example.org", "bund.example.de"),
		edu:   set("uni.example.ca"),
		adult: set("adult-site.example.com"),
	})
	t.Cleanup(func() { cur.Store(nil) })

	cases := []struct{ host, want string }{
		{"city.example.org", "gov"},
		{"www.city.example.org", "gov"},
		{"parks.rec.city.example.org", "gov"}, // deep subdomain
		{"CITY.EXAMPLE.ORG.", "gov"},          // case and trailing dot
		{"bund.example.de", "gov"},
		{"example.org", ""}, // parent of a listed host is not listed
		{"notcity.example.org", ""},
		{"uni.example.ca", "edu"},
		{"med.uni.example.ca", "edu"},
		{"adult-site.example.com", "adult"},
		{"www.adult-site.example.com", "adult"},
		{"blog.adult-site.example.com", ""}, // adult: no parent walk
		{"example.com", ""},
		{"yoga.example.com", ""},
		{"", ""},
	}
	for _, c := range cases {
		if got := Category(c.host); got != c.want {
			t.Errorf("Category(%q) = %q, want %q", c.host, got, c.want)
		}
	}
	if !IsGovernment("a.city.example.org") || IsGovernment("uni.example.ca") || IsGovernment("adult-site.example.com") {
		t.Error("IsGovernment must be true for gov subdomains only")
	}
}

// listServer serves the five test sources. fail makes the named path return 500.
type listServer struct {
	*httptest.Server
	mu   sync.Mutex
	fail map[string]bool
	hits atomic.Int32
}

// noRetryWait zeroes retryDelays for the rest of the test.
func noRetryWait(t *testing.T) {
	t.Helper()
	old := retryDelays
	retryDelays = []time.Duration{0, 0}
	t.Cleanup(func() { retryDelays = old })
}

func newListServer(t *testing.T) *listServer {
	t.Helper()
	noRetryWait(t)
	ls := &listServer{fail: map[string]bool{}}
	files := map[string]string{
		"/gov": "// gov\ngov\ncity.example.org\n",
		"/edu": `[{"domains":["uni.example.ca"]}]`,
		"/a1":  "# hagezi\nboth.example.com\nonly-a1.example.com\nboth3.example.com\n",
		"/a2":  "# blp\n0.0.0.0 both.example.com\n0.0.0.0 only-a2.example.com\n0.0.0.0 both3.example.com\n",
		"/a3":  "both3.example.com\nonly-a3.example.com\nboth3.example.com\n", // duplicate inside one list counts once
	}
	ls.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ls.hits.Add(1)
		ls.mu.Lock()
		failing := ls.fail[r.URL.Path]
		ls.mu.Unlock()
		body, ok := files[r.URL.Path]
		if !ok || failing {
			http.Error(w, "nope", http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(ls.Close)
	old := urls
	urls.gov, urls.edu = ls.URL+"/gov", ls.URL+"/edu"
	urls.adult = [3]string{ls.URL + "/a1", ls.URL + "/a2", ls.URL + "/a3"}
	t.Cleanup(func() { urls = old; cur.Store(nil) })
	cur.Store(nil)
	return ls
}

func TestRefreshBuildsSets(t *testing.T) {
	newListServer(t)
	refresh(context.Background())

	cases := []struct{ host, want string }{
		{"city.example.org", "gov"},
		{"x.city.example.org", "gov"},
		{"uni.example.ca", "edu"},
		{"both.example.com", "adult"},  // in a1 and a2
		{"both3.example.com", "adult"}, // all three
		{"only-a1.example.com", ""},    // single list: not blocked
		{"only-a2.example.com", ""},
		{"only-a3.example.com", ""},
		{"gov", ""},
	}
	for _, c := range cases {
		if got := Category(c.host); got != c.want {
			t.Errorf("Category(%q) = %q, want %q", c.host, got, c.want)
		}
	}
	d := cur.Load()
	if len(d.gov) != 1 || len(d.edu) != 1 || len(d.adult) != 2 {
		t.Errorf("set sizes gov=%d edu=%d adult=%d, want 1/1/2", len(d.gov), len(d.edu), len(d.adult))
	}
}

func TestRefreshKeepsPreviousOnFailure(t *testing.T) {
	ls := newListServer(t)
	refresh(context.Background())

	ls.mu.Lock()
	ls.fail["/gov"] = true
	ls.fail["/a2"] = true // one adult list failing keeps the whole adult set
	ls.mu.Unlock()
	refresh(context.Background())

	if Category("city.example.org") != "gov" {
		t.Error("gov set lost after failed refresh")
	}
	if Category("both.example.com") != "adult" {
		t.Error("adult set lost after failed refresh")
	}
	if Category("uni.example.ca") != "edu" {
		t.Error("edu set lost after unrelated failure")
	}
}

func TestFirstLoadFailureStaysFailOpen(t *testing.T) {
	ls := newListServer(t)
	ls.mu.Lock()
	for _, p := range []string{"/gov", "/edu", "/a1", "/a2", "/a3"} {
		ls.fail[p] = true
	}
	ls.mu.Unlock()
	refresh(context.Background())
	if Category("city.example.org") != "" || IsGovernment("city.example.org") {
		t.Error("failed first load must stay fail-open")
	}
}

func TestStartDisabledByEnv(t *testing.T) {
	ls := newListServer(t)
	t.Setenv("NONTARGET_LISTS", "0")
	startOnce = sync.Once{}
	Start(context.Background())
	Start(context.Background())
	if n := ls.hits.Load(); n != 0 {
		t.Errorf("NONTARGET_LISTS=0 made %d requests, want 0", n)
	}
	if cur.Load() != nil {
		t.Error("lists loaded despite NONTARGET_LISTS=0")
	}
}

func TestStartLoadsOnce(t *testing.T) {
	ls := newListServer(t)
	t.Setenv("NONTARGET_LISTS", "1")
	startOnce = sync.Once{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	Start(ctx)
	Start(ctx) // idempotent
	for i := 0; cur.Load() == nil; i++ {
		if i > 500 {
			t.Fatal("lists not loaded within 5s")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := Category("city.example.org"); got != "gov" {
		t.Errorf("Category after Start = %q, want gov", got)
	}
	if n := ls.hits.Load(); n != 5 {
		t.Errorf("requests = %d, want 5 (one load)", n)
	}
}

func TestFetchRetriesTransient503(t *testing.T) {
	noRetryWait(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("example.com\n"))
	}))
	t.Cleanup(srv.Close)

	var body string
	err := fetch(context.Background(), srv.URL, func(r io.Reader) error {
		b, err := io.ReadAll(r)
		body = string(b)
		return err
	})
	if err != nil {
		t.Fatalf("fetch error = %v, want nil after retry", err)
	}
	if body != "example.com\n" {
		t.Errorf("parse received %q, want %q", body, "example.com\n")
	}
	if n := hits.Load(); n != 2 {
		t.Errorf("server hits = %d, want 2", n)
	}
}

func TestFetchGivesUpAfterThreeAttempts(t *testing.T) {
	noRetryWait(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.Error(w, "busy", http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)

	err := fetch(context.Background(), srv.URL, func(io.Reader) error {
		t.Error("parse must not run on failure")
		return nil
	})
	if err == nil {
		t.Fatal("fetch error = nil, want error")
	}
	if !strings.Contains(err.Error(), "http 503") || !strings.Contains(err.Error(), srv.URL) {
		t.Errorf("error = %q, want it to name %q and %q", err, "http 503", srv.URL)
	}
	if n := hits.Load(); n != 3 {
		t.Errorf("server hits = %d, want 3", n)
	}
}

func TestFetchNoRetryOn404(t *testing.T) {
	noRetryWait(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)

	err := fetch(context.Background(), srv.URL, func(io.Reader) error { return nil })
	if err == nil {
		t.Fatal("fetch error = nil, want error")
	}
	if n := hits.Load(); n != 1 {
		t.Errorf("server hits = %d, want 1", n)
	}
}
