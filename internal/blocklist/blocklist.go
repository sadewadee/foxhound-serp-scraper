// Package blocklist keeps public domain lists (government, education, adult) in
// memory and answers "is this host a non-target?". Pure logic, no build tag.
//
// Matching semantics:
//   - gov, edu: the host or any parent domain is listed. The lists hold
//     registrable domains, and their subdomains belong to them.
//   - adult: exact host only (a leading "www." is ignored), and only when at
//     least 2 of the 3 adult lists contain it. The lists also contain hosting
//     platforms, so parent matching would block storage.googleapis.com and
//     similar, and single-list hits were too noisy.
//
// Before the first successful load every lookup returns false (fail-open).
package blocklist

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/bits"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// urls are the list sources. A package var so tests can point them at httptest.
var urls = struct {
	gov, edu string
	adult    [3]string
}{
	gov: "https://raw.githubusercontent.com/benbalter/gman/main/config/domains.txt",
	edu: "https://raw.githubusercontent.com/Hipo/university-domains-list/master/world_universities_and_domains.json",
	adult: [3]string{
		"https://raw.githubusercontent.com/hagezi/dns-blocklists/main/wildcard/nsfw-onlydomains.txt",
		"https://raw.githubusercontent.com/blocklistproject/Lists/master/porn.txt",
		"https://raw.githubusercontent.com/alsyundawy/TrustPositif-Archive2/main/alsyundawy_porn.txt",
	},
}

var (
	refreshEvery = 24 * time.Hour
	retryEvery   = 15 * time.Minute
	client       = &http.Client{Timeout: 5 * time.Minute}
	startOnce    sync.Once
	cur          atomic.Pointer[data]
)

// data is immutable once stored; refresh builds a new one and swaps it in.
type data struct {
	gov, edu, adult map[string]struct{}
}

// Start loads the lists in one background goroutine and refreshes them every
// 24h. It is idempotent. NONTARGET_LISTS=0 disables it.
func Start(ctx context.Context) {
	startOnce.Do(func() {
		if os.Getenv("NONTARGET_LISTS") == "0" {
			slog.Warn("blocklist: disabled by NONTARGET_LISTS=0, gov/edu/adult host lists not loaded")
			return
		}
		go run(ctx)
	})
}

func run(ctx context.Context) {
	for {
		refresh(ctx)
		wait := refreshEvery
		if d := cur.Load(); d == nil || d.gov == nil || d.edu == nil || d.adult == nil {
			wait = retryEvery // some category never loaded
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// refresh reloads every category. A category whose sources fail keeps its
// previous data.
func refresh(ctx context.Context) {
	next := data{}
	if prev := cur.Load(); prev != nil {
		next = *prev
	}
	if s, err := loadGov(ctx); err != nil {
		slog.Warn("blocklist: source failed, keeping previous", "source", "gov", "error", err)
	} else {
		next.gov = s
	}
	if s, err := loadEdu(ctx); err != nil {
		slog.Warn("blocklist: source failed, keeping previous", "source", "edu", "error", err)
	} else {
		next.edu = s
	}
	if s, err := loadAdult(ctx); err != nil {
		slog.Warn("blocklist: source failed, keeping previous", "source", "adult", "error", err)
	} else {
		next.adult = s
	}
	cur.Store(&next)
	slog.Info("blocklist: loaded", "gov", len(next.gov), "edu", len(next.edu), "adult", len(next.adult))
}

func loadGov(ctx context.Context) (map[string]struct{}, error) {
	set := map[string]struct{}{}
	err := fetch(ctx, urls.gov, func(r io.Reader) error {
		return scanLines(r, func(h string) { set[h] = struct{}{} })
	})
	return nonEmpty(set, err)
}

func loadEdu(ctx context.Context) (map[string]struct{}, error) {
	set := map[string]struct{}{}
	err := fetch(ctx, urls.edu, func(r io.Reader) error {
		return parseUniversities(r, func(h string) { set[h] = struct{}{} })
	})
	return nonEmpty(set, err)
}

// loadAdult keeps hosts listed in at least 2 of the 3 adult lists. A bit per
// list in a temporary map counts agreement; only the >=2 entries survive.
func loadAdult(ctx context.Context) (map[string]struct{}, error) {
	seen := map[string]uint8{}
	for i, u := range urls.adult {
		bit := uint8(1) << i
		err := fetch(ctx, u, func(r io.Reader) error {
			return scanLines(r, func(h string) { seen[h] |= bit })
		})
		if err != nil {
			return nil, err
		}
	}
	set := map[string]struct{}{}
	for h, mask := range seen {
		if bits.OnesCount8(mask) >= 2 {
			set[h] = struct{}{}
		}
	}
	return nonEmpty(set, nil)
}

func nonEmpty(set map[string]struct{}, err error) (map[string]struct{}, error) {
	if err != nil {
		return nil, err
	}
	if len(set) == 0 {
		return nil, errors.New("no entries parsed")
	}
	return set, nil
}

// retryDelays are the waits before the 2nd and 3rd attempt of a list download.
// GitHub's raw CDN answers transient 5xx/429; a failed source drops its whole
// category until the next retry, so retry here first. A var so tests can zero it.
var retryDelays = []time.Duration{10 * time.Second, 30 * time.Second}

func fetch(ctx context.Context, url string, parse func(io.Reader) error) error {
	var lastErr error
	for attempt := 0; attempt <= len(retryDelays); attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(retryDelays[attempt-1]):
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return err
		}
		req.Header.Set("User-Agent", "serp-scraper-blocklist")
		resp, err := client.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("%s: %w", url, err)
			continue
		}
		if resp.StatusCode == http.StatusOK {
			defer resp.Body.Close()
			return parse(resp.Body)
		}
		resp.Body.Close()
		lastErr = fmt.Errorf("%s: http %d", url, resp.StatusCode)
		if resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode < 500 {
			return lastErr // 4xx other than 429 will not fix itself
		}
	}
	return lastErr
}

// normalize turns one list line into a host, or "" when the line is not an
// entry: comments, blanks, 0.0.0.0, localhost, and anything without a dot.
// Handles the hosts format ("0.0.0.0 host") by taking the last field.
func normalize(line string) string {
	line = strings.ToLower(strings.TrimSpace(line))
	if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "//") {
		return ""
	}
	if i := strings.IndexByte(line, '#'); i >= 0 { // inline comment
		line = line[:i]
	}
	f := strings.Fields(line)
	if len(f) == 0 {
		return ""
	}
	h := f[len(f)-1]
	h = strings.TrimPrefix(h, "*.")
	h = strings.TrimPrefix(h, ".")
	h = strings.TrimPrefix(h, "www.")
	h = strings.TrimSuffix(h, ".")
	if h == "" || h == "0.0.0.0" || h == "localhost" || !strings.Contains(h, ".") {
		return ""
	}
	return h
}

func scanLines(r io.Reader, add func(host string)) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1<<20), 4<<20)
	for sc.Scan() {
		if h := normalize(sc.Text()); h != "" {
			add(h)
		}
	}
	return sc.Err()
}

// parseUniversities streams the Hipo JSON array and adds every domain.
func parseUniversities(r io.Reader, add func(host string)) error {
	dec := json.NewDecoder(r)
	if _, err := dec.Token(); err != nil { // opening '['
		return err
	}
	for dec.More() {
		var u struct {
			Domains []string `json:"domains"`
		}
		if err := dec.Decode(&u); err != nil {
			return err
		}
		for _, d := range u.Domains {
			if h := normalize(d); h != "" {
				add(h)
			}
		}
	}
	return nil
}

func cleanHost(host string) string {
	host = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	return strings.TrimPrefix(host, "www.")
}

// inSetOrParent reports whether host or any parent domain is in set. The walk
// stops before the bare TLD.
func inSetOrParent(set map[string]struct{}, host string) bool {
	for strings.Contains(host, ".") {
		if _, ok := set[host]; ok {
			return true
		}
		host = host[strings.IndexByte(host, '.')+1:]
	}
	return false
}

// IsGovernment reports whether host is listed (or a subdomain of a listed
// domain) in the government list.
func IsGovernment(host string) bool {
	d := cur.Load()
	return d != nil && inSetOrParent(d.gov, cleanHost(host))
}

// Category returns "gov", "edu", "adult" or "" (not listed, or lists not loaded).
func Category(host string) string {
	d := cur.Load()
	if d == nil {
		return ""
	}
	h := cleanHost(host)
	switch {
	case inSetOrParent(d.gov, h):
		return "gov"
	case inSetOrParent(d.edu, h):
		return "edu"
	}
	if _, ok := d.adult[h]; ok {
		return "adult"
	}
	return ""
}
