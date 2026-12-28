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

func TestNonTargetPage_Body(t *testing.T) {
	judolBody := `<p>Situs slot gacor hari ini, maxwin setiap hari.</p><p>Daftar togel online resmi.</p>`
	cases := []struct {
		name, html, want string
	}{
		{"visible judol, innocuous title",
			`<html><head><title>Welcome</title></head><body>` + judolBody + `</body></html>`, "gambling"},
		{"visible judol in nested markup",
			`<html><head><title>Welcome</title></head><body><div><span>gacor</span> <b>maxwin</b></div><ul><li>togel</li></ul></body></html>`, "gambling"},
		{"terms glued by one space",
			`<html><head><title>Home</title></head><body><p>gacor maxwin togel</p></body></html>`, "gambling"},
		{"stylised terms in body",
			`<html><head><title>Home</title></head><body><p>𝗚𝗔𝗖𝗢𝗥 ｍａｘｗｉｎ 𝗧𝗢𝗚𝗘𝗟</p></body></html>`, "gambling"},
		{"hidden display:none only",
			`<html><head><title>Hot Yoga Studio</title></head><body><h2>Classes</h2><div style="display:none">` + judolBody + `</div></body></html>`, ""},
		{"hidden visibility, font-size, opacity, offscreen",
			`<html><head><title>Yoga</title></head><body>` +
				`<div style="visibility:hidden">` + judolBody + `</div>` +
				`<div style="font-size:0px">` + judolBody + `</div>` +
				`<div style="opacity: 0;">` + judolBody + `</div>` +
				`<div style="position:absolute; left:-9999px">` + judolBody + `</div>` +
				`<div style="text-indent:-9999px">` + judolBody + `</div></body></html>`, ""},
		{"hidden parent hides nested",
			`<html><head><title>Yoga</title></head><body><div style="display:none"><div><p>` + judolBody + `</p></div></div></body></html>`, ""},
		{"script style noscript ignored",
			`<html><head><title>Yoga</title><script>var a="gacor maxwin togel"</script></head><body><style>.gacor{}</style><noscript>gacor maxwin togel</noscript><script>x="gacor maxwin togel"</script></body></html>`, ""},
		{"visible terms plus hidden injection",
			`<html><head><title>Yoga</title></head><body><p>gacor</p><div style="display:none">maxwin togel</div></body></html>`, ""},
		{"only two distinct terms",
			`<html><head><title>Yoga</title></head><body><p>gacor gacor gacor maxwin maxwin</p></body></html>`, ""},
		{"wellness blog mentions casino and jackpot once",
			`<html><head><title>Mindfulness blog</title></head><body><p>After a night at the casino I hit the jackpot of calm: meditation helped me quit gambling and sleep. Book your slot online.</p></body></html>`, ""},
		{"visible non-hiding styles",
			`<html><head><title>Yoga</title></head><body><p style="font-size:0.9em; opacity:0.8; left:-20px">Daily class schedule</p></body></html>`, ""},
	}
	for _, c := range cases {
		if got := NonTargetPage([]byte(c.html)); got != c.want {
			t.Errorf("%s: NonTargetPage = %q, want %q", c.name, got, c.want)
		}
	}
}
