package scraper

import (
	"regexp"
	"strings"
)

// Non-target detection: government/education hosts and gambling/adult page
// content. Pure logic (no build tag) so the SERP stage, the enrich stage and
// the email filter all share one definition of each rule.

// govRoleLabels are labels that mark a government host when they appear
// anywhere except the leftmost position (sop.gov.pl, x.gouv.qc.ca).
var govRoleLabels = map[string]bool{
	"gov": true, "gouv": true, "gob": true, "govt": true, "mil": true,
}

// govCCSecondLevel are the second-level labels directly before a 2-letter
// ccTLD that mark a government host (x.go.th, y.gv.at, z.gub.uy, a.nic.in).
var govCCSecondLevel = map[string]bool{
	"go": true, "gv": true, "gub": true, "nic": true, "gov": true,
}

// hostLabels lowercases a host, trims a trailing dot and splits it into labels.
func hostLabels(host string) []string {
	host = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	if host == "" {
		return nil
	}
	return strings.Split(host, ".")
}

// isCCTLD reports whether a label is a 2-letter country-code TLD shape.
func isCCTLD(label string) bool {
	return len(label) == 2 && label[0] >= 'a' && label[0] <= 'z' && label[1] >= 'a' && label[1] <= 'z'
}

// secondLevel returns the label directly before a 2-letter ccTLD, or "".
func secondLevel(labels []string) string {
	n := len(labels)
	if n >= 2 && isCCTLD(labels[n-1]) {
		return labels[n-2]
	}
	return ""
}

// IsGovernmentDomain reports whether host belongs to a government or
// intergovernmental body. Whole labels only, never substrings:
// govindayoga.com, goyoga.co.th and gov-yoga.com are not government.
func IsGovernmentDomain(host string) bool {
	labels := hostLabels(host)
	n := len(labels)
	if n == 0 {
		return false
	}
	switch labels[n-1] {
	case "gov", "mil", "int":
		return true
	}
	for _, l := range labels[1:] {
		if govRoleLabels[l] {
			return true
		}
	}
	if govCCSecondLevel[secondLevel(labels)] {
		return true
	}
	h := strings.Join(labels, ".")
	return h == "gc.ca" || strings.HasSuffix(h, ".gc.ca") ||
		h == "europa.eu" || strings.HasSuffix(h, ".europa.eu")
}

// IsInstitutionalDomain reports whether host is government (IsGovernmentDomain)
// or education: .edu, edu/ac before a 2-letter ccTLD (x.edu.vn, y.ac.in), or a
// k12 label other than the leftmost.
func IsInstitutionalDomain(host string) bool {
	if IsGovernmentDomain(host) {
		return true
	}
	labels := hostLabels(host)
	n := len(labels)
	if n == 0 {
		return false
	}
	if labels[n-1] == "edu" {
		return true
	}
	if sl := secondLevel(labels); sl == "edu" || sl == "ac" {
		return true
	}
	for _, l := range labels[1:] {
		if l == "k12" {
			return true
		}
	}
	return false
}

// ── Content classification ──

// wb wraps an alternation in Unicode-aware word boundaries. Go's \b is
// ASCII-only, so boundaries are spelled as "start or a non letter/digit".
func wb(pattern string) *regexp.Regexp {
	return regexp.MustCompile(`(?i)(?:^|[^\p{L}\p{N}])(?:` + pattern + `)(?:$|[^\p{L}\p{N}])`)
}

var (
	// Terms that are gambling on their own.
	gamblingStrongRe = wb(`gacor|maxwin|togel|sbobet|` +
		`rtp\s+live|rtp\s+slot|pragmatic\s+play|pg\s+soft|mahjong\s+ways|` +
		`situs\s+slot|situs\s+judi|judi\s+online|agen\s+judi|` +
		`bandar\s+(?:togel|judi|bola)|` +
		`slot\d{2,3}|1xbet|bet365|sportsbook|` +
		`online\s+casinos?|casino\s+online|free\s+spins|no\s+deposit\s+bonus|pokies|` +
		`казино|kasino`)
	// CJK has no word boundaries.
	gamblingCJKRe = regexp.MustCompile(`博彩|赌场`)

	// "link alternatif" counts only together with a slot token.
	linkAlternatifRe = wb(`link\s+alternatif`)
	slotWordRe       = wb(`slots?`)

	// "casino" is also a town in NSW: needs gambling context in the same text.
	casinoRe        = wb(`casinos?`)
	casinoContextRe = wb(`slots|slot\s+machines?|spins?|bonus(?:es)?|jackpots?|bets?|betting|` +
		`poker|roulette|blackjack|real\s+money|withdraw|withdrawals?|deposits?|` +
		`official\s+site|log\s?in|registration`)

	// Adult terms that are unambiguous on their own.
	adultStrongRe = wb(`pornhub|xvideos|xnxx|hentai|porno|camgirls?|sex\s+cams?|escort\s+services?|escort\s+girls`)
	// Bare "porn" and "xxx" are also surnames, gym names and phone placeholders
	// ("Triple XXX Fitness", "Andrew Porn", "+62 xxx xxxx"): they count only
	// next to an adult context word. "free" and "hd" are deliberately absent.
	adultWeakRe    = wb(`porn|xxx`)
	adultContextRe = wb(`videos?|movies?|clips?|tube|sex|nude|naked|fuck\w*|milf|leaks?|leaked|webcams?|cams?|gallery|onlyfans`)
	// Addiction/recovery coaching is a target niche ("Porn and Sex Addiction Help").
	addictionRe = wb(`addiction`)
)

// NonTargetContent classifies page text (SERP title+snippet, or a fetched
// page's title/description/h1). It returns "gambling", "adult" or "". Bare
// "slot", "judi", "toto", "bonus", "spin" and "deposit" never count on their
// own: yoga sites say "book your slot online" and Judi is a first name.
func NonTargetContent(text string) string {
	if text == "" {
		return ""
	}
	if gamblingStrongRe.MatchString(text) || gamblingCJKRe.MatchString(text) {
		return "gambling"
	}
	if linkAlternatifRe.MatchString(text) && slotWordRe.MatchString(text) {
		return "gambling"
	}
	if casinoRe.MatchString(text) && casinoContextRe.MatchString(text) {
		return "gambling"
	}
	if addictionRe.MatchString(text) {
		return ""
	}
	if adultStrongRe.MatchString(text) || (adultWeakRe.MatchString(text) && adultContextRe.MatchString(text)) {
		return "adult"
	}
	return ""
}
