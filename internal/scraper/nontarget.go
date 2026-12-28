package scraper

import (
	"regexp"
	"strings"

	"golang.org/x/net/html"
	"golang.org/x/text/unicode/norm"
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
	// Japanese local government: *.lg.jp (city.niigata.lg.jp). Scoped to .jp:
	// lg.ua is a commercial regional second-level domain.
	if n >= 2 && labels[n-1] == "jp" && labels[n-2] == "lg" {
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
// ASCII-only, so boundaries are spelled as "start or a non letter/digit". The
// alternation is capture group 1, so callers can read the term without the
// boundary characters.
func wb(pattern string) *regexp.Regexp {
	return regexp.MustCompile(`(?i)(?:^|[^\p{L}\p{N}])(` + pattern + `)(?:$|[^\p{L}\p{N}])`)
}

var (
	// Terms that are gambling on their own.
	gamblingStrongRe = wb(`gacor|maxwin|togel|sbobet|` +
		`rtp\s+live|rtp\s+slot|pragmatic\s+play|pg\s+soft|mahjong\s+ways|` +
		`situs\s+slot|situs\s+judi|judi\s+online|agen\s+judi|` +
		`bandar\s+(?:togel|judi|bola)|` +
		`sportsbook|` +
		`online\s+casinos?|casino\s+online|free\s+spins|no\s+deposit\s+bonus|pokies|` +
		`казино|kasino|` +
		// Indonesian judol phrases.
		`bocoran\s+rtp|scatter\s+hitam|deposit\s+pulsa|slot\s+deposit|daftar\s+slot|` +
		`slot\s+terpercaya|judi\s+slot|agen\s+slot|judi\s+bola|bonus\s+new\s+member|` +
		`poker\s+online|dominoqq|bandarqq|pkv\s+games|slot\s+(?:dana|gopay|ovo)|` +
		`live\s+casino|sports\s+betting|online\s+gambling|` +
		// Operator brands: a gambling stem plus digits, or well-known names.
		// Never a bare "bet", "toto" or "slot": "alphabet", "TOTO toilets",
		// "timeslot" are normal words. Tail shapes need 3+ letters before them.
		`[a-z]*(?:slot|gacor|hoki|togel|judol|maxwin|poker)\d{2,3}|(?:mpo|sbo|bola|judi|cuan|naga)\d{2,3}|` +
		`[a-z]+bet\d{2,3}|\d{3}(?:bet|slot)|[a-z]{2,}gacor|` +
		// "toto", "togel" and "4d" are real suffixes (Apptoto, Mamatoto, Elastogel,
		// myBaby4D ultrasound): listed names only.
		`(?:raja|ayam|bata|mas|mona|ondel|pop|raden|baris|vios|sis|bumi|asian|garwa|bibit|ratuking|suara|melati|pos|joker|terminal)4d|` +
		`(?:dolan|dewa|raja|zia|ina|toto|bet|nenek|alexis)togel|` +
		`(?:hoki|ali|den|fuso|gigi|haji|sri|sun|tempo|setan|kang|jackpot|boru|dana|wati|mulya|mangga|platinum|ome|koi|tuan|mulia)toto|` +
		`dewabet|rajabet|hokibet|desabet|eropabet|nagahoki|bighoki|masterslot|dewaslot|rajaslot|imbaslot|presidenslot|` +
		`togelon|wdbos|arena303|918kiss|vavada|mostbet|melbet|betway|1xbet|bet365|indoxbet|indomaxbet`)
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
	// NFKC maps stylised and fullwidth letters (𝗦𝗟𝗢𝗧 𝗚𝗔𝗖𝗢𝗥, ｇａｃｏｒ) to ASCII.
	text = norm.NFKC.String(text)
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

// ── Visible body text ──

// hiddenStyleRe matches inline CSS that hides an element from visitors
// (techniques used by judol injections into hacked sites).
var hiddenStyleRe = regexp.MustCompile(`(?i)display\s*:\s*none|visibility\s*:\s*hidden|` +
	`font-size\s*:\s*0(?:px|pt|em|rem|%)?\s*(?:;|!|$)|opacity\s*:\s*0(?:\.0+)?\s*(?:;|!|$)|` +
	`(?:left|text-indent)\s*:\s*-\d{4,}`)

// visibleText returns the text a visitor sees: script, style, noscript,
// template, head and elements with a hiding inline style are skipped.
func visibleText(body []byte) string {
	doc, err := html.Parse(strings.NewReader(string(body)))
	if err != nil {
		return ""
	}
	var sb strings.Builder
	var walk func(n *html.Node)
	walk = func(n *html.Node) {
		if n.Type == html.ElementNode {
			switch n.Data {
			case "script", "style", "noscript", "template", "head":
				return
			}
			for _, a := range n.Attr {
				if a.Key == "style" && hiddenStyleRe.MatchString(a.Val) {
					return
				}
			}
		}
		if n.Type == html.TextNode {
			sb.WriteString(n.Data)
			sb.WriteByte(' ')
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(doc)
	return sb.String()
}

// distinctGamblingTerms counts distinct strong gambling terms and brands in text.
func distinctGamblingTerms(text string) int {
	text = norm.NFKC.String(text)
	seen := map[string]bool{}
	// The match consumes one trailing boundary character, so resume right after
	// the captured term to still see a directly following term.
	for {
		m := gamblingStrongRe.FindStringSubmatchIndex(text)
		if m == nil {
			break
		}
		seen[strings.Join(strings.Fields(strings.ToLower(text[m[2]:m[3]])), " ")] = true
		text = text[m[3]:]
	}
	return len(seen)
}

// VisibleBodyGambling reports whether a page visibly is a gambling page: at
// least 3 distinct strong gambling terms in its visible text. Terms that exist
// only in hidden elements do not count: a hacked wellness site with hidden
// judol links is still a valid lead.
func VisibleBodyGambling(body []byte) bool {
	return distinctGamblingTerms(visibleText(body)) >= 3
}
