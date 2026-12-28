package scraper

import "testing"

func TestIsGovernmentDomain(t *testing.T) {
	yes := []string{
		"sop.gov.pl", "x.gouv.qc.ca", "medicalboard.ok.gov", "www.gov.br",
		"minhacienda.gov.co", "health.gov.in", "x.go.th", "y.gv.at", "z.gub.uy",
		"a.nic.in", "a.gc.ca", "gc.ca", "europa.eu", "ec.europa.eu",
		"army.mil", "who.int", "x.govt.nz", "x.gob.ar", "x.gob.pe", "x.go.ke",
		"x.gov.hk", "x.gov.my", "x.gov.tw", "x.gov.ph", "x.mil.in",
		"WWW.GOV.BR.", // case and trailing dot
	}
	for _, h := range yes {
		if !IsGovernmentDomain(h) {
			t.Errorf("IsGovernmentDomain(%q) = false, want true", h)
		}
	}
	no := []string{
		"govindayoga.com", "goyoga.co.th", "nicyoga.in", "go.com", "gobyoga.com",
		"gov-yoga.com", "www.yogahaven.co.uk", "harvard.edu", "cam.ac.uk",
		"yoga.com", "", "localhost", "127.0.0.1", "notgc.ca", "noteuropa.eu",
		"gov.yoga", "milyoga.com",
	}
	for _, h := range no {
		if IsGovernmentDomain(h) {
			t.Errorf("IsGovernmentDomain(%q) = true, want false", h)
		}
	}
}

func TestIsInstitutionalDomain(t *testing.T) {
	yes := []string{
		// government is institutional
		"sop.gov.pl", "x.go.th", "army.mil",
		// education
		"harvard.edu", "x.edu.vn", "y.ac.in", "z.ac.uk", "x.edu.co", "x.edu.br",
		"x.edu.mx", "x.edu.tw", "x.edu.ph", "x.ac.th", "x.edu.in", "school.k12.ca.us",
	}
	for _, h := range yes {
		if !IsInstitutionalDomain(h) {
			t.Errorf("IsInstitutionalDomain(%q) = false, want true", h)
		}
	}
	no := []string{
		"acyoga.com", "edufit.co.uk", "academy.yoga", "k12.yoga", "k12yoga.com",
		"www.yogahaven.co.uk", "go.com", "govindayoga.com", "",
	}
	for _, h := range no {
		if IsInstitutionalDomain(h) {
			t.Errorf("IsInstitutionalDomain(%q) = true, want false", h)
		}
	}
}

func TestNonTargetContent_Gambling(t *testing.T) {
	titles := []string{
		"TUNAI777 ✈ Situs Link Slot Gacor Hari Ini Auto Maxwin Server Slot777",
		"HSS303 : Link Alternatif RTP Slot Gacor Pragmatic Play Hari Ini & RTP Live PG Soft Dijamin",
		"Prediksi168: Link Situs Slot Gacor Terpercaya Hari Ini & Slot777 Online Gampang Menang",
		"Holyluck Casino Online – Play Slots & Withdraw Fast | Holyluck Canada",
		"1xBET·Signup(中国)-官方网站",
		"Seven Casino ™ ♠ Official Site UK",
		"Fair Go Casino – AU$1,000 Welcome Bonus | Aussie Pokies",
		"7k casino: вход, зеркало и регистрация | 7к казино бонусы",
		"Malina Casino – Slots & Casino Spiele online",
		"Winner Island 🎖️ Official Site Winnerisland Casino in UK",
		"Ausländische Online Casinos im Test - Beste Ausland Casino 2026",
		// single strong terms and variants
		"Daftar Togel Online Hari Ini", "SBOBET Mobile", "Live RTP Slot Hari Ini",
		"Mahjong Ways 2 demo", "Agen Judi Online Terpercaya", "Bandar Bola Resmi",
		"bandar togel terbesar", "bet365 login", "Best sportsbook bonuses",
		"Get free spins today", "No Deposit Bonus codes", "Kasino Bonus ohne Einzahlung",
		"澳门博彩 官方", "最大赌场", "Link Alternatif Slot Resmi", "Situs Slot88 Resmi",
		"SITUS SLOT TERPERCAYA", "Pragmatic Play demo",
	}
	for _, s := range titles {
		if got := NonTargetContent(s); got != "gambling" {
			t.Errorf("NonTargetContent(%q) = %q, want gambling", s, got)
		}
	}
}

func TestNonTargetContent_Adult(t *testing.T) {
	for _, s := range []string{
		"Free porn videos", "Pornhub", "xvideos hot", "XXX movies", "Escort Services in Dubai",
		"best escort girls", "Camgirls live", "Live sex cams", "Hentai manga",
		"xnxx clips", "Porno gratis",
		"Streamate.TV | As seen on TV - Live Sex Cams 24/7",
		"PornHub. Free Porn Movies and Sex Videos",
		"Yoga XXX Videos - SpicyMilf TV",
		"Asian massage sex movies - massage therapy sex :: asian nude massage Asian massage xxx tube movies",
		"Valencia available escorts for Erotic Massage, active profiles Escort Global is an online directory of escort services and companion profiles",
		"Yoga Porn Clips & Adult Scenes | TubeEvo",
	} {
		if got := NonTargetContent(s); got != "adult" {
			t.Errorf("NonTargetContent(%q) = %q, want adult", s, got)
		}
	}
}

func TestNonTargetContent_Clean(t *testing.T) {
	for _, s := range []string{
		"Judith McCreery",
		"Judi Harvey",
		"Carol Judith Lozanov-Miccio, CPCC, PCC",
		"Book your slot online | Hot Yoga Studio",
		"Class slots available - book online",
		"Pilates Studio in Casino NSW | Reformer classes",
		"Sexual wellness coaching",
		"Tantra yoga retreat",
		// other bare words that must never count alone
		"Toto Yoga Studio", "Welcome bonus class pack", "Spin class cycling", "Deposit required to book",
		"Nude yoga workshop", "Erotic massage training", "Slot online booking", "Yoga in Bali",
		"Studio Xxxl fitness", "Hot yoga pornography addiction recovery", "Casino NSW yoga studio", "",
		// bare porn/xxx without adult context: gym names, surnames, phone placeholders
		"Triple XXX Fitness | CrossFit en Córdoba – 2 sedes Box de CrossFit en Córdoba con dos sedes (Pedroches y Ronda Oeste). Coaches L2/L3, HYROX y 1ª clase gratis.",
		"Triple XXX CrossFit",
		"Andrew Porn",
		"Call us +62 xxx xxxx xxxx",
		// addiction recovery coaching is a target niche
		"Christian Porn and Sex Addiction Help | Castille Coaching Christian Porn Addiction Counselling",
		"Radically Free with John Stamper, Sex Addiction Recovery Coach, Kentucky Christian coaching for men and couples healing from sexual addiction and betrayal trauma. Be Radically Free from porn, infidelity…",
	} {
		if got := NonTargetContent(s); got != "" {
			t.Errorf("NonTargetContent(%q) = %q, want empty", s, got)
		}
	}
}

func TestIsGovernmentDomain_LgJP(t *testing.T) {
	for _, h := range []string{"city.niigata.lg.jp", "pref.kyoto.lg.jp", "lg.jp", "WWW.CITY.OSAKA.LG.JP."} {
		if !IsGovernmentDomain(h) {
			t.Errorf("IsGovernmentDomain(%q) = false, want true", h)
		}
	}
	// lg.ua is a commercial regional SLD; lg as a leftmost label or other TLD is not gov.
	for _, h := range []string{"shop.lg.ua", "lg.ua", "lg.jp.example.com", "lg.com", "lgyoga.jp", "yoga.co.jp"} {
		if IsGovernmentDomain(h) {
			t.Errorf("IsGovernmentDomain(%q) = true, want false", h)
		}
	}
}

func TestNonTargetContent_Judol2(t *testing.T) {
	yes := []string{
		"𝗦𝗟𝗢𝗧 𝗚𝗔𝗖𝗢𝗥 Hari Ini", // mathematical sans-serif bold
		"ｇａｃｏｒ ｍａｘｗｉｎ",        // fullwidth
		"𝙏𝙊𝙂𝙀𝙇 Hongkong",
		// phrases
		"Bocoran RTP hari ini", "Scatter Hitam Mahjong", "Deposit Pulsa tanpa potongan",
		"Slot Deposit Dana 10rb", "Daftar Slot Online", "Slot Terpercaya 2026", "Judi Slot Resmi",
		"Agen Slot Gacor", "Judi Bola Parlay", "Bonus New Member 100%", "Poker Online Indonesia",
		"DominoQQ Resmi", "BandarQQ Online", "PKV Games Login", "Slot Dana Gopay", "slot OVO",
		"Live Casino Games", "Sports Betting Odds", "Online Gambling Sites",
		// brands
		"Hoki88 Resmi", "Gacor138 Login", "BosGacor Official", "AsianSlot88", "Slot303 Online",
		"Raja4D Login", "Pos4D Resmi", "Dolantogel", "AlitoTo Resmi", "FusoToto", "DolanTogel", "Dewabet Daftar",
		"HokiBet88", "526bet", "Arena303", "WDBOS", "MasterSlot", "Vavada Casino", "Mostbet Login",
		"Melbet app", "Betway sign in", "918Kiss download", "IndoXBet", "Cuan138", "Naga138 Login",
		"Mpo88 Slot",
	}
	for _, s := range yes {
		if got := NonTargetContent(s); got != "gambling" {
			t.Errorf("NonTargetContent(%q) = %q, want gambling", s, got)
		}
	}
	no := []string{
		"Book your slot online", "Judi Harvey Yoga", "Judi Harvey", "Casino NSW Pilates",
		"TOTO toilets", "Toto the band", "Toto Yoga", "Studio 88 Fitness", "4D ultrasound",
		"4D ultrasound studio", "Hokkaido Yoga", "Alphabet Kids Yoga", "Timeslot booking",
		"Slot 88", "Pilates 4D", "Yoga Spin 24", "Welcome bonus", "Deposit required",
		"Tokyo88 Yoga", "Sultan Yoga Studio", "1win Yoga", "Capung Studio", "Pin-up Pilates",
		"Hoki Yoga", "Mosaic Studio 2026", "Bocoran", "Apptoto reminders", "Mamatoto Wellness", "Elastogel therapy", "myBaby4D", "Tempo803", "San Giovanni Lupatoto",
	}
	for _, s := range no {
		if got := NonTargetContent(s); got != "" {
			t.Errorf("NonTargetContent(%q) = %q, want empty", s, got)
		}
	}
}
