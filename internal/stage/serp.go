//go:build playwright

package stage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	foxhound "github.com/sadewadee/foxhound"
	"github.com/sadewadee/foxhound/behavior"
	"github.com/sadewadee/foxhound/fetch"

	"github.com/sadewadee/serp-scraper/internal/config"
	"github.com/sadewadee/serp-scraper/internal/dedup"
	"github.com/sadewadee/serp-scraper/internal/directory"
	"github.com/sadewadee/serp-scraper/internal/feeder"
	"github.com/sadewadee/serp-scraper/internal/query"
	"github.com/sadewadee/serp-scraper/internal/scraper"
)

// SERPStage runs SERP discovery with a shared browser pool.
// Workers pop from serp:buffer (fed by SERPFeeder) and write results
// directly to DB (serp_results + serp_jobs UPDATE).
type SERPStage struct {
	cfg       *config.Config
	db        *sql.DB
	redis     *redis.Client
	dedup     *dedup.Store
	queryRepo *query.Repository
	timing    *behavior.Timing
	lifecycle *scraper.BrowserLifecycle
	engines   []scraper.SearchEngine
	// enginesByName indexes engines for job lookup — the static registry in
	// scraper.GetEngine has no configured SearXNG engine.
	enginesByName map[string]scraper.SearchEngine

	browser       *fetch.CamoufoxFetcher
	browserMu     sync.Mutex
	directBrowser *fetch.CamoufoxFetcher

	circuitBreaker foxhound.Middleware
	fatigue        *behavior.SessionFatigue

	queriesProcessed atomic.Int64
	urlsFound        atomic.Int64
	pagesProcessed   atomic.Int64
	pagesIrrelevant  atomic.Int64

	// searxngSuspended counts pages where SearXNG reported its own upstream
	// engines as suspended/rate-limited (requeued without burning an attempt).
	searxngSuspended atomic.Int64

	// searxngBackoff is the stage-wide suspension window for the SearXNG
	// engine, shared by every tab worker: a suspended upstream is a property
	// of the engine, not of whichever tab hit it. While it is set, tabs skip
	// SearXNG's buffer list and keep draining the other engines instead of
	// parking (which starved duckduckgo: 0 pages in 12 min on hachibi).
	searxngBackoff *EngineBackoff

	// 429 cooldown: when consecutive 429s exceed threshold, all tabs back off.
	consecutive429 atomic.Int64

	betaCBSkipped  atomic.Int64
	betaCBPassed   atomic.Int64
	betaCBTripped  atomic.Int64
	betaDirectUsed atomic.Int64
	betaDirectOK   atomic.Int64
	betaFatigueSum atomic.Int64
	betaFatigueN   atomic.Int64
}

func NewSERPStage(cfg *config.Config, database *sql.DB, dd *dedup.Store) *SERPStage {
	engines := resolveEngines(cfg)
	engineNames := make([]string, len(engines))
	for i, e := range engines {
		engineNames[i] = e.Name()
	}
	slog.Info("serp: engines enabled", "engines", engineNames)

	s := &SERPStage{
		cfg:            cfg,
		db:             database,
		redis:          dd.Client(),
		dedup:          dd,
		searxngBackoff: NewEngineBackoff(),
		queryRepo:      query.NewRepositoryWithRedis(database, dd.Client()),
		timing:         behavior.NewTiming(behavior.CarefulProfile().Timing),
		engines:        engines,
		enginesByName:  engineLookup(engines),
		circuitBreaker: scraper.NewCircuitBreaker(cfg),
		fatigue:        scraper.NewSessionFatigue(cfg),
	}
	s.lifecycle = scraper.NewBrowserLifecycle(cfg, func(c *config.Config) (*fetch.CamoufoxFetcher, error) {
		return scraper.NewSERPBrowserWithPool(c, c.SERP.Concurrency)
	}, "serp")
	return s
}

func (s *SERPStage) Run(ctx context.Context) error {
	// Requeue stuck processing queries back to pending.
	if n, err := s.queryRepo.RequeueProcessing(); err != nil {
		slog.Warn("serp: requeue failed", "error", err)
	} else if n > 0 {
		slog.Info("serp: requeued processing queries", "count", n)
	}
	// Push all pending queries to Redis queue (recovery after restart).
	if n, err := s.queryRepo.RequeuePendingToRedis(); err != nil {
		slog.Warn("serp: push pending queries to redis failed", "error", err)
	} else if n > 0 {
		slog.Info("serp: pushed pending queries to redis", "count", n)
	}
	s.requeueStuckJobs()

	concurrency := s.cfg.SERP.Concurrency
	browser, err := scraper.NewSERPBrowserWithPool(s.cfg, concurrency)
	if err != nil {
		return fmt.Errorf("serp: browser init failed: %w", err)
	}
	s.browserMu.Lock()
	s.browser = browser
	s.browserMu.Unlock()

	defer func() {
		s.browserMu.Lock()
		if s.browser != nil {
			s.browser.Close()
		}
		if s.directBrowser != nil {
			s.directBrowser.Close()
		}
		s.browserMu.Unlock()
	}()

	slog.Info("serp: starting", "concurrency", concurrency)

	// Touch health file first so Docker never sees us as unhealthy while
	// warm-up is in flight — otherwise a stuck fetch loops container restarts.
	go touchHealthFile(ctx, "/tmp/worker-healthy")

	googleEnabled := false
	for _, eng := range s.engines {
		if eng.Name() == "google" {
			googleEnabled = true
			break
		}
	}
	if googleEnabled {
		slog.Info("serp: warming up browser — visiting google.com")
		warmupCtx, warmupCancel := context.WithTimeout(ctx, 30*time.Second)
		_, err := browser.Fetch(warmupCtx, &foxhound.Job{
			ID: "warmup", URL: "https://www.google.com/", Method: "GET",
			FetchMode: foxhound.FetchBrowser,
		})
		warmupCancel()
		if err != nil {
			slog.Warn("serp: warm-up failed, continuing anyway", "error", err)
		} else {
			time.Sleep(3 * time.Second)
			slog.Info("serp: warm-up done")
		}
	} else {
		slog.Info("serp: skipping warm-up (google not in engines)")
	}
	go s.heartbeat(ctx)
	go s.reconciler(ctx)
	go s.queryFeeder(ctx)
	go s.queueRefiller(ctx)

	// Start the DB-to-Redis buffer feeder.
	engineNames := make([]string, len(s.engines))
	for i, e := range s.engines {
		engineNames[i] = e.Name()
	}
	serpFeeder := feeder.NewSERPFeeder(s.db, s.redis, engineNames)
	go serpFeeder.Run(ctx)

	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(tabID int) {
			defer wg.Done()
			s.tabWorker(ctx, tabID)
		}(i)
	}

	wg.Wait()
	slog.Info("serp: all tab workers done",
		"queries", s.queriesProcessed.Load(),
		"urls", s.urlsFound.Load(),
		"pages", s.pagesProcessed.Load())
	return nil
}

// heartbeat upserts the workers table every 30s so the reconciler and
// Telegram /status command can report worker health.
func (s *SERPStage) heartbeat(ctx context.Context) {
	workerID := fmt.Sprintf("serp-%s", shortHostname())

	// Register on startup.
	s.db.Exec(`INSERT INTO workers (worker_id, worker_type, status, last_heartbeat, started_at)
		VALUES ($1, 'serp', 'idle', NOW(), NOW())
		ON CONFLICT (worker_id) DO UPDATE SET status = 'idle', last_heartbeat = NOW(), started_at = NOW()`,
		workerID)

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			s.db.Exec(`UPDATE workers SET status = 'dead', last_heartbeat = NOW() WHERE worker_id = $1`, workerID)
			return
		case <-ticker.C:
			pages := s.pagesProcessed.Load()
			emails := s.urlsFound.Load()
			s.db.Exec(`UPDATE workers SET
				pages_delta = $1 - pages_prev,
				emails_delta = $2 - emails_prev,
				pages_prev = $1, emails_prev = $2,
				pages_processed = $1, emails_found = $2,
				delta_at = NOW(), last_heartbeat = NOW(),
				status = 'working'
			WHERE worker_id = $3`, pages, emails, workerID)
		}
	}
}

// queueRefiller keeps serp:queue:queries stocked from the DB. Queries reach
// Redis only on insert/retry/startup, so without this the queue drains for good
// after the startup batch while the pending backlog sits in Postgres. Safe on
// every container: RefillQueue takes a short Redis lock and dedups by member.
func (s *SERPStage) queueRefiller(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		n, err := s.queryRepo.RefillQueue(ctx, s.cfg.SERP.QueueLowWater, s.cfg.SERP.QueueRefillBatch)
		if err != nil {
			slog.Warn("serp: queue refill failed", "error", err)
			continue
		}
		if n > 0 {
			slog.Info("serp: refilled query queue from pending", "count", n)
		}
	}
}

// queryFeeder pops queries from the Redis query queue, generates per-page
// serp_jobs in DB. The SERPFeeder goroutine picks them up and feeds them
// to serp:buffer for tab workers.
func (s *SERPStage) queryFeeder(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		results, err := s.redis.ZPopMin(ctx, query.QueueKey, 1).Result()
		if err != nil || len(results) == 0 {
			if ctx.Err() != nil {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
				continue
			}
		}

		var qMsg struct {
			ID   int64  `json:"id"`
			Text string `json:"text"`
		}
		if err := json.Unmarshal([]byte(results[0].Member.(string)), &qMsg); err != nil {
			slog.Warn("serp: invalid query in queue", "error", err)
			continue
		}

		res, claimErr := s.db.Exec(`
			UPDATE queries SET status = 'processing', updated_at = NOW()
			WHERE id = $1 AND status = 'pending'
		`, qMsg.ID)
		if claimErr != nil {
			continue
		}
		if n, _ := res.RowsAffected(); n == 0 {
			continue
		}

		// Backpressure: if too many pending serp jobs, wait.
		// Use a bounded count (LIMIT 50001) to avoid scanning millions of rows.
		var pendingCount int
		s.db.QueryRow(`SELECT COUNT(*) FROM (SELECT 1 FROM serp_jobs WHERE status = 'new' AND created_at > NOW() - INTERVAL '6 hours' LIMIT 50001) sub`).Scan(&pendingCount)
		if pendingCount > 50000 {
			slog.Info("serp: backpressure — too many pending serp jobs", "count", pendingCount)
			data, _ := json.Marshal(qMsg)
			// Score in UnixMicro to MATCH pushQueryToQueue (the queue is scored in
			// micros); +60s places this behind currently-enqueued items. Scoring in
			// Unix seconds (~1.7e9) would sort BELOW every micro-scored item (~1.7e15)
			// and jump re-queues to the FRONT — the tight loop Invariant #3 forbids.
			s.redis.ZAdd(ctx, query.QueueKey, redis.Z{Score: float64(time.Now().Add(60 * time.Second).UnixMicro()), Member: string(data)})
			s.db.Exec(`UPDATE queries SET status = 'pending', updated_at = NOW() WHERE id = $1`, qMsg.ID)
			select {
			case <-ctx.Done():
				return
			case <-time.After(30 * time.Second):
				continue
			}
		}

		var country string
		s.db.QueryRow(`SELECT COALESCE(country, '') FROM queries WHERE id = $1`, qMsg.ID).Scan(&country)
		locale := scraper.GetLocale(country)

		slog.Info("serp: generating jobs for query", "query", qMsg.Text, "id", qMsg.ID, "engines", len(s.engines), "country", country)

		for _, eng := range s.engines {
			maxPages := eng.MaxPages()
			switch eng.Name() {
			case "google":
				if s.cfg.SERP.GoogleMaxPages > 0 {
					maxPages = s.cfg.SERP.GoogleMaxPages
				}
			case "bing":
				if s.cfg.SERP.BingMaxPages > 0 {
					maxPages = s.cfg.SERP.BingMaxPages
				}
			case "duckduckgo":
				if s.cfg.SERP.DDGMaxPages > 0 {
					maxPages = s.cfg.SERP.DDGMaxPages
				}
			case "searxng":
				if s.cfg.SERP.SearXNGMaxPages > 0 {
					maxPages = s.cfg.SERP.SearXNGMaxPages
				}
			}

			var gl, hl string
			switch eng.Name() {
			case "google":
				gl, hl = locale.GoogleGL, locale.GoogleHL
			case "bing":
				gl, hl = locale.BingCC, locale.BingLang
			case "duckduckgo":
				gl, hl = locale.DDGKL, ""
			}

			for page := 0; page < maxPages; page++ {
				jobID := fmt.Sprintf("%s-%d-p%d", eng.Name(), qMsg.ID, page)
				serpURL := eng.BuildURL(qMsg.Text, page, s.cfg.SERP.ResultsPerPage, gl, hl)

				s.db.Exec(`
					INSERT INTO serp_jobs (id, parent_job_id, search_url, page_num, engine, status)
					VALUES ($1, $2, $3, $4, $5, 'new')
					ON CONFLICT (id) DO UPDATE SET
						status = 'new', error_msg = '', locked_by = NULL,
						next_attempt_at = NULL, picked_at = NULL, updated_at = NOW()
					WHERE serp_jobs.status = 'failed'
				`, jobID, qMsg.ID, serpURL, page, eng.Name())
			}
		}
	}
}

// bufferKeys returns the per-engine Redis LISTs this host feeds and reads.
// The keys are scoped per engine because hachibi and kurawa share one Redis
// but serve different engines: a single global list let a host consume jobs it
// cannot run, and every one of them was dead-lettered.
//
// An engine currently inside a suspension backoff is left out, so tabs keep
// draining the host's other engines instead of idling behind SearXNG's
// suspension. allBackedOff is true when that filtering left nothing to read.
// turn rotates the engine order so every engine gets a fair share of pops.
func (s *SERPStage) bufferKeys(turn int) (keys []string, allBackedOff bool) {
	engineKeys := make([]string, 0, len(s.engines))
	for _, e := range s.engines {
		if e != nil && e.Name() != "" {
			engineKeys = append(engineKeys, feeder.BufferKeyForEngine(e.Name()))
		}
	}
	// Always drain the legacy shared list last: a deploy landing on top of a
	// non-empty old `serp:buffer` would otherwise strand its items. Foreign
	// items popped from there hit the release-on-miss path, which is safe.
	keys, allBackedOff = SelectBufferKeys(engineKeys, feeder.SERPBufferKey, turn, func(k string) bool {
		return k == feeder.BufferKeyForEngine("searxng") && s.searxngBackoff.BackedOff(time.Now())
	})
	return keys, allBackedOff
}

// tabWorker pops from serp:buffer (Redis LIST), fetches SERP pages,
// and writes results directly to DB.
func (s *SERPStage) tabWorker(ctx context.Context, tabID int) {
	workerID := fmt.Sprintf("serp-%s-%d", shortHostname(), tabID)
	slog.Info("serp: tab worker starting", "tab", tabID)

	// Shared stealth fetcher for non-browser engines (Bing, DDG).
	// Avoids creating a new TLS connection + identity per request.
	stealth := scraper.NewStealth(s.cfg)
	stealthCount := 0
	stealthRecycleAfter := s.cfg.Fetch.StealthRecycleAfter
	// One plain client per worker for internal engines (SearXNG): reused for
	// every request, never created per request (Invariant #5).
	plainClient := scraper.NewPlainHTTPFetcher(time.Duration(s.cfg.SERP.SearXNGTimeoutMs) * time.Millisecond)
	defer stealth.Close()

	// Rotates the engine key order per BLPOP so no engine starves another.
	turn := 0
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// BLPOP from this host's per-engine lists only — never from another
		// host's engines (the feeder claims per engine from the same sets).
		// An engine inside a suspension backoff is left out, so the other
		// engines keep draining instead of every tab parking behind SearXNG.
		keys, allBackedOff := s.bufferKeys(turn)
		if allBackedOff {
			wait := WaitForAnyBackoff([]time.Duration{s.searxngBackoff.Remaining(time.Now())}, MaxAllEnginesWait)
			if wait <= 0 {
				wait = 5 * time.Second
			}
			slog.Info("serp: all engines backed off — short wait", "wait", wait, "tab", tabID)
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
			continue
		}
		result, err := s.redis.BLPop(ctx, 5*time.Second, keys...).Result()
		turn++
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			continue
		}
		if len(result) < 2 {
			continue
		}

		var job feeder.SERPBufferItem
		if err := json.Unmarshal([]byte(result[1]), &job); err != nil {
			slog.Warn("serp: invalid job in buffer", "error", err)
			continue
		}

		if job.Engine == "" {
			job.Engine = "google"
		}

		// Resolve against the stage's configured engines, not the static
		// registry: a configured SearXNG engine exists only here.
		//
		// A miss means this HOST cannot run the job — never that the job is
		// globally dead. It is released untouched (no attempt increment) so a
		// host whose SERP_ENGINES includes it can pick it up: hachibi and
		// kurawa share the same serp_jobs table with different engine sets.
		eng := s.enginesByName[job.Engine]
		if eng == nil {
			slog.Warn("serp: engine not served by this host — releasing",
				"engine", job.Engine, "job", job.ID)
			s.db.Exec(`UPDATE serp_jobs SET status='new', next_attempt_at = NOW() + interval '30 seconds',
				error_msg='engine not served by this host', locked_by=NULL, locked_at=NULL, picked_at=NULL, updated_at=NOW()
				WHERE id=$1`, job.ID)
			s.redis.Del(ctx, "serp:lock:"+job.ID)
			continue
		}

		// Redis SETNX claim.
		ok, claimErr := s.redis.SetNX(ctx, "serp:lock:"+job.ID, workerID, 5*time.Minute).Result()
		if claimErr != nil || !ok {
			continue
		}

		// DB claim: set locked_by on the job the feeder already marked 'processing'.
		// The feeder transitions status new→processing when pushing to serp:buffer,
		// so we match on 'processing' (not 'new') to set ownership.
		s.db.Exec(`UPDATE serp_jobs SET locked_by = $1, locked_at = NOW(), updated_at = NOW() WHERE id = $2 AND status = 'processing'`, workerID, job.ID)

		// --- Fetch SERP page ---
		var body []byte
		var fetchErr error

		if eng.NeedsBrowser() {
			// Fix 3: Consecutive 429 cooldown — if too many 429s, back off all tabs.
			if c429 := s.consecutive429.Load(); c429 >= 5 {
				cooldown := time.Duration(2) * time.Minute
				slog.Warn("serp: 429 cooldown — too many rate limits, backing off", "consecutive", c429, "cooldown", cooldown, "tab", tabID)
				s.redis.Del(ctx, "serp:lock:"+job.ID)
				s.db.Exec(`UPDATE serp_jobs SET status = 'new', locked_by = NULL, picked_at = NULL, updated_at = NOW() WHERE id = $1`, job.ID)
				select {
				case <-ctx.Done():
					return
				case <-time.After(cooldown):
				}
				continue
			}

			if s.fatigue != nil {
				base := s.timing.Delay()
				adjusted := s.fatigue.AdjustDelay(base)
				s.betaFatigueSum.Add(adjusted.Milliseconds())
				s.betaFatigueN.Add(1)
				time.Sleep(adjusted)
			}

			s.browserMu.Lock()
			browser := s.browser
			s.browserMu.Unlock()

			if browser == nil {
				slog.Warn("serp: browser is nil, releasing job", "tab", tabID, "job", job.ID)
				s.redis.Del(ctx, "serp:lock:"+job.ID)
				s.db.Exec(`UPDATE serp_jobs SET status = 'new', locked_by = NULL, picked_at = NULL, updated_at = NOW() WHERE id = $1`, job.ID)
				time.Sleep(5 * time.Second)
				continue
			}

			// Fix 1: Per-fetch timeout — prevent browser.Fetch from hanging forever.
			fetchCtx, fetchCancel := context.WithTimeout(ctx, 45*time.Second)

			if s.circuitBreaker != nil {
				cbFetcher := s.circuitBreaker.Wrap(browser)
				probeResp, probeErr := cbFetcher.Fetch(fetchCtx, &foxhound.Job{
					ID: job.ID, URL: job.URL, Method: "GET", FetchMode: foxhound.FetchBrowser,
				})
				if probeErr == nil && probeResp != nil && probeResp.StatusCode == 503 {
					s.betaCBSkipped.Add(1)
					directBody, directErr := s.fetchDirect(fetchCtx, job.ID, job.URL, eng)
					if directErr == nil && directBody != nil {
						body = directBody
					} else {
						fetchErr = fmt.Errorf("proxy: circuit open, direct: %v", directErr)
					}
				} else if probeErr == nil && probeResp != nil {
					s.betaCBPassed.Add(1)
					body = probeResp.Body
					if eng.IsCaptchaPage(body) {
						s.betaCBTripped.Add(1)
					}
				} else {
					s.betaCBTripped.Add(1)
					fetchErr = probeErr
				}
			}

			if body == nil && fetchErr == nil {
				steps := eng.FetchSteps()
				if len(steps) > 0 {
					body, fetchErr = scraper.FetchSERPWithEngine(fetchCtx, browser, job.URL, job.ID, steps)
				} else {
					body, fetchErr = scraper.FetchSERP(fetchCtx, browser, job.URL, job.ID)
				}
			}
			fetchCancel()
		} else if _, plain := eng.(scraper.PlainHTTPEngine); plain {
			// Internal service (SearXNG): plain pooled HTTP, no proxy, no TLS
			// impersonation. Its own per-request delay; the stealth recycle below
			// does not apply.
			delay := time.Duration(s.cfg.SERP.SearXNGDelayMs) * time.Millisecond
			if delay > 0 {
				select {
				case <-ctx.Done():
					return
				case <-time.After(delay):
				}
			}
			// No tab sleep here on purpose: the suspension state is engine-wide
			// and the read loop already skips a parked engine's list, so this
			// tab keeps serving the other engines. A job popped from the
			// legacy list can still arrive here mid-window — the classifier
			// below releases it rather than fetching in vain... but fetching
			// once is the probe that DETECTED the suspension, so one extra
			// request while the window opens is expected and cheap.
			fetchCtx, fetchCancel := context.WithTimeout(ctx, time.Duration(s.cfg.SERP.SearXNGTimeoutMs)*time.Millisecond)
			var plainStatus int
			body, plainStatus, fetchErr = plainClient.FetchPlain(fetchCtx, job.URL)
			fetchCancel()

			// SearXNG capacity failures are not job faults: classify before the
			// generic fetch-error path below. The suspension state is shared
			// across tabs, since a suspended upstream is a property of the
			// engine, not of whichever tab noticed it.
			if _, isSearxng := eng.(*scraper.SearXNGEngine); isSearxng {
				// An item that arrived while the window was already open —
				// e.g. popped from the legacy shared list, whose key is
				// always readable — is released without fetching again.
				if s.searxngBackoff.BackedOff(time.Now()) {
					_, streak := s.searxngBackoff.State()
					s.searxngSuspended.Add(1)
					release := s.searxngBackoff.Remaining(time.Now())
					slog.Info("serp: searxng still backed off — releasing job for the next window",
						"job", job.ID, "tab", tabID, "streak", streak, "release_in", release)
					s.db.Exec(`UPDATE serp_jobs SET status = 'new', next_attempt_at = NOW() + ($1 || ' seconds')::interval,
						error_msg = $2, locked_by = NULL, picked_at = NULL, updated_at = NOW() WHERE id = $3`,
						fmt.Sprintf("%d", int(release/time.Second)+1), "searxng engine in backoff window", job.ID)
					s.redis.Del(ctx, "serp:lock:"+job.ID)
					continue
				}
				decision := ClassifySearXNGOutcome(plainStatus, body, fetchErr)
				switch decision.Outcome {
				case OutcomeSuspended:
					deadline, streak := s.searxngBackoff.RecordSuspension(time.Now())
					s.searxngSuspended.Add(1)
					slog.Warn("serp: searxng upstream suspended — requeuing without burning an attempt",
						"job", job.ID, "tab", tabID, "unresponsive", decision.Engines,
						"streak", streak, "backed_off_until", deadline.Format(time.Kitchen), "error", decision.ErrMsg)
					backoff := deadline.Sub(time.Now())
					s.db.Exec(`UPDATE serp_jobs SET status = 'new', next_attempt_at = NOW() + ($1 || ' seconds')::interval,
						error_msg = $2, locked_by = NULL, picked_at = NULL, updated_at = NOW() WHERE id = $3`,
						fmt.Sprintf("%d", int(backoff/time.Second)+1), decision.ErrMsg, job.ID)
					s.redis.Del(ctx, "serp:lock:"+job.ID)
					continue
				case OutcomeSuccess:
					// First usable page clears the shared window.
					s.searxngBackoff.RecordSuccess()
					// A transport error carrying a usable body (partial read) is
					// still a page worth trusting: drop the error.
					fetchErr = nil
				case OutcomeGenuineFailure:
					// Fall through to the generic attempt-incrementing path with
					// the classifier's message.
					fetchErr = fmt.Errorf("%s", decision.ErrMsg)
				}
			}
		} else {
			// Recycle stealth fetcher periodically to rotate identity/TLS fingerprint.
			stealthCount++
			if stealthCount >= stealthRecycleAfter {
				stealth.Close()
				stealth = scraper.NewStealth(s.cfg)
				stealthCount = 0
				slog.Info("serp: stealth recycled", "tab", tabID, "engine", job.Engine)
			}
			// Per-fetch timeout for stealth too.
			stealthCtx, stealthCancel := context.WithTimeout(ctx, 30*time.Second)
			noReferer := s.cfg.SERP.DDGNoReferer && job.Engine == "duckduckgo"
			body, fetchErr = scraper.FetchSERPStealth(stealthCtx, stealth, job.URL, job.ID, noReferer)
			stealthCancel()
		}

		if fetchErr == nil && eng.IsCaptchaPage(body) {
			fetchErr = fmt.Errorf("captcha detected")
		}

		if fetchErr != nil {
			errStr := fetchErr.Error()

			// 429 backoff — sleep this tab before picking next job.
			is429 := strings.Contains(errStr, "429")
			isCaptcha := strings.Contains(errStr, "captcha")
			if is429 || isCaptcha {
				s.consecutive429.Add(1)
				backoff429 := 30 * time.Second
				slog.Warn("serp: rate limited, tab backing off", "tab", tabID, "backoff", backoff429)
				select {
				case <-ctx.Done():
				case <-time.After(backoff429):
				}
			} else {
				// Not a 429 — reset consecutive counter.
				s.consecutive429.Store(0)
			}

			// Atomic SQL increment: attempt_count increments in DB without relying on
			// transient Redis counters (Invariant #1). Cap against serp_jobs.max_attempts.
			var newAttempt, maxAttempts int
			var newStatus string
			rowErr := s.db.QueryRowContext(ctx, `
				UPDATE serp_jobs SET
					attempt_count = attempt_count + 1,
					status = CASE WHEN attempt_count + 1 >= max_attempts THEN 'failed' ELSE 'new' END,
					next_attempt_at = CASE WHEN attempt_count + 1 >= max_attempts THEN NULL
						ELSE NOW() + interval '1 second' * (30 * power(2, LEAST(6, attempt_count))) END,
					error_msg = $1,
					locked_by = NULL,
					picked_at = NULL,
					updated_at = NOW()
				WHERE id = $2
				RETURNING attempt_count, max_attempts, status
			`, errStr, job.ID).Scan(&newAttempt, &maxAttempts, &newStatus)
			if rowErr != nil {
				slog.Error("serp: update failed job error", "job", job.ID, "error", rowErr)
			} else {
				slog.Warn("serp: fetch failed", "job", job.ID, "attempt", newAttempt, "max_attempts", maxAttempts, "status", newStatus, "tab", tabID, "error", fetchErr)
			}

			s.redis.Del(ctx, "serp:lock:"+job.ID)

			if eng.NeedsBrowser() && s.lifecycle.IncrementAndCheck() {
				s.restartBrowser()
			}
			continue
		}

		// Success — reset 429 cooldown counter.
		s.consecutive429.Store(0)

		// Parse SERP results.
		results, parseErr := eng.ParseResults(body)
		if parseErr != nil {
			slog.Warn("serp: parse failed", "job", job.ID, "error", parseErr)
			s.db.Exec(`UPDATE serp_jobs SET status = 'failed', error_msg = $1, locked_by = NULL, updated_at = NOW() WHERE id = $2`,
				parseErr.Error(), job.ID)
			s.redis.Del(ctx, "serp:lock:"+job.ID)
			continue
		}

		// Relevance guard: filter irrelevant results and detect poisoned SERP pages.
		var uQuery string
		if parsedURL, err := url.Parse(job.URL); err == nil {
			uQuery = parsedURL.Query().Get("q")
		}

		kept := results
		ratio := 1.0
		if s.cfg.SERP.RelevanceGuard && uQuery != "" {
			kept, ratio = scraper.FilterRelevant(results, uQuery)
			minRatio := s.cfg.SERP.RelevanceMin
			if minRatio <= 0 {
				minRatio = 0.3
			}

			if len(results) >= 3 && ratio < minRatio {
				s.pagesIrrelevant.Add(1)
				errStr := fmt.Sprintf("irrelevant SERP page (ratio %.2f < %.2f)", ratio, minRatio)

				// Atomic SQL increment: cap retries low specifically for irrelevant pages
				// (MaxIrrelevantAttempts = 3) because poisoned pages are query-deterministic
				// and rarely self-heal, so we fail fast to preserve crawl budget and proxy bandwidth.
				// Does NOT increment consecutive429 or sleep the tab, as this is not a rate limit.
				var newAttempt, maxAttempts int
				var newStatus string
				rowErr := s.db.QueryRowContext(ctx, `
					UPDATE serp_jobs SET
						attempt_count = attempt_count + 1,
						status = CASE WHEN attempt_count + 1 >= $1 OR attempt_count + 1 >= max_attempts THEN 'failed' ELSE 'new' END,
						next_attempt_at = CASE WHEN attempt_count + 1 >= $1 OR attempt_count + 1 >= max_attempts THEN NULL
							ELSE NOW() + interval '1 second' * (30 * power(2, LEAST(6, attempt_count))) END,
						error_msg = $2,
						locked_by = NULL,
						picked_at = NULL,
						updated_at = NOW()
					WHERE id = $3
					RETURNING attempt_count, max_attempts, status
				`, MaxIrrelevantAttempts, errStr, job.ID).Scan(&newAttempt, &maxAttempts, &newStatus)
				if rowErr != nil {
					slog.Error("serp: update irrelevant job error", "job", job.ID, "error", rowErr)
				} else {
					slog.Warn("serp: irrelevant SERP page — soft-blocked",
						"job", job.ID, "engine", job.Engine, "attempt", newAttempt, "max_attempts", maxAttempts,
						"status", newStatus, "found", len(results), "relevant", len(kept), "ratio", ratio, "min", minRatio)
				}

				s.redis.Del(ctx, "serp:lock:"+job.ID)

				if eng.NeedsBrowser() && s.lifecycle.IncrementAndCheck() {
					s.restartBrowser()
				}
				continue
			}
		}

		// DB direct writes — INSERT serp_results + UPDATE serp_jobs.
		tx, txErr := s.db.BeginTx(ctx, nil)
		if txErr != nil {
			slog.Warn("serp: begin tx failed", "error", txErr)
			s.redis.Del(ctx, "serp:lock:"+job.ID)
			continue
		}

		droppedIrrelevant := len(results) - len(kept)
		inserted, duplicates, skippedBlocked, skippedContent := 0, 0, 0, 0
		for _, r := range kept {
			u := r.URL
			urlHash := dedup.HashURL(u)
			domain := dedup.ExtractDomain(u)
			if domain == "" {
				continue
			}
			// Pre-INSERT filter: drop off-niche / non-business hosts so the
			// trigger never spawns enrichment jobs we'd just skip later.
			// Without this, isSkipDomain only fires after a worker picks up
			// the locked job — wasted lifecycle. DataDome directory sites are
			// admitted only while that module is active (flag on AND proxy
			// configured); the shipped default keeps this byte-for-byte the
			// plain blocklist verdict.
			if directory.ShouldSkipDomain(isSkipDomain(domain), directory.ModuleActive(s.cfg.Directory.DataDomeEnabled, s.cfg.Directory.ProxyURL), domain) {
				skippedBlocked++
				continue
			}
			// Gambling/adult SERP title or snippet: drop before INSERT.
			if scraper.NonTargetContent(r.Title+" "+r.Snippet) != "" {
				skippedContent++
				continue
			}

			// INSERT into serp_results — trigger auto-creates enrichment_jobs.
			dbRes, insertErr := tx.Exec(`
				INSERT INTO serp_results (url, url_hash, domain, source_query_id, source_serp_id)
				VALUES ($1, $2, $3, $4, $5)
				ON CONFLICT (url_hash) DO NOTHING
			`, u, urlHash, domain, job.QueryID, job.ID)
			if insertErr != nil {
				slog.Debug("serp: insert serp_result failed", "url", u, "error", insertErr)
				continue
			}
			if n, _ := dbRes.RowsAffected(); n > 0 {
				inserted++
			} else {
				duplicates++
			}
		}
		if skippedBlocked > 0 || skippedContent > 0 {
			slog.Info("serp: blocked domains filtered pre-INSERT",
				"engine", job.Engine,
				"job_id", job.ID,
				"skipped_blocked", skippedBlocked,
				"skipped_content", skippedContent,
				"inserted", inserted,
				"total_urls", len(kept),
			)
		}

		tx.Exec(`UPDATE serp_jobs SET status = 'completed', result_count = $1, locked_by = NULL, updated_at = NOW() WHERE id = $2`,
			len(kept), job.ID)

		if err := tx.Commit(); err != nil {
			slog.Warn("serp: tx commit failed", "error", err)
			tx.Rollback()
		}

		s.urlsFound.Add(int64(inserted))
		s.pagesProcessed.Add(1)
		s.redis.Del(ctx, "serp:lock:"+job.ID)

		slog.Info("serp: page done",
			"job", job.ID,
			"engine", job.Engine,
			"found", len(results),
			"relevant", len(kept),
			"new", inserted,
			"duplicates", duplicates,
			"dropped_irrelevant", droppedIrrelevant,
			"tab", tabID,
		)

		if eng.NeedsBrowser() && s.lifecycle.IncrementAndCheck() {
			slog.Info("serp: page reuse limit reached, rotating browser", "tab", tabID)
			s.restartBrowser()
		}

		var delay time.Duration
		if s.cfg.SERP.SERPDelayMs > 0 {
			delay = time.Duration(s.cfg.SERP.SERPDelayMs) * time.Millisecond
		} else {
			delay = s.timing.PaginationDelay()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (s *SERPStage) restartBrowser() {
	s.browserMu.Lock()
	defer s.browserMu.Unlock()

	old := s.browser
	s.browser = nil

	newBrowser, err := s.lifecycle.Restart(old)
	if err != nil {
		slog.Error("serp: browser restart failed, attempting fresh create", "error", err)
		newBrowser, err = scraper.NewSERPBrowserWithPool(s.cfg, s.cfg.SERP.Concurrency)
		if err != nil {
			slog.Error("serp: fresh browser create failed", "error", err)
			return
		}
	}
	s.browser = newBrowser
	slog.Info("serp: browser rotated successfully")
}

func (s *SERPStage) fetchDirect(ctx context.Context, jobID, jobURL string, eng scraper.SearchEngine) ([]byte, error) {
	s.browserMu.Lock()
	if s.directBrowser == nil {
		db, err := scraper.NewSERPBrowserDirect(s.cfg)
		if err != nil {
			s.browserMu.Unlock()
			return nil, fmt.Errorf("direct browser init: %w", err)
		}
		s.directBrowser = db
	}
	db := s.directBrowser
	s.browserMu.Unlock()

	s.betaDirectUsed.Add(1)

	steps := eng.FetchSteps()
	var body []byte
	var err error
	if len(steps) > 0 {
		body, err = scraper.FetchSERPWithEngine(ctx, db, jobURL, "direct-"+jobID, steps)
	} else {
		body, err = scraper.FetchSERP(ctx, db, jobURL, "direct-"+jobID)
	}

	if err != nil {
		return nil, err
	}
	if eng.IsCaptchaPage(body) {
		return nil, fmt.Errorf("captcha on direct")
	}

	s.betaDirectOK.Add(1)
	slog.Info("serp: direct fetch succeeded", "job", jobID, "engine", eng.Name())
	return body, nil
}

// reconciler runs periodically to handle recovery.
func (s *SERPStage) reconciler(ctx context.Context) {
	ticker := time.NewTicker(time.Duration(s.cfg.Fetch.ReconcilerIntervalMs) * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		// 1. Reset stuck processing jobs (>5 min).
		res, err := s.db.Exec(`
			UPDATE serp_jobs SET status = 'new', locked_by = NULL, locked_at = NULL, picked_at = NULL, updated_at = NOW()
			WHERE id IN (
				SELECT id FROM serp_jobs
				WHERE status = 'processing' AND locked_at < NOW() - INTERVAL '5 minutes'
				LIMIT 200
			)
		`)
		if err == nil {
			if n, _ := res.RowsAffected(); n > 0 {
				slog.Info("serp: reconciler reset stuck jobs", "count", n)
			}
		}

		// 2. Reconcile processing queries: complete finished queries, fail exhausted queries,
		// and requeue true zombies (0 serp_jobs), decoupled from the pendingCount gate.
		s.reconcileProcessingQueries(ctx)

		// 4. Auto-expand completed queries.
		s.expandCompletedQueries()

		// 5. Beta metrics.
		if s.circuitBreaker != nil || s.fatigue != nil {
			cbSkipped := s.betaCBSkipped.Load()
			cbPassed := s.betaCBPassed.Load()
			cbTripped := s.betaCBTripped.Load()
			fatigueN := s.betaFatigueN.Load()
			avgFatigueMs := int64(0)
			if fatigueN > 0 {
				avgFatigueMs = s.betaFatigueSum.Load() / fatigueN
			}
			cbTotal := cbSkipped + cbPassed
			cbSkipPct := 0.0
			if cbTotal > 0 {
				cbSkipPct = float64(cbSkipped) / float64(cbTotal) * 100
			}
			directUsed := s.betaDirectUsed.Load()
			directOK := s.betaDirectOK.Load()
			directSuccPct := 0.0
			if directUsed > 0 {
				directSuccPct = float64(directOK) / float64(directUsed) * 100
			}
			slog.Info("beta-metrics: serp",
				"cb_skipped", cbSkipped, "cb_passed", cbPassed, "cb_tripped", cbTripped,
				"cb_skip_pct", fmt.Sprintf("%.1f%%", cbSkipPct),
				"direct_used", directUsed, "direct_ok", directOK,
				"direct_succ_pct", fmt.Sprintf("%.1f%%", directSuccPct),
				"fatigue_avg_ms", avgFatigueMs, "fatigue_samples", fatigueN,
			)
		}
	}
}

var queryExpanders = []string{
	"near me", "reviews", "classes", "best rated",
	"\"@gmail.com\"", "\"@yahoo.com\"", "email", "contact", "instagram",
}

// offTargetBeautySubstrings lists beauty/grooming substrings that identify
// off-target queries which must never be re-expanded. Match is lowercased
// Contains — ONLY these categories; wellness/spa/yoga/pilates remain on-target.
var offTargetBeautySubstrings = []string{
	"hair stylist",
	"hair salon",
	"barbershop",
	"barber",
	"nail salon",
	"nail technician",
	"beauty salon",
	"beauty therapist",
	"lash technician",
	"makeup artist",
	"esthetician",
	"skin therapist",
}

// isOffTargetQuery returns true if the query text contains a known
// beauty/grooming substring that marks it as off-target for this pipeline.
func isOffTargetQuery(text string) bool {
	lower := strings.ToLower(text)
	for _, sub := range offTargetBeautySubstrings {
		if strings.Contains(lower, sub) {
			return true
		}
	}
	return false
}

func (s *SERPStage) expandCompletedQueries() {
	rows, err := s.db.Query(`
		SELECT id, text FROM queries
		WHERE status = 'completed' AND result_count > 0 AND expanded_at IS NULL
		ORDER BY id ASC LIMIT 50
	`)
	if err != nil {
		return
	}
	defer rows.Close()

	expanded := 0
	for rows.Next() {
		var id int64
		var text string
		if err := rows.Scan(&id, &text); err != nil {
			continue
		}

		// Defense-in-depth: skip re-expansion for off-target (beauty/grooming)
		// legacy queries. Mark expanded_at now so they never re-enter this loop.
		if isOffTargetQuery(text) {
			s.db.Exec(`UPDATE queries SET expanded_at = NOW() WHERE id = $1`, id)
			continue
		}

		for _, suffix := range queryExpanders {
			variant := text + " " + suffix
			inserted, insertErr := s.queryRepo.InsertBatch([]string{variant})
			if insertErr != nil {
				continue
			}
			if inserted > 0 {
				expanded++
				// Mark variant as already expanded so it won't be expanded again (depth-1 limit).
				s.db.Exec(`UPDATE queries SET expanded_at = NOW() WHERE text_hash = $1 AND expanded_at IS NULL`,
					dedup.HashQuery(variant))
			}
		}
		s.db.Exec(`UPDATE queries SET expanded_at = NOW() WHERE id = $1`, id)
	}
	if expanded > 0 {
		slog.Info("serp: auto-expanded completed queries into variants", "new_queries", expanded)
	}
}

func (s *SERPStage) requeueStuckJobs() {
	// Limit raised to 5000 so a fresh deploy drains a larger slice of the
	// boot backlog (previously capped at 500, leaving ~116K queries stuck).
	res, err := s.db.Exec(`
		UPDATE serp_jobs SET status = 'new', locked_by = NULL, locked_at = NULL, picked_at = NULL, updated_at = NOW()
		WHERE id IN (SELECT id FROM serp_jobs WHERE status = 'processing' LIMIT 5000)
	`)
	if err != nil {
		slog.Warn("serp: requeueStuckJobs failed", "error", err)
	} else if n, _ := res.RowsAffected(); n > 0 {
		slog.Info("serp: requeued stuck serp_jobs from previous run", "count", n)
	}

	qRes, qErr := s.db.Exec(`
		UPDATE queries SET status = 'pending', updated_at = NOW()
		WHERE id IN (SELECT id FROM queries WHERE status = 'processing' LIMIT 5000)
	`)
	if qErr != nil {
		slog.Warn("serp: requeue stuck queries failed", "error", qErr)
	} else if n, _ := qRes.RowsAffected(); n > 0 {
		slog.Info("serp: requeued stuck queries from previous run", "count", n)
	}
}

func (s *SERPStage) requeuePendingQueriesToRedis(ctx context.Context) {
	rows, err := s.db.Query(`SELECT id, text FROM queries WHERE status = 'pending' LIMIT 500`)
	if err != nil {
		return
	}
	defer rows.Close()

	n := 0
	for rows.Next() {
		var id int64
		var text string
		if err := rows.Scan(&id, &text); err != nil {
			continue
		}
		payload := struct {
			ID   int64  `json:"id"`
			Text string `json:"text"`
		}{id, text}
		data, _ := json.Marshal(payload)
		// UnixMicro to match pushQueryToQueue's scoring unit; +60s future base so
		// recovered queries land at the BACK, +1s-per-item stagger (in micros) to
		// preserve batch order. (Unix-seconds scoring would jump these ahead of
		// every fresh micro-scored insert — Invariant #3.)
		s.redis.ZAdd(ctx, query.QueueKey, redis.Z{Score: float64(time.Now().Add(60*time.Second).UnixMicro() + int64(n)*1_000_000), Member: string(data)})
		n++
	}
	if n > 0 {
		slog.Info("serp: pushed pending queries to redis", "count", n)
	}
}

func (s *SERPStage) reconcileProcessingQueries(ctx context.Context) {
	// The retire list is GLOBAL, not this host's engine set: a host must never
	// dead-letter jobs of an engine another host still runs.
	retired := ParseRetiredEngines(s.cfg.SERP.RetiredEngines)
	if len(retired) == 0 {
		retired = []string{"google"}
	}

	res, err := ReconcileProcessingQueries(ctx, s.db, retired)
	if err != nil {
		slog.Warn("serp: reconcile processing queries failed", "error", err)
		return
	}

	if res.Requeued > 0 {
		s.requeuePendingQueriesToRedis(ctx)
	}
}

func shortHostname() string {
	host, _ := os.Hostname()
	if len(host) > 12 {
		host = host[:12]
	}
	return host
}

func (s *SERPStage) QueriesProcessed() int64 { return s.queriesProcessed.Load() }
func (s *SERPStage) URLsFound() int64        { return s.urlsFound.Load() }
func (s *SERPStage) PagesProcessed() int64   { return s.pagesProcessed.Load() }
func (s *SERPStage) PagesIrrelevant() int64  { return s.pagesIrrelevant.Load() }
func (s *SERPStage) SearXNGSuspended() int64 { return s.searxngSuspended.Load() }
