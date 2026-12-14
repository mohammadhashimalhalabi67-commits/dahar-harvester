# Architecture

Dahar Harvester is a local Windows Python application. FastAPI/Uvicorn binds only to 127.0.0.1:8766. A static UTF-8 interface uses local JSON APIs. No production Dahar service, database, account, or upload is used.

The supervisor persists selected archive root and a job registry in runtime/settings.json. A worker process handles one active job; other jobs remain available to inspect and export. Only local requests with the expected header and origin may mutate state. Public source URLs reject credentials and private network addresses; a test-only environment override permits isolated fixture-server tests.

Crawlee BasicCrawler owns request execution, named filesystem queue storage, retry dispatch, and bounded concurrency (one). HTTPX retrieves public responses and bounded direct assets. Session pools, proxy rotation, retry-on-blocked and authentication are disabled. Protego applies robots.txt including wildcard rules. Redirects are checked before following and cannot leave the configured domain.

SQLite is the canonical archive index and restart checkpoint. Each execution builds its persisted Crawlee queue from pending/processing SQLite rows. A job uses a new execution queue name following restart to avoid waiting for stale leases. SQLite and the queue cannot share one atomic transaction: idempotent writes and completed-record checks reconcile this boundary. Source blobs are saved atomically before references are committed. Discovery completes before the page's job status becomes done.

Pause and Stop finish the current operation or preserve it as pending. In-flight requests may take up to the 40-second timeout to return. A worker checks desired state before issuing each network request, during rate/backoff waits, and through a polling task. A worker observes supervisor death and pauses. After hard worker termination, the next execution returns processing URLs to pending and skips globally completed records. Runtime retries are stored in SQLite across interruptions.

Default rate is 0.5 requests/sec; asset and public adapter requests share the same limiter. 429 lowers the rate, respects Retry-After and delays at least 30 seconds. Three 429s or two 403s pause the job. 5xx/timeouts lower the rate and back off. Error counts, bytes, rates and latency are actual fetch events. The benchmark has three samples each at 0.5, 1 and 2 rps and stops when unhealthy. Short benchmark health is not a recommendation to increase long-crawl rate.

Profiles contain configuration, exclusions, selectors and optional local Python hooks. The generic core never contains poet IDs or site-specific extraction selectors. PoetsGate's adapter uses the page's public poem-list POST for pagination and its explicit DOM hemistich IDs. The acceptance test chooses poet 64; the adapter supports other poets.

Generic mode archives HTML, builds an inventory, discovers media and preserves page-to-asset relationships. Generic structured fields require selectors; absent configuration is explicit. Cross-domain media and embeds remain references. JS-only websites need an adapter hook or later browser archival; generic HTTP capture does not claim browser fidelity.

All modes preserve original page bytes for reprocessing. Structured records retain source lines, raw text, explicit verses, source IDs, hashes and parse confidence. Original text is never normalized in place. JSON and ZIP are required exports; CSV, XLSX and TXT are implemented too. ZIP manifests include hashes and associated raw pages/media.

Browsertrix/WACZ is deferred to optional high-fidelity work following review. warcio's optional HTTP WARC layer works without Docker and is clearly separate from browser replay archives.
