# Dahar Harvester

[Arabic documentation](README.ar.md) | [Project website](https://6dahar.com/) | [Download v0.3.5 (ZIP)](https://github.com/mohammadhashimalhalabi67-commits/dahar-harvester/archive/refs/tags/v0.3.5.zip)

[![Windows tests](https://github.com/mohammadhashimalhalabi67-commits/dahar-harvester/actions/workflows/tests.yml/badge.svg)](https://github.com/mohammadhashimalhalabi67-commits/dahar-harvester/actions/workflows/tests.yml)

A local Python application for responsible website archiving and structured content extraction. Version 0.3.5 is the first packaged public release, licensed under MIT.

## Features
- Same-domain HTML and asset archiving with configurable YAML profiles.
- SQLite checkpoints, pause/resume, bounded retries and content-addressed SHA-256 deduplication.
- Robots.txt checks, adaptive request pacing and pauses on access restrictions.
- Offline re-extraction, JSON, CSV, XLSX, TXT, ZIP and optional HTTP WARC.
- Local Arabic browser interface.

## Screenshots

The actual Arabic interface, captured with empty demonstration settings (no private archives or live crawling).

![Dahar Harvester dashboard](docs/screenshots/dashboard.png)

![Website archiving and export controls](docs/screenshots/website-archiving.png)

## Windows quick start
Download the source ZIP above and extract it to a new folder. Install Python 3.12, run setup.bat, then start.bat. The application binds to localhost on port 8766. The public edition uses separate default archive and export folders. Choose a new local archive folder before starting a job. Audio/video files can be archived; duration metadata is currently limited to supported WAV audio. Do not expose the local API to the internet.

## License

[MIT](LICENSE) applies to the project source. Dependencies retain their own licenses. The project is distributed without archived website content or private data.

## Responsible use
Archive only material you are authorized to collect. Respect site terms, robots.txt, copyright, privacy and request limits. Do not bypass blocks or access controls. This repository does not include collected third-party content or private archive data.

## Development
See docs/ARCHITECTURE.md. Run python -m pytest -q in an isolated development environment after installing requirements. Review the tests for external dependencies before running.

## Status
The original public-source edition was validated locally on Windows with Python 3.12 (196 tests passed, one private-installation migration test skipped). Version 0.3.5 makes the database safety test independent of machine uptime; current CI status is shown above. See [release validation](docs/RELEASE_VALIDATION.md).
