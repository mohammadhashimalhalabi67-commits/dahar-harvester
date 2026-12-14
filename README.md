# Dahar Harvester

[Arabic documentation](README.ar.md)

A local Python application for responsible website archiving and structured content extraction. This is a source-only publication candidate based on version 0.3.4, not a released package.

## Features
- Same-domain HTML and asset archiving with configurable YAML profiles.
- SQLite checkpoints, pause/resume, bounded retries and content-addressed SHA-256 deduplication.
- Robots.txt checks, adaptive request pacing and pauses on access restrictions.
- Offline re-extraction, JSON, CSV, XLSX, TXT, ZIP and optional HTTP WARC.
- Local Arabic browser interface.

## Windows quick start
Install Python 3.12, run setup.bat, then start.bat. The application binds to localhost on port 8766. The public edition uses separate default archive and export folders. Choose a new local archive folder before starting a job. Audio/video files can be archived; duration metadata is currently limited to supported WAV audio. Do not expose the local API to the internet.

## Responsible use
Archive only material you are authorized to collect. Respect site terms, robots.txt, copyright, privacy and request limits. Do not bypass blocks or access controls. This repository does not include collected third-party content or private archive data.

## Development
See docs/ARCHITECTURE.md. Run python -m pytest -q in an isolated development environment after installing requirements. Review the tests for external dependencies before running.

## Status
Publication candidate: security, dependency licenses, clean installation and test results must be reviewed before public release.
