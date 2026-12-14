# Dahar Harvester v0.3.5

First public MIT-licensed source edition of Dahar Harvester.

## Highlights
- Local Arabic web interface for Windows.
- Configurable, responsible website archiving and structured extraction.
- SQLite checkpoints, resume support and SHA-256 deduplication.
- JSON, CSV, XLSX, TXT, ZIP and optional WARC export.
- Independent local configuration and storage paths.

## Install
Download and extract the source ZIP. Install Python 3.12, run setup.bat, then start.bat. The application opens on http://127.0.0.1:8766.

## Validation
The original edition passed 196 local tests (one private migration test excluded). This patch corrects an uptime-dependent safety test discovered in GitHub CI. Publication is gated on successful Windows CI. The extraction parser version remains 0.3.4.

No private website source, archive content, credentials, or databases are included. Audio/video duration extraction is limited to supported WAV audio.

Licensed under MIT; dependencies retain their own licenses.
