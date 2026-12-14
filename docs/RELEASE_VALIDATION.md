# Release validation - 2026-12-14

- Windows, isolated Python 3.12 environment, 56 pinned dependencies installed.
- pip check: passed.
- Final pytest: 196 passed, 1 skipped, 2 deprecation warnings; exit code 0.
- Skipped: a private legacy installation migration test; the migration helper is not distributed.
- Warnings: OpenTelemetry log API deprecation and Starlette TestClient HTTPX deprecation.
- OSV batch query on the revised dependency pins: no advisories returned at the time of the check.
- Python source parsed successfully; expanded credential-pattern scan returned no matches.
- Windows PowerShell setup and installer syntax checks passed.
- Source-only allowlist; no downloaded archive contents, private runtime state, credentials or production configuration.

These checks do not constitute a complete security audit or legal review. The project owner confirmed ownership of the project source and approved publication under MIT. The checks do not independently establish the provenance of every line. GitHub Actions subsequently ran. The first run failed one uptime-dependent test on a freshly booted runner (195 passed). Version 0.3.5 fixes the test setup to simulate elapsed time explicitly. The tagged release workflow requires a successful full Windows test run before publishing.
