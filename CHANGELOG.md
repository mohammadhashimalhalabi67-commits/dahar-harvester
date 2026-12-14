# Changelog

## 0.3.5 - first packaged public release

- Fix database and disk safety test timing on freshly booted CI machines.
- Add actual interface screenshots, a tagged source download, and release notes.
- Automate publishing a source ZIP and SHA-256 checksum only after Windows tests pass on the release tag.
- The parser version remains 0.3.4 because extraction behavior is unchanged.

## 0.3.4 - public source edition

- Separated from the private Dahar installation and its archives.
- Standalone Windows setup and loopback port 8766.
- Separate suggested archive and export directories.
- Removed the GPL-licensed Mutagen dependency from this candidate; duration extraction is limited to WAV.
- Added security and contribution guidance.
- Updated five dependency pins after OSV review.
- Made archive-folder write checks use unique temporary files rather than a fixed filename.

The original private installation is unchanged. The project owner has authorized the MIT license. Publication on GitHub is a separate step.
