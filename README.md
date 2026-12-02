# opngw-database

SQLite database engine of opngw (D1 model): one writer per database, HTTP/JSON query API with an authorizer and strict limits, continuous WAL shipping to S3 and point-in-time restore.

Part of [opngw](https://github.com/benouarets-dev/opngw), the open API gateway and hosting
platform. Design decisions are recorded as ADRs in the main repository (`docs/adr/`).

## Development

```sh
scripts/check.sh   # formatting, Clippy, tests, cargo deny, cargo audit, secret scan
```

Requires the Rust toolchain from `rust-toolchain.toml`, `cargo-deny`, `cargo-audit` and
`gitleaks`.

## License

[AGPL-3.0-only](LICENSE)
