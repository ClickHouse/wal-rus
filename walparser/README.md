PostgreSQL WAL (XLOG) record parser extracted from
[wal-rus](https://github.com/ClickHouse/wal-rus). A port of wal-g's
`internal/walparser`.

Requires WAL from PostgreSQL 15 or newer.

Use slice-based parsers and `walk_segment_locations` in `no_std` builds with
`alloc`. Enable `std` (on by default) for `WalParser::save`, `WalParser::load`,
`extract_locations_from_wal_file`, and writing delta location lists.

```toml
pg-walparser = { version = "0.3", default-features = false }
```
