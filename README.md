<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Run Any Singer Tap and Query Its Streams in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-singer/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-singer/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-singer/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-singer?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/singer/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-singer</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

[Singer](https://hub.meltano.com/singer/spec) taps are command line extractors (about
600 of them are listed on [Meltano Hub](https://hub.meltano.com/extractors/)): GitHub,
Postgres, Salesforce, Stripe, CSV files and many more. This worker runs any of them from
DuckDB and returns their streams as typed tables.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/singer/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'singer' AS singer (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-singer@v0.2.0 vgi-singer-worker'
);

-- Which streams tap-github offers and how each replicates
SELECT stream, key_properties, replication_method,
  len(columns) AS column_count
FROM singer.main.discover('tap-github')
ORDER BY stream;

-- How many streams tap-github discovers
SELECT streams, json_keys(catalog) AS keys
FROM singer.main.catalog('tap-github');

-- The first ten customers from a CSV file read by MeltanoLabs tap-csv
SELECT id, name
FROM singer.main.read_stream(
  'tap-csv',
  'customers',
  pip_url := 'git+https://github.com/MeltanoLabs/tap-csv.git'
)
ORDER BY id
LIMIT 10;
```

## Documentation

- **[Orchard: Run Any Singer Tap and Query Its Streams](https://query.farm/products/orchard/connectors/singer/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/singer/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
