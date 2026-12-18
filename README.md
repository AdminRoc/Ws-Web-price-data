# Ws-Web-price-data

**Warframe Market listing-derived estimates, daily aggregates, and item-level time series.**

Ws-Web-price-data is maintained by Warframe Speed as a public reference for players, guide authors, and community tool developers. It publishes sampled platinum estimates and describes how they are constructed, so readers can compare values over time, trace a chart to a specific release, and judge the strength of its sample coverage. The public dataset gives community projects a shared reference without requiring each project to collect the same market data independently.

## Estimation and coverage

For a sell-side estimate, the collector selects visible listings with a positive platinum price from users marked online or in game. Where an estimate is rank-specific, it filters by rank before computing the statistic.

| Eligible listings | Per-capture estimate |
| --- | --- |
| Three or more | Arithmetic mean of the second- and third-lowest asking prices, rounded to whole platinum. |
| One or two | Arithmetic mean of the available prices, rounded to whole platinum and flagged as a small sample. |
| Zero | Null estimate. |

For eligible prices of `8`, `10`, `14`, and `25` platinum, the estimate is `12` platinum. This is a low-end order-statistic estimator. Its inputs are advertised asking prices, so the result describes the sampled listings and carries no information about which listings resulted in completed trades.

A successful request with no eligible listings is recorded separately from a failed request or an item the collector never reached. A partial capture can contribute valid observations to price history while the Item view retains the most recent complete capture as its baseline.

### From captures to daily values

Daily aggregation uses the UTC+08:00 calendar day. For each item, it computes the arithmetic mean of the non-null per-capture estimates for that day. Each valid capture contributes one estimate to that mean. Consequently, a daily value is an average across capture times, and its sample counts describe capture records. A day with no valid captures contributes no daily value for that item.

The price table's `last_avg` is the most recent closed-day average supported by observations, or null when there is no such average. A dashboard can use that field for the latest settled value. A chart should read the item's series and preserve gaps where the source has no daily observation.

## Published datasets

| Artifact | Function |
| --- | --- |
| [Release manifest](data/release-manifest.json) | Records the data revision and integrity metadata for release artifacts and indexes. |
| [Item catalogue](data/meta/items.json) | Supplies item identities and metadata for interpreting price records. |
| [Latest capture metadata](data/meta/latest.json) | Identifies the current data revision and snapshot date. |
| [Item price baseline](data/meta/item-averages.json) | Provides the estimates used by the Item view. |
| [Current price table](data/table/latest.json) | Provides display-ready price records and closed-day comparison values. |
| [Snapshot index](data/release/snapshots-index.json), [daily index](data/release/daily-index.json), and [series index](data/release/series-index.json) | Enumerate captured observations, daily aggregates, and per-item history, respectively. |

## Reproducibility and maintenance

Fetch the release manifest at a full Git commit SHA. Resolve its paths relative to `data/` at that same commit, and validate the byte lengths and SHA-256 digests recorded by the manifest or the applicable index. For a historical chart, follow the manifest's `series` index, verify that index, then verify the individual series file before reading it. Retain the Git SHA and the dataset's `data_revision` with any exported chart or derived dataset.

```text
https://raw.githubusercontent.com/AdminRoc/Ws-Web-price-data/<commit-sha>/data/release-manifest.json
```

Verify a local checkout from the repository root.

```sh
python scripts/build_release_manifest.py --verify
```

The [capture workflow](.github/workflows/fetch-snapshots.yml) collects observations and builds the dataset. The [publication workflow](.github/workflows/publish-kv.yml) supports publishing a committed release without issuing a new capture.

## Long-term stewardship

The pipeline retains item-level and daily history independently of the shorter capture window. Separating those layers keeps historical charts useful as recent snapshots rotate out. Sampling remains bounded by request pacing and honors upstream backoff instructions. When coverage is incomplete, the dataset preserves the distinction between an observed absence of eligible listings and a missing request.

When reporting a discrepancy, include the release SHA, item slug, rank where applicable, UTC+08:00 date, and the affected field. Specify whether the issue concerns a capture, a closed-day aggregate, or the Item baseline. For time-series or identity corrections, identify the records that should remain continuous across the change. This gives maintainers reproducible evidence and helps downstream users assess the effect of a correction.
