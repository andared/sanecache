# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this project follows [semantic versioning](https://semver.org/spec/v2.0.0.html).
While the major version is 0, the public API may change in any release.

## [Unreleased]

### Documentation

- Correct the v0.9.1 installation and changelog links, and refresh the comparison
  benchmarks with the current dependency versions and recorded measurement conditions.

## [0.9.1] - 2026-12-10

### Changed

- `Len` and `Bytes` read only the shard sizes instead of taking a full `Stats` snapshot.

## [0.9.0] - 2026-10-14

### Added

- `Cache.All` and `View.All`: iterators over the cached values, for dumping a cache or
  warming another from it. A shard is copied under its read lock and yielded after it, so
  the loop may use the cache; negative and expired entries are skipped, and nothing is
  counted or reordered.
- `ViewOptions.BatchLoader` and `View.GetManyOrLoad`: batch loading for a view, by the
  caller's keys, with the cache's semantics: single flight and invalidation per key,
  `GetOrLoad` through the batch loader when there is no `Loader`, due keys refreshed in one
  call. `ViewStats.Batches` counts the calls.
- `S3FIFO`, an eviction policy that keeps new entries in a small queue until they are read
  again and remembers the keys it lets out. Reads take only a read lock, as with
  `ClearOnFull`, and `Set` still always stores. In the comparison benchmarks it matches
  otter and theine on hit rate, where LRU trails them by 5.7 points.

### Changed

- Requires Go 1.25, for `testing/synctest` in the tests; Go 1.24 is past its support window.
- `MaxBytes` no longer requires `Cost` when the value type is an interface, such as the
  `any` of a cache used through views: `NewView` then requires the view's `Cost`, and a
  value written to the cache without a cost is charged as a negative entry is, by the entry
  and its key. Other caches still panic without `Cost`.
- `New` and `NewView` panic when `TTL`, `NegativeTTL` or `RefreshAfter` is shorter than ten
  `ClockGranularity` intervals, where expiry would be off by more than a tenth of it.

### Fixed

- A failed load no longer has its zero value passed to `Cost`, which since 0.8.0 turned a
  `Cost` that reads through a nil pointer into a loader panic.

## [0.8.0] - 2026-10-09

### Added

- `Options.RefreshAfter` and `ViewOptions.RefreshAfter`: a value read after it is this old
  is returned at once and reloaded in the background, so a key in steady use does not go
  cold. Any read with a loader refreshes, `Get` and `Lookup` included; `GetManyOrLoad`
  refreshes its due keys in one `BatchLoader` call. One refresh per value; a failed one
  leaves the value to its TTL, which is never extended. Off by default; it must be shorter
  than the TTL.
- `Stats.Refreshes` and `Stats.RefreshErrors`, also in `ViewStats`, apart from `Loads`.
- `SetWithCost` and `GetOrLoadFuncWithCost` on `Cache` and `View`: the value's cost comes
  with it instead of from the `Cost` function, for values whose size is known only where
  they are produced, such as the length of the response they were decoded from.
- `Stats.Sub` and `ViewStats.Sub`: the counters gained since a previous snapshot, which is
  what a metrics exporter sends each interval. A counter that went down, from a cache
  created anew, comes back whole.

### Changed

- `Stats` and `ViewStats` gained fields. Code that builds them with positional fields needs
  updating; code that reads fields by name does not.

### Documentation

- The comparison benchmarks include theine and sturdyc, `make bench-compare` adds a serial
  `Get` and five runs of each, and the README tables are medians of those runs.
- The README compares features with otter, theine, sturdyc and ttlcache, including what
  they do that this library does not.
- The `GetOrLoadFunc` and `GetManyOrLoad` examples had each other's descriptions on
  pkg.go.dev.
- The README and the doc comments are shorter, with nothing taken out of what they promise.

## [0.7.0] - 2026-09-30

### Added

- `Cache.GetOrLoadFunc` and `View.GetOrLoadFunc`: `GetOrLoad` with the loader passed in by
  the caller, for upstream calls that need more than the key to make. Loads are shared with
  `GetOrLoad` and `GetManyOrLoad` of the same key, so callers of one key wait for whichever
  load started first. `Options.Loader` and `ViewOptions.Loader` are not needed for it.
- `Stats.LoadNotFound` and `ViewStats.LoadNotFound`: loads that ended in `ErrNotFound`,
  including keys missing from a `BatchLoader` answer.

### Changed

- `LoadErrors` no longer counts loads that ended in `ErrNotFound`. "Does not exist" is an
  answer, and counting it as a failure made a service that asks for ids that are gone look
  broken on every dashboard built on `LoadErrors`. Those loads are in `LoadNotFound` now;
  `LoadErrors + LoadNotFound` is what `LoadErrors` used to report.

## [0.6.0] - 2026-09-23

### Added

- `Options.BatchLoader` and `Cache.GetManyOrLoad`: the keys a batch does not find in the
  cache are loaded in one call. Single flight, invalidation and cancellation work per key,
  so batches and `GetOrLoad` calls that overlap share loads instead of repeating them. A
  requested key missing from the loader's answer is cached as "does not exist"; an error
  fails the whole call and nothing from it is cached.
- `GetOrLoad` falls back to `BatchLoader` with one key when `Loader` is not set, and
  `GetManyOrLoad` falls back to concurrent `Loader` calls when `BatchLoader` is not set.
- `Stats.Batches`, the number of `BatchLoader` calls.

### Changed

- `Stats.Loads` and `Stats.LoadErrors` count keys rather than loader calls. For `Loader`
  the two are the same; for a batch they are not, and counting keys keeps `Coalesced`
  comparable with `Loads`. Use `Batches` for the number of batch calls.
- The text of `ErrNoLoader` names `Options.BatchLoader` too. Compare with `errors.Is`.

### Not yet

- Views have no batch loading; `ViewOptions` is unchanged.

## [0.5.0] - 2026-09-16

### Added

- `NewView` accepts a nil cache and opens a view with caching switched off: `GetOrLoad`
  runs the loader on every call, still coalescing concurrent callers, and keeps nothing.
  Its lookups are misses, `Delete` reports false, and writes return the new `ErrDisabled`.
  `NewView(nil, …)` used to panic.
- `Cache.ViewStats`, a snapshot of the counters of every view opened on the cache, keyed
  by view name. An exporter no longer needs its own registry of views.

### Changed

- View counters belong to the view name rather than the instance: views opened with the
  same name on the same cache share one set of counters, as they already share keys.
  `View.Stats` on either instance now reports both. Code that opened several instances of
  one name and read their counters separately must read them as one.
- A negative entry is charged 128 bytes plus the length of a string key under a byte
  budget, instead of a flat 64. `BenchmarkNegativeEntryMemory` puts its real size at
  115-133 bytes before the key, so a flood of lookups for ids that do not exist took two
  to three times the memory the budget reported. Budgets now fill with negative entries
  sooner, and a shard budget below roughly 130 bytes rejects them with `ErrTooLarge`.
- The text of `ErrNoLoader` names both places a loader can come from. Compare with
  `errors.Is`, not with the string.

### Documentation

- `Options.Loader` no longer claims that a loader ignoring cancellation can put back a stale
  value; the invalidation added in 0.4.0 prevents that.

## [0.4.0] - 2026-09-09

### Changed

- `Delete` (including absent keys), `Clear`, and successful explicit writes now
  prevent outstanding loaders from publishing obsolete results. New callers no
  longer join invalidated flights; existing waiters still receive their result.
- The guarantee applies to cache loaders and typed view loaders across the same
  storage key, including separate views sharing a namespace. Successful loader
  publications also supersede competing outstanding loads. Rejected writes leave
  outstanding loads unchanged.
- A cancelled loader that ignores its context may still warm the cache, but can
  no longer overwrite a successful write or repopulate an explicitly invalidated
  key. No public signatures changed; callers relying on the old late-publication
  behaviour must account for the stronger invalidation guarantee.

### Documentation

- Documented invalidation ordering, existing-waiter results, concurrent `Clear`,
  and the distinction between invalidation and `Close`.

## [0.3.0] - 2026-09-07

### Added

- Runnable basic-cache and HTTP-loader examples, checked by the existing test matrix,
  plus a complete first program and installation commands in the README.
- `ViewOptions.Loader` and `View.GetOrLoad`, with single-flight per view instance,
  typed results, per-view cost and TTLs, negative caching, cancellation and panic
  handling matching the cache loader. View loaders receive unprefixed keys and
  operate independently from the parent cache's loader.
- `ViewStats.Loads`, `ViewStats.LoadErrors` and `ViewStats.Coalesced`, also included
  in the parent cache's counters and controlled by `Options.DisableStats`.

### Changed

- `ViewOptions` and `ViewStats` gained fields. Update positional struct literals
  to use named fields; existing named-field literals continue to work.

### Documentation

- Clarified that `singleflight.Group` leaves context and cancellation policy to its caller,
  and that BigCache and FreeCache reduce pointer scanning with on-heap byte buffers.

## [0.2.0] - 2026-09-06

### Added

- `GetOrLoad` and `Options.Loader`: a cold key is fetched once however many
  callers ask for it at the same moment. `ErrNotFound` from a loader is cached as
  a negative entry and reported back to every caller, including later ones; other
  errors are passed through unchanged and not cached. A caller that gives up does
  not cancel the load the others are waiting on, and a panicking loader reaches
  the callers rather than the process.
- Typed views over a shared byte budget: `NewView`, `ViewOptions`, `View` and
  `ViewStats`, for a cache that holds several value types under one budget. Each
  view fixes a value type, namespaces its keys with its name, and may bring its
  own `Cost` and TTLs.
- `Options.ClockGranularity`: a background goroutine holds the time, taking the
  wall-clock read off the lookup path. Expiry is then accurate to within one
  interval in either direction. A hit costs 20 ns rather than 47.
- `Stats.Loads`, `Stats.LoadErrors`, `Stats.Coalesced` and `Stats.TypeMisses`.
- Comparison benchmarks against otter v2, ristretto v2, `golang-lru/v2/expirable`
  and ttlcache v3, in a separate `benchmarks` module so that the root module
  keeps its promise of no dependencies. `make bench-compare` runs them.

### Changed

- Counters moved from the cache to the shards, on their own cache lines. One
  shared counter meant every core in the process writing to one cache line on
  every lookup, which held reads to a fifth of their throughput however many
  shards they were spread across — sharding could not help, because the lock was
  never what they were queuing for. Concurrent `Get` at 16 shards went from 64 ns
  to 40 ns under `LRU` and from 55 ns to 24 ns under `ClearOnFull`. `Stats` is
  unchanged: it already walked every shard.
- `Stats` gained fields, which moves `Entries` and `Bytes` within the struct.
  Code that builds a `Stats` with positional fields needs updating; code that
  reads fields by name does not.

## [0.1.0] - 2026-09-06

First cut.

### Added

- `Cache[K, V]` with TTL, optional jitter, and lazy plus background expiry.
- Byte budgets via `MaxBytes` and `Cost`, alongside `MaxEntries`.
- `LRU` and `ClearOnFull` eviction policies.
- First-class negative caching: `SetNegative`, `SetNegativeTTL`, `StatusNegative`.
- Optional sharding via `Shards`.
- Built-in counters via `Stats`, and an `OnEvict` callback carrying a reason.
- `ErrTooLarge` from `Set` for values that can never fit.

[Unreleased]: https://github.com/andared/sanecache/compare/v0.9.1...HEAD
[0.9.1]: https://github.com/andared/sanecache/compare/v0.9.0...v0.9.1
[0.9.0]: https://github.com/andared/sanecache/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/andared/sanecache/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/andared/sanecache/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/andared/sanecache/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/andared/sanecache/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/andared/sanecache/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/andared/sanecache/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/andared/sanecache/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/andared/sanecache/releases/tag/v0.1.0
