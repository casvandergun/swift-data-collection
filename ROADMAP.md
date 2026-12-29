# Roadmap

This roadmap tracks planned package work by version. See `CHANGELOG.md` for released changes.

The package provides the collection core and backend adapters:

1. `SwiftDataCollection`
   The SwiftData-first collection core: optimistic local mutations, transaction-first durable outbox state, replay, retry, lifecycle, and backend-neutral row materialization.
2. `ElectricSwiftDataCollection`
   Electric shape subscriptions, row conversion, SwiftData materialization, and txid-backed completion using `ElectricSwift` 0.1.x starting at 0.1.3.
3. `FetchSwiftDataCollection`
   Snapshot materialization and write confirmation through a refresh.
4. `NeonRealtimeSwiftDataCollection`
   Sealed-query synchronization and durable write confirmation using `RawLiveQuerySubscription` from the standalone `NeonRealtimeSwift` 0.3.x, which speaks Neon Realtime protocol v4.

## Current Status

Latest released version: `v0.5.2`.

v0.6.0, in progress, moves the Neon adapter to protocol v4 and saves partial refreshes atomically.

Both SDKs can receive compatible patch updates without a collection release. Minor SDK upgrades require an explicit compatibility review.

v0.5.1 adds in-place capability renewal for Neon collections through their existing `loadQuery` closure.

v0.5.0 adds the Neon Realtime adapter, with sealed-query synchronization, reconnect, and local confirmation retries for accepted writes.

v0.4.1 updates ElectricSwift to fix a live SSE loop after multi-row transactions. v0.4.0 adds a store-wide `willSave` hook, so applications derive local state from the rows each save writes instead of rescanning after every batch, and terminal `close()` for session-scoped stores. v0.3.0 introduced store-wide dispatch ordering; v0.2.0 added offline pause/resume, durable staged inserts, and coordinated conflict inspection and repair. See `CHANGELOG.md` for details.

The collection path is restart-grade and offline-aware. Transaction durability is transaction-first on disk, optimistic deletes are recoverable, retry/replay is autonomous, network loss pauses outbound dispatch, reconnect resumes eligible work, one managed shape or collection per model type is enforced, and the release-grade evidence bar is in place.

The Electric adapter contains the old read-side SwiftData sync pieces, so there is no separate `ElectricSwiftData` module in this package.

## Release Checklist

- For v0.6.0, tag NeonRealtimeSwift 0.3.0 and restore the versioned requirement in `Package.swift`, which follows its `main` branch until then.
- Review new public API names and access levels.
- Run the full Swift test suite with the Xcode toolchain.
- Update README examples if any public API names change.
- Move the release's entries under a dated version heading in `CHANGELOG.md`, and update "Current Status" above.
- Tag and publish the release.

## Next

### Neon Realtime

Each step pairs a `NeonRealtimeSwift` minor release with a collection minor release.

- **v0.7.0, with NeonRealtimeSwift 0.4.x:** on-demand subscriptions and subset reads, first in the client. Collections need durable coverage metadata before they can use them: with partial coverage, a missing row can be deleted, outside the query, or not downloaded yet.
- **v0.8.0, with NeonRealtimeSwift 0.5.x:** live pagination on top of on-demand sync. The collection controls which rows are synced, and SwiftData queries control how the UI reads them.
- **Later:** evaluate connection multiplexing and shared subscriptions.

Out of scope: the JavaScript SDK's materialized row cache, a second reactive query layer, and client-side SQL evaluation.

### Planned Decisions

- Do not add `waitForDispatch()` without a concrete caller that needs the midpoint -- a server that
  accepts a write well before the authoritative row reappears through sync. It exposes an internal
  scheduling phase, does not throw the dispatch failure, and callers wanting certainty need `wait()`
  anyway.
- Define named idempotency-key ergonomics for mutation handlers. The current fallback is `context.transaction.id`.

### Scheduling

- Scope explicit transaction dependencies (`dependsOnTransactionIDs` / `dependsOnKeys`) or dependency-aware lanes if head-of-line blocking in the store-wide lane becomes a measured problem.

### Retry And Outbox Operations

- Scope a `beforeRetry`-style hook against the existing repair and frozen-request contracts. Dropping work must use materialization; already-submitted request bodies must remain stable.
- Scope durable retention for resolved/discarded delivery records. Automatic `.discard` now produces these routinely, so retention needs a policy sooner than when every refusal parked. Age alone must not delete unresolved intent or its base.
- Use the conflict inspection/discard interface as the first outbox administration surface. Defer generic removal/clear operations until they can share its atomic repair path.

### Diagnostics And Status

- Add a programmatic debug/trace event stream in addition to log sinks.
- Expose first-class status snapshots such as last sync age, current replay state, current connectivity state, pending/running outbox counts, and queued transaction summaries.

### Adapter And Type Ergonomics

- Support deferred or async resolution of request headers and extra parameters.
- Expand schema-driven coercion beyond the currently implemented common scalars, arrays, and JSON shapes.
- Thread `ElectricCollectionSyncUtilities` through richer handler contexts if the public API needs it, while keeping Electric-specific utilities out of `SwiftDataCollection`.
- Define revision or ordering-evidence semantics before considering a general authoritative direct-write API.

## Backlog

### Concurrent-Edit Detection

- Scope backend-neutral expected-version/conditional-write semantics with concrete application cases, including how handlers report rejection and adapters provide authoritative evidence.
- Keep this distinct from v0.2.0 refusal repair. The package currently does not detect concurrent edits, and Electric patches do not determine the application's outbound conflict policy.
- Define merge/rebase behavior only after version and evidence contracts exist; reuse conflict inspection and repair where appropriate.

### Snapshot And Subset APIs

- Add explicit snapshot and subset support where it fits the SwiftData-first model.
- Define how partial-sync or subset data interacts with SwiftData reads.

### Internal State-Machine Refinement

- Continue splitting collection runtime behavior into focused components instead of growing the coordinator.
- Prefer focused collaborators for lifecycle, dispatch, retry, txid registration, pending-state refresh, and failure handling.

## Design Guidance

The TypeScript and TanStack references remain behavioral references, not implementation templates.

### What To Port

- transaction-first durability discipline
- replay on restart
- autonomous retry scheduling
- network-aware pause/resume with reconnect-triggered retry reset
- explicit non-retriable failure signaling
- evidence-based completion using observed sync state
- collection-scoped metadata and reset behavior
- adapter-owned protocol translation and confirmation semantics

### What Not To Port Literally

- TanStack DB's live-query engine
- TanStack DB's index/query runtime
- a second optimistic row store layered over SwiftData
- browser-specific storage and coordination assumptions
- TypeScript-style utility bags when typed Swift facades are clearer

Private base metadata retained only for unresolved keys is permitted as write-coordination state. It must not expose a collection read/query interface or grow into a general row cache; base, outbox, and visible-row transitions must commit atomically.

### Current TanStack Offline-Transaction Diffs

The Swift implementation should match TanStack's behavior where it maps cleanly to SwiftData, but these differences are intentional or still open:

- **Authoritative completion:** TanStack removes an outbox transaction when the mutation function succeeds. SwiftDataCollection may remain `.awaiting` until its saved result covers the write. A successful Neon no-op resolves from the saved authoritative baseline and removes its optimistic overlay.
- **Permanent failures:** TanStack's `NonRetriableError` removes the transaction from the outbox and rejects waiters; its optimistic state was only ever an in-memory overlay, so dropping it costs nothing durable. SwiftDataCollection wrote optimistically into SwiftData, the application's real database, so it makes the choice explicit: `.discard` abandons the intent and repairs the row from retained authoritative evidence, `.quarantine` keeps it parked for inspection, and a discard whose baseline is unknown parks rather than guessing.
- **Scheduling scope:** both schedule through one global serial executor. TanStack's `KeyScheduler` holds a single running slot and only ever runs the queue head, ordering by `createdAt`; its `maxConcurrency` config field is not read. SwiftDataCollection orders by a persisted monotonic sequence instead of wall-clock time, and must additionally step past parked conflicts because it retains permanently refused intent where TanStack removes it.
- **Storage and leadership:** TanStack needs IndexedDB/localStorage fallback and Web Locks/BroadcastChannel leader election. SwiftDataCollection uses SwiftData durability and does not have browser tab leadership.
- **Outbox administration:** TanStack exposes broad outbox inspection and removal APIs. SwiftDataCollection intentionally exposes only conflict-group inspection, safe discard, and the discarded-conflict stream today; generic administration remains deferred.
- **Retry filtering:** TanStack has `beforeRetry` to filter loaded transactions before replay. SwiftDataCollection does not yet expose an equivalent hook.
- **Idempotency ergonomics:** TanStack passes an explicit `idempotencyKey` into mutation functions. SwiftDataCollection handlers can use `context.transaction.id`, but a named idempotency-key convenience is still open.

## Current Known Constraints

- SwiftData sync currently enforces one managed shape or collection per model type within a `SwiftDataCollectionStore`.
- The automated confidence bar is restart-grade persistence coverage plus high-fidelity protocol-contract tests, not a full live backend E2E lane.
- Dynamic headers and parameters are not yet supported.
- Postgres coercion coverage is still incomplete.
- A dispatch abandoned by a failed failure-write is recovered as a failed attempt with backoff, so it keeps its place in the order. Its handler may already have reached the server, so recovery replays under the same at-least-once contract as restart replay.
- A slow or retrying transaction holds every later transaction in the store behind it. Dependency-aware lanes are deferred until measured head-of-line blocking justifies the persisted dependency graph.
- The lane holds, rather than reordering, whenever earlier work cannot be dispatched: its collection is offline, its collection has not been created yet, or a persisted `sending` record is waiting for its collection to bootstrap.
- Replay holds behind an earlier pending transaction whose collection has not been created yet. An application that permanently stops creating a collection with unresolved outbox work must discard that work to release the lane.
- General pending/running outbox administration is not exposed; only conflict inspection and discard are public.
- Mutation handlers do not yet receive a named idempotency-key field; use the transaction ID when idempotency is required.
- There is no `beforeRetry`-style hook for apps to filter or drop loaded transactions before replay.
- Resolved/conflicted outbox retention is not yet bounded by a cleanup policy.
- General authoritative direct writes are not exposed; staged rows become synchronized only through their managed adapter.
- Concurrent standalone Electric row application and managed collection writes over the same model type are unsupported.
