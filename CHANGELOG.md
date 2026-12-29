# Changelog

All notable package changes are tracked here by release.

## v0.6.0 - 2026-12-29

- **Requires a Neon endpoint that serves Realtime protocol v4.** The Neon adapter now uses `NeonRealtimeSwift` 0.3.x, which offers only `neon.realtime.v4`. No source or schema changes.
- Partial refreshes: when Neon refreshes part of a result, saved rows stay visible until the refresh completes. The refreshed rows and the confirmation of the writes they cover share one save.
- Fixed a false `duplicateModelKey` error when one change batch moved a model key from one result row to another.
- Neon snapshots and change batches read the outbox once per save instead of once per row, and leave rows that already match the server untouched. The Electric and Fetch adapters skip matching rows too. A `willSave` hook no longer sees rows that a server update leaves unchanged.
- A failed SwiftData save no longer ends Neon sync. The collection reports the error, waits, and continues from a fresh snapshot. Writes are still confirmed only after a successful save.
- A Neon collection's `status` now follows its connection: `.syncing` while connecting or reconnecting, `.ready` once a snapshot is saved. Outbound writes no longer change it to `.replaying` or `.error`; use `CollectionTransaction.status` and `conflictUpdates` for those.
- Neon collections reconnect at once when the network returns or the app enters the foreground, unless Neon set a retry time.
- After the first successful load, Neon collections keep retrying failed `loadQuery` calls, including after a user signs out. Call `stop()` at sign-out.
- Added a macOS build and test workflow.

## v0.5.2 - 2026-12-29

- Allow compatible SDK patches starting at ElectricSwift 0.1.3 and NeonRealtimeSwift 0.2.2. SwiftPM excludes ElectricSwift 0.2.0 and NeonRealtimeSwift 0.3.0 and later.
- [NeonRealtimeSwift 0.2.2](https://github.com/casvandergun/neon-realtime-swift/releases/tag/v0.2.2) recovers from common socket disconnects and guards against late capability renewal. It also accepts HTTPS endpoints and exposes connection failure diagnostics.

## v0.5.1 - 2026-11-22

- Updated [NeonRealtimeSwift](https://github.com/casvandergun/neon-realtime-swift/releases/tag/v0.2.1) to v0.2.1. The client calls the existing `loadQuery` closure before expiry and renews on the active socket. SwiftData keeps the saved rows and continues confirming writes after save.

## v0.5.0 - 2026-11-22

This release adds the Neon Realtime adapter. Existing collections require no source or schema migration.

- Added the `NeonRealtimeSwiftDataCollection` product for one sealed query per collection. It uses `RealtimeClient`, `SealedLiveQuery`, and `RawLiveQuerySubscription` from `NeonRealtimeSwift` v0.2.0.
- Save replacement snapshots and buffered commits together. Apply incremental changes through the store write gate and confirm writes once the saved result covers them, regardless of whether the batch or write response arrives first.
- Return `.committed(txid:)` for a committed write or `.unchanged` for an accepted no-op. No-ops restore the saved authoritative row and complete without waiting for a change batch.
- Retry local confirmation saves after recording the accepted response. This uses saved evidence and leaves the outbound request settled.
- Recover from transient seal HTTP failures, Neon cancellations, and stalled sockets. Reconnect honors Neon retry hints and loads a fresh capability. A stop during refresh leaves the subscription closed.


## v0.4.1 - 2026-10-24

- Updated `ElectricSwift` to v0.1.3, which fixes a live SSE loop. When one transaction changed several rows in a shape, the stream reopened at `<lsn>_0` after each up-to-date and received the later changes again, applying the same batch indefinitely. It now resumes after the last change received. No source or schema changes.

## v0.4.0 - 2026-10-24

An additive release. No source or schema migration: new parameters have defaults, and no persisted model changed since v0.3.0.

- Added a store-wide `willSave` hook (`CollectionWillSaveHandler`) to `SwiftDataCollectionStore`. It runs in the writing context, inside the write gate, immediately before every save the store makes: local mutations, rollbacks, discards, staged writes, Electric and Fetch adapter batches, shape-only subscriptions, and txid confirmation. Changes it makes join that save, so an application can keep derived local state -- such as SwiftData relationships rebuilt from foreign-key columns -- consistent with exactly the rows being written, without rescanning its store after each batch. A throw aborts the write like a failed save; in an adapter batch that leaves the rows and the checkpoint unsaved. The existing post-save `onApply` is unchanged.
- Added terminal `SwiftDataCollectionStore.close()`: stops foreground/connectivity observers, cancels retry scheduling, drains the active outbound handler and closes registered collections/shapes without removing durable rows or outbox work. A subsequent session uses a new store; closed stores reject new registrations.
- Kept optimistic deletes in `.pendingDelete` while a retryable delete attempt is failed, so deleted rows remain hidden until the intent succeeds or is discarded.
- **Behaviour change:** shape-only subscriptions created through `SwiftDataCollectionStore.shape(...)` now apply batches inside the store's write gate, like collections, so they serialize with collection commits and run the `willSave` hook.

## v0.3.0 - 2026-09-09

Store-wide dispatch ordering. Adds the private `CollectionStoreMetadata` model (registered by `SwiftDataCollectionSchema.models(including:)`) and removes `CollectionDispatchWait`; see the entries below for the source changes.

- Added `CollectionConflictDisposition` to `CollectionNonRetriableError`. A handler now says whether a permanent refusal means the server judged the intent and the client lost (`.discard`, the default) or the content is still valid (`.quarantine`). Discard runs the same atomic repair as an explicit `discard(_:)`, including its refusal to revert a row whose authoritative baseline was never observed -- such a group parks exactly as quarantine would. This changes the previous behaviour, where every non-retriable failure parked until an application discarded it by hand.
- Added `SwiftDataCollection.discardedConflicts`, a stream delivering each automatically discarded group once with the snapshot captured before repair. `conflictUpdates` reports only intent that is still parked, so it cannot carry a discard.
- Added `conflictParked` and `conflictDiscarded` trace events.
- Corrected `CollectionTransaction.wait()` to mean the final outcome. A retryable handler error settled the transaction as failed and discarded the caller's handle, so `wait()` reported a failure the outbox was still recovering from -- and a later successful retry completed a freshly built transaction the original caller never held. Waiting now continues across retries and returns when the write is authoritatively complete.
- Added `CollectionTransactionStatus.retrying`, the observable signal for an attempt that failed and will be retried, and renamed `.durablyQueued` to `.queued`.
- Made `wait()` cancellable. Cancelling the waiting task stops the wait; the mutation is durable and proceeds regardless.
- Closed the last ordering gap. A handler failure whose failure-write also failed left its group durably `sending` and owned by nobody; the lane read that as a dispatch its coordinator still owned and stepped past it, letting later transactions overtake it until the next relaunch. The lane is the sole dispatcher and drains serially, so a `sending` entry it observes is never in flight: it now asks the owning collection to reclaim the group, which records the failure it could not record before, and holds if that write fails too. Only the coordinator that abandoned a dispatch reclaims it; every other `sending` record stays bootstrap's to replay.
- Removed `CollectionDispatchWait`. Every mutation now returns once it is durably queued and holding its place in the store-wide order; callers needing the outcome await `CollectionTransaction.wait()`. The configuration was at the wrong seam: it was static per collection, but when a call should return is a property of the call, and one model has both capture paths that must not wait and interactive paths that want the result. Consumers passing `.durablyQueued` delete the argument and keep their behaviour exactly. Consumers relying on `.dispatchAttempted` should not reach for a replacement by reflex: neither is equivalent to it. `wait()` is stronger, waiting for authoritative readback rather than handler settlement, which can add substantial latency; `flush()` is store-wide and can wait on unrelated collections, so it belongs in tests, shutdown and maintenance rather than on an interactive write path. Most call sites need neither and should read row or transaction state asynchronously instead.
- Held the dispatch lane when a collection reports it cannot dispatch, rather than stepping past it. Offline pauses a collection, not one transaction, so treating it as a skip let a reconnecting store run a child ahead of its still-offline parent. The store now also brings coordinators online before opening the lane, and takes them offline after closing it.
- Treated persisted `sending` transactions as lane barriers until their collection bootstraps. A process that dies mid-dispatch leaves that state on disk, and only the owning collection rewrites it for replay, so the lane must hold rather than run its successors.
- Stopped dispatch-group compaction at any unsubmitted transaction anywhere in the store. The scan was collection-local, so it could fold a later update into an earlier request and submit it ahead of an intervening transaction in another collection.
- Made store fan-out iterate coordinators in a stable order instead of dictionary order.
- Defined the durable transaction ordering once as `CollectionTransactionOrder`, shared by the lane, the same-key barrier, the outbox queue, and overlay materialization, which previously each carried their own copy.
- Added store-wide mutation ordering. `SwiftDataCollectionStore` now owns a single durable FIFO dispatch lane that orders every collection's transactions by a store-wide sequence number and routes each back to its own collection's mutation handlers, so a child's write can no longer reach the server before the parent it references. Collections no longer schedule their own outbox.
- Moved transaction sequence allocation from per-collection `CollectionMetadata` to a new store-wide `CollectionStoreMetadata` record, allocated inside the same critical section as the durable commit that consumes it. Add `CollectionStoreMetadata` to application schemas via `SwiftDataCollectionSchema.models(including:)`.
- Made the collection write gate store-wide, so adapter application and collection commits serialize across the store rather than per collection.
- The lane advances on outbound handler return rather than adapter readback, so later writes are not coupled to txid latency. Terminal `conflicted` transactions are stepped past instead of blocking the store, while same-key successors stay behind them as before.
- A retryable transaction holds the lane until its backoff elapses, and replay holds behind an earlier transaction whose collection has not been created yet, so restart replay preserves the recorded write order.
- Added the `dispatchDeferred` trace event for lane ordering decisions, and moved `replayStarted` to collection bootstrap where persisted work is actually loaded.

## v0.2.0 - 2026-09-06

Requires an explicit source and schema migration; see "Upgrading To v0.2.0" in the README.

- Added coordinated conflict repair backed by private per-dirty-key authoritative evidence and a deterministic materializer shared by the coordinator, Electric adapter, and Fetch adapter. SwiftData application models remain the only UI read/query layer.
- Added durable conflict-group inspection through `conflicts()` and `conflictUpdates`, plus atomic `discard(_:)` that repairs visible rows and never-submitted successor payloads while preserving already-submitted request bodies.
- Persisted monotonic transaction allocation, within-transaction mutation ordering, compacted dispatch-group membership, frozen submitted requests, and conflict occurrence metadata. Same-key successors remain blocked behind parked conflicts while unrelated keys continue.
- Added `SwiftDataCollectionSchema.models(including:)` and startup schema validation for the runtime's private metadata. v0.2.0 is an explicit hard schema/source migration for older stores with dirty outboxes.
- Renamed `CollectionSyncState.syncError` to `.error` with persisted raw value `error`, and now use `.conflicted` distinctly for permanently refused intent.
- Renamed transaction and outbox `.awaitingSync` states to `.awaiting`, including the trace lifecycle state and persisted raw value.
- Corrected Electric and Fetch reconciliation so conflicted mutations remain part of the local overlay until resolved, and made authoritative server absence beneath an update remove the visible row without discarding the retained intent.
- Kept Electric reset bookkeeping limited to dirty keys while preserving evidence safely across multi-batch snapshots and restart.
- Canonicalized Electric wire keys through the collection identifier before materialization and reconciliation, including lowercase Postgres UUID keys.
- Added durable `.stagedCreate` rows with collection APIs to stage, locally update, publish, and discard existing SwiftData models without prematurely creating outbound mutations.
- Added per-managed-collection write serialization across coordinator commits, Electric batches, and Fetch snapshot application.
- Added backend-neutral staged reconciliation so adapter upserts resolve staged rows while adapter deletes and resets preserve staged work.
- Kept general authoritative direct writes deferred until cross-source ordering semantics are defined.
- Clamped retry delays and saturated transaction/mutation attempt counters to avoid overflow.
- Added network-aware offline pause/resume through injectable connectivity monitoring and an `NWPathMonitor` default.
- Pause outbound outbox dispatch while offline, keep optimistic SwiftData writes durable, and resume eligible work on reconnect.
- Made failed transactions eligible for immediate retry when connectivity returns.
- Added `CollectionNonRetriableError` for permanent handler failures that should mark local state conflicted instead of retrying.
- Added `CollectionDispatchWait` so a collection can choose whether writes return once durably queued or once outbound dispatch has been attempted. The default, `.dispatchAttempted`, preserves existing behaviour; `.durablyQueued` keeps latency-sensitive local-first writes off the network round trip.
- Exposed `SwiftDataCollection.flush()` so callers can drain pending dispatch explicitly, which `.durablyQueued` collections need in tests and shutdown paths.
- Documented current TanStack offline-transaction parity, intentional SwiftData/Electric differences, and future cross-collection scheduling work.

## v0.1.2 - 2026-07-04

- Added collection schema-aware row normalization.
- Renamed collection callbacks and flush APIs.
- Refactored Electric collection transaction reconciliation.
- Split diagnostics into app logger and OSLog tracing paths.
- Added diagnostics levels and payload filtering.
- Deferred same-key dispatch behind unresolved predecessors and compacted pending successor updates during dispatch.

## v0.1.1 - 2026-06-14

- Added date-aware collection row conversions.

## v0.1.0 - 2026-06-12

- Added SwiftData collection transaction coordination.
- Added the MIT license.
- Simplified collection row sync metadata.
- Restored the Swift package manifest and lockfile.
- Added the fetch-backed SwiftData collection adapter.
- Refined fetch adapter scope IDs and mutation reconciliation.
- Removed the Electric collection convenience overload from the public API.

## v0.1.0-beta.1 - 2026-05-23

- Initial beta release of `SwiftDataCollection`.
- Added batch apply summaries and shape-store failure reporting at the tagged commit.

Note: the GitHub release was published on 2026-05-23; the tag points at commit `2d3b6ce`, dated 2026-06-12.
