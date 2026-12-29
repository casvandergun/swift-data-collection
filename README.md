# SwiftDataCollection

`SwiftDataCollection` is a SwiftData-first collection runtime for optimistic writes, durable transactions, retry/replay, and collection lifecycle coordination.

The package is intentionally SwiftData-first:

- SwiftData is the only reactive row and query layer for app UI.
- `SwiftDataCollection` is the backend-neutral core entrypoint.
- `ElectricSwiftDataCollection` is the first adapter implementation.
- There is no second in-memory collection row store.

See [ROADMAP.md](ROADMAP.md) for planned parity and runtime work.

## Package Layout

- `SwiftDataCollection`
  - `SwiftDataCollectionStore` as the shared infrastructure entrypoint
  - `SwiftDataCollection<Model, ID>` for typed collection APIs
  - `CollectionOptions` and `CollectionAdapter` for adapter-driven construction
  - `CollectionValue`, `CollectionRow`, `CollectionRowDecoder`, and `CollectionModelIdentifier`
  - transaction-first durable outbox models and optimistic write coordination

- `ElectricSwiftDataCollection`
  - Electric-backed `electricCollectionOptions(...)`
  - `ElectricCollectionOptions<Model, ID>`
  - `ElectricMutationSubmission.immediate`, `.txid(Int64)`, and `.txids(Set<Int64>)`
  - `ElectricCollectionSyncUtilities.awaitTxID(...)` and `awaitMatch(...)`
  - `ElectricShapeStore`, `ElectricShapeSubscription`, and `ElectricSwiftDataRowApplier`
  - `ElectricCollectionSynchronizer` for mutation-aware Electric reconciliation

- `FetchSwiftDataCollection`
  - fetch-backed `fetchCollectionOptions(...)`
  - complete-snapshot materialization into SwiftData
  - mutation handlers that complete after an automatic refresh
  - `.deleteSyncedRows` and `.keepLocalRows` missing-row policies

- `NeonRealtimeSwiftDataCollection`
  - one sealed Neon query backed by `neonCollectionOptions(...)`
  - atomic snapshot and change application with committed transaction confirmation

The Electric adapter accepts [ElectricSwift](https://github.com/casvandergun/electric-swift) from `0.1.3` up to but excluding `0.2.0`. The Neon adapter accepts [NeonRealtimeSwift](https://github.com/casvandergun/neon-realtime-swift) from `0.3.0` up to but excluding `0.4.0`. Update your app’s resolved dependencies to pick up compatible patches.

## Architecture

The core/adapter split follows the TanStack collection-adapter responsibility model without porting TanStack DB’s in-memory query engine:

- `SwiftDataCollection` owns collection transactions, durable queue state, optimistic SwiftData writes, retry/replay, and lifecycle state.
- `ElectricSwiftDataCollection` owns Electric shape subscriptions, txid handling, Electric row translation, and shape-batch materialization into SwiftData.
- App UI continues to read SwiftData directly with `@Query` or `FetchDescriptor`.

### Keeping derived local state consistent

`SwiftDataCollectionStore(modelContainer:willSave:)` takes a hook that runs immediately before every save the store makes -- local writes, rollbacks, staged writes, adapter batches, and confirmation. It runs in the writing context inside the store's write gate, and anything it changes is saved with the rows:

```swift
let store = SwiftDataCollectionStore(modelContainer: container) { context in
    // Exactly what this save will write, with optimistic overlays applied.
    for case let child as Child in context.insertedModelsArray + context.changedModelsArray {
        let parentID = child.parentID
        let parent = try context.fetch(
            FetchDescriptor<Parent>(predicate: #Predicate { $0.id == parentID })
        ).first
        if child.parent?.persistentModelID != parent?.persistentModelID {
            child.parent = parent
        }
    }
}
```

Keep the hook proportional to the rows in the save, and use only the given context: calling collection APIs from it deadlocks on the write gate. A throw aborts the write.

Electric protocol rows are translated at the adapter boundary:

```text
ElectricRow / ElectricValue
  -> CollectionRow / CollectionValue
  -> SwiftDataCollectionModel
  -> SwiftData @Model
```

## Fetch-Backed Collection

Create the container with the runtime's metadata schema as well as your app models:

```swift
let schema = Schema(SwiftDataCollectionSchema.models(including: [Todo.self]))
let container = try ModelContainer(for: schema)
```

For Electric, include `ElectricShapeMetadata.self` in the application model list
too. The helper registers private write-coordination metadata; UI continues to
query `Todo` directly. Collection registration throws if required metadata is
missing from the supplied container.

```swift
import FetchSwiftDataCollection
import SwiftDataCollection
import SwiftData

let store = SwiftDataCollectionStore(modelContainer: container)

let todos = try await store.collection(
    Todo.self,
    options: fetchCollectionOptions(
        debugName: "Project todos",
        scopeID: "project:\(projectID)",
        identifier: todoIdentifier,
        fetch: { _ in
            try await api.todos(projectID: projectID).map(\.collectionRow)
        },
        onUpdate: { context in
            try await api.todos.update(context.mutations)
        }
    )
)

await todos.start()
```

The fetch adapter treats each successful fetch as the complete authoritative snapshot for the named `scopeID`. It does not manage dynamic subsets or overlapping query keys; bound the fetch closure itself, for example by project or account, when the server table is large. Mutation completion assumes the fetch endpoint provides adequate read-after-write behavior.

## Neon Realtime Collection

Add [SwiftDataCollection](https://github.com/casvandergun/swift-data-collection) at version `0.6.0` or later and link its `NeonRealtimeSwiftDataCollection` product. For targets that import [NeonRealtimeSwift](https://github.com/casvandergun/neon-realtime-swift) directly, add its product with the same requirement, `.upToNextMinor(from: "0.3.0")`.

The collection package requires Swift tools 6.3 and supports iOS 17 and macOS 14 or later.

Register the application model with `SwiftDataCollectionSchema.models(including:)`. Give the collection a stable scope ID, a loader for fresh sealed capabilities, and the SwiftData fetch descriptor for the local rows this query owns.

```swift
import NeonRealtimeSwift
import NeonRealtimeSwiftDataCollection
import SwiftData
import SwiftDataCollection

let todos = try await store.collection(
    Todo.self,
    options: neonCollectionOptions(
        scopeID: "project:\(projectID)",
        identifier: todoIdentifier,
        client: RealtimeClient(url: realtimeURL),
        loadQuery: { try await api.sealTodoQuery(projectID: projectID) },
        ownedRows: { FetchDescriptor(predicate: #Predicate<Todo> { $0.projectID == projectID }) },
        decodeRow: decodeTodoResult,
        onUpdate: { context in
            if let txid = try await api.updateTodos(context.mutations).txid {
                return .committed(txid: txid)
            }
            return .unchanged
        }
    )
)
await todos.start()
```

`decodeTodoResult` maps the query's column metadata and cells into a `CollectionRow` containing the stable model ID. Return `.committed(txid:)` with the decimal PostgreSQL transaction ID after a write commits. Return `.unchanged` when your backend accepts the request and changes no rows. The collection clears that optimistic mutation and restores saved authoritative state. Use `transaction.wait()` to wait for the result to be saved. If a local confirmation save fails after the server response is recorded, the collection retries that save using the saved evidence.

The client calls `loadQuery` before a capability expires, even while the collection is healthy. Have your authenticated endpoint return a fresh seal for the same SQL and parameters. A successful renewal keeps the same subscription and SwiftData rows. Validate HTTP status before decoding and throw `NeonRealtimeSubscriptionError.sealHTTPStatus(response.statusCode)` for unsuccessful responses. Until the first load succeeds, the client retries only 408, 429, 5xx, and connection errors. After that it retries every failed load, so call `stop()` when the user signs out. It honors Neon retry delays. After a disconnect or expired capability, saved rows stay visible until the replacement snapshot is saved.

The collection's `status` follows its connection: `.syncing` while connecting or reconnecting, `.ready` once a snapshot is saved, `.offline` without a network, and `.error` after a failure. If a SwiftData save fails, the collection waits and continues from a fresh snapshot. Other errors, such as a row that cannot be decoded, stop sync until you call `start()` or `refresh()`. Write progress is reported on each `CollectionTransaction`.

Keep the sealed query and local ownership scope aligned. Replacement snapshots remove missing owned rows and preserve staged drafts. A reset keeps the saved result visible until the replacement is ready. SwiftData queries provide local sort order.

Version 0.6.0 requires an endpoint that serves Neon Realtime protocol v4, with no fallback to earlier versions. See [Upgrading to 0.3](https://github.com/casvandergun/neon-realtime-swift#upgrading-to-03) for a way to check yours. When Neon refreshes part of the result, the last saved rows stay visible until the refresh is complete. The refreshed rows are then saved together, and the writes they cover are confirmed in the same save.

## Electric-Backed Collection

```swift
import ElectricSwiftDataCollection
import SwiftDataCollection
import SwiftData

let store = SwiftDataCollectionStore(modelContainer: container)

let todoIdentifier = CollectionModelIdentifier<Todo, String>.string(
    get: \.id,
    fetchDescriptor: { id in
        FetchDescriptor(predicate: #Predicate<Todo> { $0.id == id })
    }
)

let todos = try await store.collection(
    Todo.self,
    options: electricCollectionOptions(
        identifier: todoIdentifier,
        shapeURL: URL(string: "http://localhost:3000/v1/shape")!,
        table: "todos",
        where: "project_id = 'abc'",
        onUpdate: { context in
            var txids = Set<Int64>()
            for mutation in context.mutations {
                let response = try await api.todos.update(
                    id: mutation.key,
                    changes: mutation.changes
                )
                txids.insert(response.txid)
            }
            return .txids(txids)
        }
    )
)

await todos.start()

let tx = try await todos.transaction { transaction in
    try transaction.insert {
        Todo(id: "todo_01HT...", projectID: "abc", title: "Optimistic title")
    }
    try transaction.update("todo_01HT...") { todo in
        todo.title = "Updated optimistically"
    }
}

try await tx.awaitCompletion()
```

Electric handlers return Electric-specific confirmation:

- `.immediate` when the write is already authoritative.
- `.txid(txid)` when one backend txid must be observed.
- `.txids(txids)` when multiple txids must be observed.

Core handlers stay sync-agnostic and complete by returning or throwing. Txids do not appear in the core public API.

When a txid is not available, the Electric adapter also exposes `ElectricCollectionSyncUtilities.awaitMatch(...)` for waiting on a matching Electric message after its batch has been applied to SwiftData.

## Durable Staged Inserts

Use a staged insert when a row must exist durably in SwiftData before the application decides whether this client should publish it. A `.stagedCreate` row has no outbound mutation and has not yet been confirmed by the collection's synchronization adapter.

```text
                         adapter insert/update
                   ┌─────────────────────────────┐
                   │                             ▼
absent ──stage──▶ stagedCreate ──publish──▶ pendingCreate ──sync──▶ synced
                     │
                     └──discard─────────────────────────────▶ absent
```

```swift
let outcome = try await moments.stageInsert {
    Moment(id: proposedID, eventID: eventID, startedAt: startedAt)
}

try await moments.updateStaged(proposedID) { moment in
    moment.endedAt = endedAt
}

// If this client becomes responsible for the server write:
let transaction = try await moments.publishStagedInsert(
    proposedID,
    metadata: ["coordinationAttempt": .string(attemptID)]
)

// Or, after application-owned relationship rebinding:
try await moments.discardStagedInsert(proposedID)
```

Staging is idempotent. It returns `.inserted`, `.alreadyStaged`, or `.alreadySynced` and never replaces an existing row. Use `updateStaged` for intentional local changes. Publishing snapshots the staged row's latest values into the normal transaction-first durable outbox without inserting a second SwiftData model.

Only adapter observation, publication, or explicit discard leaves `.stagedCreate`. Timeouts never publish staged work automatically. Adapter deletes, missing Fetch snapshot rows, and Electric `must-refetch` cleanup preserve staged rows.

Managed adapter application and collection writes are serialized across the store. The relevant race outcomes are:

- `.alreadySynced` from `stageInsert` means adapter application won.
- `invalidStagedTransition(..., .synced)` from publication means adapter resolution won; continue with the synchronized row.
- The same error from discard means a normal collection delete is required if removal is still intended.
- A discarded row may be recreated by a later authoritative adapter insert.

Relationship rebinding and referential-integrity decisions remain application-owned. Phase one intentionally has no general authoritative-write API; WebSocket or API responses may decide which key the application stages, but only the synchronization adapter marks that row synchronized.

SwiftData does not support `CollectionSyncState` enum constants in predicates on the package's supported toolchain. To discover unresolved staged rows, fetch the appropriately scoped models and filter them:

```swift
let stagedMoments = try context.fetch(FetchDescriptor<Moment>())
    .filter { $0.collectionSyncState == .stagedCreate }
```

Concurrent use of `ElectricSwiftDataRowApplier` and a managed collection over the same model type is unsupported. The standalone applier preserves staged rows, but it does not participate in the managed collection's write gate.

## Dispatch Order And When A Write Returns

A store dispatches every collection's transactions through one durable FIFO
lane, ordered by a store-wide sequence number. A child's mutation therefore
cannot reach the server before the parent recorded before it, across
collections and across relaunches. The lane advances when a handler returns, not
when the adapter reads the write back, so later work is not held behind sync
latency.

A mutation returns once it is durably queued and holding its place in the
order. When a caller needs the final outcome, it awaits the transaction:

```swift
let transaction = try await recordings.insert { Recording(...) }
// Durable, ordered, and replayed across relaunches from here on.

try await transaction.wait()
// Authoritatively complete, or thrown if permanently refused.
```

`wait()` means the outcome. A retryable failure is not one, so it keeps waiting
across retries, reconnects and replays; `transaction.status` reports `.retrying`
in the meantime if you want progress. Cancelling the waiting task stops the
wait, never the mutation.

Use `flush()` when you need the store drained without caring about one
particular transaction, such as at shutdown or in tests.

A parked conflict, an offline collection, a collection the application has not
created yet, and a transaction persisted mid-flight all hold the lane rather
than letting later work overtake them. One slow or retrying transaction
therefore delays every later transaction in the store; that is the cost of the
ordering guarantee.

## Offline and Retry Behavior

`SwiftDataCollectionStore` is network-aware by default on Apple platforms through `NWPathMonitor`. Local mutations are still accepted while offline: they are applied optimistically to SwiftData and persisted to the durable outbox, but outbound mutation handlers are not invoked until connectivity returns.

When the monitor reports online again, failed transactions are made eligible immediately and the outbox drain resumes. Connectivity is only a scheduling signal; backend or validation failures from mutation handlers still determine whether a transaction retries or stops.

Handlers are at-least-once: a transaction can be replayed after process restart, reconnect, or retry. Use stable transaction IDs or idempotency keys with your backend when a mutation endpoint is not naturally idempotent.

Throw `CollectionNonRetriableError` from a handler for permanent application failures such as validation, authorization, or unrecoverable conflict errors. The transaction and mutations stop retrying, and retryable failures show `.error`.

A permanent refusal carries a `CollectionConflictDisposition` saying what should happen to the intent already written into SwiftData:

```swift
// The server judged the intent and refused it. The client lost, so abandon the
// intent and repair the row. This is the default.
throw CollectionNonRetriableError("duplicate slug")

// Permanently failed, but the content is valid and should survive.
throw CollectionNonRetriableError("token expired", disposition: .quarantine)
```

Choose deliberately. Mapping every 4xx to the default is the common mistake: an
expired token, a bad deploy answering 400, and a client serialization bug all
describe content a person still wants. Reach for `.quarantine` whenever the
refusal says more about the request than about the intent.

`.discard` runs the same atomic repair as an explicit `discard(_:)`, so it never
reverts a row whose authoritative baseline was never observed -- that group
parks exactly as `.quarantine` would, and the affected row shows `.conflicted`.

Because discard removes work nobody asked to remove, each one is reported:

```swift
for await discarded in await todos.discardedConflicts {
    // Tell someone their edit did not survive.
    notify(discarded)
}
```

`conflictUpdates` carries only intent that is still parked, so a discarded group
never appears there.

## Inspecting And Discarding Conflicts

Conflicts are durable dispatch groups. A single transaction forms its own group;
compatible never-submitted transactions may be compacted into one request and
then share a conflict ID. A parked conflict blocks later dispatch on its keys;
unrelated keys continue, in this collection and in every other collection the
store schedules.

```swift
let conflicts = try await todos.conflicts()
for conflict in conflicts where conflict.repairReadiness == .ready {
    // Call this after the application decides to abandon the local intent.
    try await todos.discard(conflict.id)
}

let updates = await todos.conflictUpdates
for try await snapshot in updates {
    // Display diagnostics; continue reading actual Todo rows with @Query.
    showConflicts(snapshot)
}
```

Each subscription begins with the current snapshot. Entries associate a key and
operation with local changes and baseline evidence. Unknown evidence makes
discard unavailable until authoritative data establishes a safe baseline.
Conflicts remain inspectable even when the server deleted the affected row.

Discard atomically removes a group's intent, rebuilds the affected SwiftData rows,
and repairs never-submitted successor representations. It does not undo writes
already accepted by the backend. Transaction waiters that failed remain failed.

Handlers may read `modified`, but its unchanged fields can be rebuilt before
first submission after an earlier intent is discarded. Submitted request bodies
and compacted group membership remain stable across automatic retries. Use
`context.transaction.id` as the backend idempotency key.

Immediate completion accepts the submitted representation without observing a
server-transformed row. For generated or normalized server values, use Electric
txid confirmation or the Fetch adapter's authoritative refresh. An update over
authoritative absence is not implicitly an insert.

## Upgrading To v0.4.0

No source or schema migration. The store's `willSave` parameter and `close()`
are additions. One behaviour change: shape-only subscriptions created through
`SwiftDataCollectionStore.shape(...)` now apply inside the store's write gate,
so their batches serialize with collection commits.

## Upgrading To v0.3.0

Delete any `CollectionDispatchWait` argument: every write now returns once it is
durably queued, and callers that need the outcome await
`CollectionTransaction.wait()`. Rename `.durablyQueued` to `.queued` where you
switch on `CollectionTransactionStatus`. The runtime adds the private
`CollectionStoreMetadata` model: schemas built with
`SwiftDataCollectionSchema.models(including:)` include it, and a versioned
application schema needs a new version that does.

## Upgrading To v0.2.0

This release requires an explicit source and schema migration. Replace
`.syncError` with `.error`, and `.awaitingSync` with `.awaiting`; the persisted
raw values change to `error` and `awaiting` respectively.
Register metadata through `SwiftDataCollectionSchema.models(including:)`.
Transparent migration of older dirty outboxes is not supported: older stores may
lack both authoritative bases and compacted request membership.

Applications own the transition. Drain or export pending/staged local work before
replacing a store, or implement an application-specific migration. Never discard
unsent user work as an incidental schema upgrade. The package does not delete or
reset an existing store automatically.

## Model Requirements

Collection-backed SwiftData models conform to `SwiftDataCollectionModel` and carry only minimal sync metadata:

```swift
import SwiftDataCollection
import SwiftData

@Model
final class Todo: SwiftDataCollectionModel {
    var collectionSyncState: CollectionSyncState
    var collectionPendingMutationCount: Int
    var id: UUID
    var projectID: UUID
    var title: String
    var completedAt: Date?

    init(
        collectionSyncState: CollectionSyncState = .synced,
        collectionPendingMutationCount: Int = 0,
        id: UUID,
        projectID: UUID,
        title: String,
        completedAt: Date? = nil
    ) {
        self.collectionSyncState = collectionSyncState
        self.collectionPendingMutationCount = collectionPendingMutationCount
        self.id = id
        self.projectID = projectID
        self.title = title
        self.completedAt = completedAt
    }

    convenience init(collectionRow: CollectionRow, decoder: CollectionRowDecoder) throws {
        let value = try decoder.decode(TodoValue.self, from: collectionRow)
        self.init(
            id: value.id,
            projectID: value.projectID,
            title: value.title,
            completedAt: value.completedAt
        )
    }

    func apply(collectionRow: CollectionRow, decoder: CollectionRowDecoder) throws {
        let value = try decoder.decode(TodoValue.self, from: collectionRow)
        id = value.id
        projectID = value.projectID
        title = value.title
        completedAt = value.completedAt
    }

    func collectionRow() throws -> CollectionRow {
        [
            "id": .uuid(id),
            "projectID": .uuid(projectID),
            "title": .string(title),
            "completedAt": .date(completedAt),
        ]
    }
}

private struct TodoValue: Decodable {
    let id: UUID
    let projectID: UUID
    let title: String
    let completedAt: Date?
}
```

The model’s primary sync identifier must be stable, globally unique, and immutable. Collections declare that identifier with `CollectionModelIdentifier`; they do not require a second stored sync key.

`ElectricRow` is the transport representation, `ElectricSchema` is database/transport metadata, and `CollectionRow` is the normalized app-side row. Use `CollectionSchema` when the collection should explicitly parse incoming Electric fields into SwiftData-native values:

```swift
electricCollectionOptions(
    identifier: todoIdentifier,
    shapeURL: shapeURL,
    table: "todos",
    collectionSchema: CollectionSchema([
        "id": .uuid,
        "projectID": .uuid,
        "completedAt": .date,
    ])
)
```

When Electric rows are translated into `CollectionRow`, `CollectionSchema` wins first, then Electric/Postgres schema inference is used as a fallback. Postgres `uuid` columns normalize into `.uuid(UUID)` values and temporal columns normalize into `.date(Date)` values.

## Release Confidence

The current confidence bar is restart-grade SwiftData persistence coverage plus adapter/protocol contract tests:

- replay, retry, pending-state rebuild, atomic rollback, and deferred delete recovery
- Electric sparse row materialization and `must-refetch` behavior
- txid-backed authoritative completion
- managed shape/collection conflict enforcement

Run the suite with:

```sh
swift test
```

### Closing a session's store

Call `await store.close()` before replacing a session-owned store. It removes
foreground and connectivity observers, cancels retry scheduling, drains an
already executing mutation handler, and stops registered collections and shapes.
Pending outbox work and SwiftData rows stay on disk; local transaction waits end
with cancellation. Retire the old handles and create a new store for the next
session. Closing is terminal and idempotent; `flush()` afterward does no work and
new registrations throw `SwiftDataCollectionStoreError.closed`.
