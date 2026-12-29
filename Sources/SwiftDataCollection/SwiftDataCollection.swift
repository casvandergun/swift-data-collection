import Foundation
import SwiftData

package enum CollectionMutationCompletion: Sendable, Hashable, Codable {
    case immediate
    case unchanged
    case awaitTokens(Set<String>)
    case refresh
}

public struct CollectionMutation: Sendable, Hashable, Codable {
    public let operation: CollectionMutationOperation
    public let key: String
    public let original: CollectionRow?
    public let modified: CollectionRow?
    public let changes: CollectionRow
    public let metadata: [String: CollectionValue]

    public init(
        operation: CollectionMutationOperation,
        key: String,
        original: CollectionRow? = nil,
        modified: CollectionRow? = nil,
        changes: CollectionRow = [:],
        metadata: [String: CollectionValue] = [:]
    ) {
        self.operation = operation
        self.key = key
        self.original = original
        self.modified = modified
        self.changes = changes
        self.metadata = metadata
    }
}

public struct CollectionMutationContext<Model: SwiftDataCollectionModel, ID: Hashable & Sendable>: Sendable {
    public let transaction: CollectionTransaction
    public let mutations: [CollectionMutation]

    public init(
        transaction: CollectionTransaction,
        mutations: [CollectionMutation]
    ) {
        self.transaction = transaction
        self.mutations = mutations
    }
}

public typealias CollectionMutationHandler<
    Model: SwiftDataCollectionModel,
    ID: Hashable & Sendable
> = @Sendable (CollectionMutationContext<Model, ID>) async throws -> Void

public struct CollectionBatchApplySummary: Sendable, Hashable {
    public let collectionIdentifier: String
    public let sourceIdentifier: String
    public let insertedCount: Int
    public let updatedCount: Int
    public let deletedCount: Int
    public let observedTXIDs: [Int64]

    public init(
        collectionIdentifier: String,
        sourceIdentifier: String,
        insertedCount: Int,
        updatedCount: Int,
        deletedCount: Int,
        observedTXIDs: [Int64] = []
    ) {
        self.collectionIdentifier = collectionIdentifier
        self.sourceIdentifier = sourceIdentifier
        self.insertedCount = insertedCount
        self.updatedCount = updatedCount
        self.deletedCount = deletedCount
        self.observedTXIDs = Array(Set(observedTXIDs)).sorted()
    }
}

public typealias CollectionApplyHandler =
    @Sendable (_ context: ModelContext, _ summary: CollectionBatchApplySummary) throws -> Void

/// Runs immediately before every save a `SwiftDataCollectionStore` makes:
/// local mutations, rollbacks, discards, staged publication, adapter batches,
/// and txid confirmation.
///
/// It is called in the writing context, on that write's isolation, inside the
/// store's write gate. Models it changes in `context` are part of the same
/// save, so derived local state (for example SwiftData relationships rebuilt
/// from foreign-key columns) commits atomically with the rows it describes.
/// `context.insertedModelsArray`, `changedModelsArray`, and
/// `deletedModelsArray` list exactly what the save will write, with optimistic
/// overlays already applied.
///
/// A throw aborts the write the same way a failed save does. The handler must
/// only use `context`: calling back into collection APIs from here deadlocks on
/// the write gate.
public typealias CollectionWillSaveHandler = @Sendable (_ context: ModelContext) throws -> Void

package typealias CollectionAdapterMutationHandler<
    Model: SwiftDataCollectionModel,
    ID: Hashable & Sendable
> = @Sendable (CollectionMutationContext<Model, ID>) async throws -> CollectionMutationCompletion

public enum CollectionTransactionStatus: Sendable, Hashable, Codable {
    /// Durable locally and holding its place in the store-wide order. Every
    /// mutation reaches at least this point before its call returns.
    case queued
    case sending
    case awaiting
    /// An attempt failed, and the durable outbox will try again.
    ///
    /// Distinct from `failed` because the outcome is not settled: this
    /// transaction may still complete. Treating a retryable error as terminal
    /// reports a failure the outbox is in the middle of recovering from.
    case retrying(String)
    case completed
    case failed(String)
}

public actor CollectionTransaction {
    public let id: UUID
    public let collectionID: String?

    private var isClosed = false
    private var statusStorage: CollectionTransactionStatus = .queued
    private var waiters: [UUID: CheckedContinuation<Void, Error>] = [:]
    private var cancelledWaiters: Set<UUID> = []

    public init(id: UUID = UUID(), collectionID: String? = nil) {
        self.id = id
        self.collectionID = collectionID
    }

    public var status: CollectionTransactionStatus {
        statusStorage
    }

    /// Waits for this mutation's final outcome.
    ///
    /// Returns when the write is authoritatively complete, and throws when it
    /// is permanently refused. A retryable failure is not an outcome: the
    /// outbox is still working, so waiting continues across retries, reconnects
    /// and replays.
    ///
    /// Cancelling the waiting task stops the wait. It does not cancel the
    /// mutation, which is durable and proceeds regardless.
    public func wait() async throws {
        guard !isClosed else { throw CancellationError() }
        switch statusStorage {
        case .completed:
            return
        case .failed(let message):
            throw CollectionTransactionFailure(message: message)
        case .queued, .sending, .awaiting, .retrying:
            let waiterID = UUID()
            try await withTaskCancellationHandler {
                try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
                    // Cancellation can arrive before the continuation is
                    // stored; without this the waiter would never resume.
                    if cancelledWaiters.remove(waiterID) != nil || Task.isCancelled {
                        continuation.resume(throwing: CancellationError())
                        return
                    }
                    waiters[waiterID] = continuation
                }
            } onCancel: {
                Task { await self.cancelWaiter(waiterID) }
            }
        }
    }

    package func close() {
        isClosed = true
        resumeWaiters(throwing: CancellationError())
    }

    private func cancelWaiter(_ waiterID: UUID) {
        guard let continuation = waiters.removeValue(forKey: waiterID) else {
            cancelledWaiters.insert(waiterID)
            return
        }
        continuation.resume(throwing: CancellationError())
    }

    private func resumeWaiters(throwing error: Error?) {
        let continuations = waiters
        waiters.removeAll(keepingCapacity: true)
        cancelledWaiters.removeAll(keepingCapacity: true)
        for continuation in continuations.values {
            if let error {
                continuation.resume(throwing: error)
            } else {
                continuation.resume()
            }
        }
    }

    public func markQueued() {
        statusStorage = .queued
    }

    public func markSending() {
        statusStorage = .sending
    }

    public func markAwaiting() {
        switch statusStorage {
        case .completed, .failed:
            break
        default:
            statusStorage = .awaiting
        }
    }

    /// Records a failed attempt without settling the transaction. Waiters stay
    /// suspended, because the outbox will retry.
    public func markRetrying(_ error: Error) {
        statusStorage = .retrying(String(describing: error))
    }

    public func complete() {
        statusStorage = .completed
        resumeWaiters(throwing: nil)
    }

    public func fail(_ error: Error) {
        statusStorage = .failed(String(describing: error))
        resumeWaiters(throwing: error)
    }
}

public struct CollectionTransactionFailure: Error, Sendable {
    public let message: String

    public init(message: String) {
        self.message = message
    }
}

public enum StagedInsertOutcome: Sendable, Hashable {
    case inserted
    case alreadyStaged
    case alreadySynced
}

package protocol CollectionAdapterRuntime: Actor {
    func start() async
    func stop() async
    func refresh() async
    /// Skips a pending reconnect wait. The network returned or the app came
    /// back to the foreground.
    func retryNow() async
    /// Whether this adapter reports every connection change through
    /// `reportSyncState`. The collection's status then follows the adapter
    /// alone, and outbound writes leave it unchanged.
    nonisolated var reportsSyncState: Bool { get }
}

package extension CollectionAdapterRuntime {
    func retryNow() async {}
    nonisolated var reportsSyncState: Bool { false }
}

/// A cumulative view of the committed transaction tokens covered by this
/// collection's authoritative rows, scoped to one source history.
package typealias CollectionObservation = @Sendable (String) -> Bool

package struct CollectionAdapterContext<
    Model: SwiftDataCollectionModel,
    ID: Hashable & Sendable
>: Sendable {
    package let modelContainer: ModelContainer
    package let collectionID: String
    package let sourceID: String
    package let debugName: String
    package let identifier: CollectionModelIdentifier<Model, ID>
    package let rowDecoder: CollectionRowDecoder
    package let debugLogger: CollectionDebugLogger
    package let tracer: CollectionTracer
    package let writeGate: CollectionWriteGate
    package let willSave: CollectionWillSaveHandler?
    package let onApply: CollectionApplyHandler?
    /// Stage authoritative rows and confirm covered writes in one store save.
    /// Provide immutable evidence covering the rows staged by this call and
    /// earlier successful calls. The closure runs inside the store's write gate.
    package let applyAndConfirm: @Sendable (
        _ observation: @escaping CollectionObservation,
        _ apply: @escaping @Sendable (ModelContext) throws -> Void
    ) async throws -> Void
    package let reportApplied: @Sendable (Set<String>, Date?, String?) async -> Void
    package let reportRefreshCompleted: @Sendable (Date?) async -> Void
    package let reportError: @Sendable (Error) async -> Void
    package var reportSyncState: @Sendable (CollectionLifecycleState) async -> Void = { _ in }
}

public struct CollectionAdapter<
    Model: SwiftDataCollectionModel,
    ID: Hashable & Sendable
>: Sendable {
    public let sourceID: String

    package let makeRuntime: @Sendable (CollectionAdapterContext<Model, ID>) async throws -> any CollectionAdapterRuntime

    package init(
        sourceID: String,
        makeRuntime: @escaping @Sendable (CollectionAdapterContext<Model, ID>) async throws -> any CollectionAdapterRuntime
    ) {
        self.sourceID = sourceID
        self.makeRuntime = makeRuntime
    }
}

/*
 * One collection's model, identity, adapter, and handlers.
 *
 * Every write returns once its transaction is committed to the outbox and
 * holds its place in the store-wide order; reaching the server is the dispatch
 * lane's job. Callers that need the outcome await `CollectionTransaction.wait()`,
 * and tests or shutdown paths drain with `flush()`.
 */
public struct CollectionOptions<
    Model: SwiftDataCollectionModel,
    ID: Hashable & Sendable
>: Sendable {
    public let debugName: String
    public let modelName: String
    public let identifier: CollectionModelIdentifier<Model, ID>
    public let adapter: CollectionAdapter<Model, ID>
    public let onApply: CollectionApplyHandler?
    package let onInsert: CollectionAdapterMutationHandler<Model, ID>?
    package let onUpdate: CollectionAdapterMutationHandler<Model, ID>?
    package let onDelete: CollectionAdapterMutationHandler<Model, ID>?

    public init(
        debugName: String,
        identifier: CollectionModelIdentifier<Model, ID>,
        modelName: String = String(reflecting: Model.self),
        adapter: CollectionAdapter<Model, ID>,
        onApply: CollectionApplyHandler? = nil,
        onInsert: CollectionMutationHandler<Model, ID>? = nil,
        onUpdate: CollectionMutationHandler<Model, ID>? = nil,
        onDelete: CollectionMutationHandler<Model, ID>? = nil
    ) {
        self.init(
            debugName: debugName,
            identifier: identifier,
            modelName: modelName,
            adapter: adapter,
            onApply: onApply,
            onInsert: onInsert.map { handler in
                { @Sendable context in
                    try await handler(context)
                    return .immediate
                }
            },
            onUpdate: onUpdate.map { handler in
                { @Sendable context in
                    try await handler(context)
                    return .immediate
                }
            },
            onDelete: onDelete.map { handler in
                { @Sendable context in
                    try await handler(context)
                    return .immediate
                }
            }
        )
    }

    package init(
        debugName: String,
        identifier: CollectionModelIdentifier<Model, ID>,
        modelName: String = String(reflecting: Model.self),
        adapter: CollectionAdapter<Model, ID>,
        onApply: CollectionApplyHandler? = nil,
        onInsert: CollectionAdapterMutationHandler<Model, ID>? = nil,
        onUpdate: CollectionAdapterMutationHandler<Model, ID>? = nil,
        onDelete: CollectionAdapterMutationHandler<Model, ID>? = nil
    ) {
        self.debugName = debugName
        self.modelName = modelName
        self.identifier = identifier
        self.adapter = adapter
        self.onApply = onApply
        self.onInsert = onInsert
        self.onUpdate = onUpdate
        self.onDelete = onDelete
    }
}

public struct SwiftDataCollection<Model: SwiftDataCollectionModel, ID: Hashable & Sendable>: Sendable {
    private let startClosure: @Sendable () async -> Void
    private let stopClosure: @Sendable () async -> Void
    private let refreshClosure: @Sendable () async -> Void
    private let flushClosure: @Sendable () async -> Void
    private let statusClosure: @Sendable () async -> CollectionLifecycleState
    private let transactionClosure: @Sendable (@escaping @Sendable (CollectionTransactionBuilder<Model, ID>) throws -> Void) async throws -> CollectionTransaction
    private let insertClosure: @Sendable (@escaping @Sendable () throws -> Model, [String: CollectionValue]) async throws -> CollectionTransaction
    private let updateClosure: @Sendable (ID, [String: CollectionValue], @escaping @Sendable (Model) throws -> Void) async throws -> CollectionTransaction
    private let deleteClosure: @Sendable (ID, [String: CollectionValue]) async throws -> CollectionTransaction
    private let stageInsertClosure: @Sendable (@escaping @Sendable () throws -> Model) async throws -> StagedInsertOutcome
    private let updateStagedClosure: @Sendable (ID, @escaping @Sendable (Model) throws -> Void) async throws -> Void
    private let publishStagedInsertClosure: @Sendable (ID, [String: CollectionValue]) async throws -> CollectionTransaction
    private let discardStagedInsertClosure: @Sendable (ID) async throws -> Void
    private let conflictsClosure: @Sendable () async throws -> [CollectionConflict]
    private let conflictUpdatesClosure: @Sendable () async -> AsyncThrowingStream<[CollectionConflict], any Error>
    private let discardConflictClosure: @Sendable (UUID) async throws -> Void
    private let discardedConflictsClosure: @Sendable () async -> AsyncStream<CollectionConflict>

    public let sourceID: String
    public let debugName: String

    init(
        coordinator: CollectionCoordinator<Model, ID>,
        sourceID: String,
        debugName: String
    ) {
        self.startClosure = { await coordinator.start() }
        self.stopClosure = { await coordinator.stop() }
        self.refreshClosure = { await coordinator.refresh() }
        self.flushClosure = { await coordinator.flush() }
        self.statusClosure = { await coordinator.status() }
        self.transactionClosure = { body in try await coordinator.transaction(body) }
        self.insertClosure = { build, metadata in try await coordinator.insert(build, metadata: metadata) }
        self.updateClosure = { key, metadata, mutate in
            try await coordinator.update(key, metadata: metadata, mutate)
        }
        self.deleteClosure = { key, metadata in
            try await coordinator.delete(key, metadata: metadata)
        }
        self.stageInsertClosure = { build in try await coordinator.stageInsert(build) }
        self.updateStagedClosure = { key, mutate in try await coordinator.updateStaged(key, mutate) }
        self.publishStagedInsertClosure = { key, metadata in
            try await coordinator.publishStagedInsert(key, metadata: metadata)
        }
        self.discardStagedInsertClosure = { key in try await coordinator.discardStagedInsert(key) }
        self.conflictsClosure = { try await coordinator.conflicts() }
        self.conflictUpdatesClosure = { await coordinator.conflictUpdates() }
        self.discardConflictClosure = { conflictID in try await coordinator.discard(conflictID) }
        self.discardedConflictsClosure = { await coordinator.discardedConflicts() }
        self.sourceID = sourceID
        self.debugName = debugName
    }

    public func start() async {
        await startClosure()
    }

    public func stop() async {
        await stopClosure()
    }

    public func refresh() async {
        await refreshClosure()
    }

    /// Drains any transactions waiting to be dispatched and returns once the
    /// drain settles.
    ///
    /// Writes return as soon as they are durably queued, so this is how a
    /// caller that must observe outbound dispatch -- a test, or a shutdown
    /// path -- waits for it. Awaiting a single transaction's round trip is
    /// `CollectionTransaction.wait()`.
    public func flush() async {
        await flushClosure()
    }

    public var status: CollectionLifecycleState {
        get async { await statusClosure() }
    }

    public func transaction(
        _ body: @escaping @Sendable (CollectionTransactionBuilder<Model, ID>) throws -> Void
    ) async throws -> CollectionTransaction {
        try await transactionClosure(body)
    }

    public func insert(
        _ build: @escaping @Sendable () throws -> Model,
        metadata: [String: CollectionValue] = [:]
    ) async throws -> CollectionTransaction {
        try await insertClosure(build, metadata)
    }

    public func update(
        _ key: ID,
        metadata: [String: CollectionValue] = [:],
        _ mutate: @escaping @Sendable (Model) throws -> Void
    ) async throws -> CollectionTransaction {
        try await updateClosure(key, metadata, mutate)
    }

    public func delete(
        _ key: ID,
        metadata: [String: CollectionValue] = [:]
    ) async throws -> CollectionTransaction {
        try await deleteClosure(key, metadata)
    }

    public func stageInsert(
        _ build: @escaping @Sendable () throws -> Model
    ) async throws -> StagedInsertOutcome {
        try await stageInsertClosure(build)
    }

    public func updateStaged(
        _ key: ID,
        _ mutate: @escaping @Sendable (Model) throws -> Void
    ) async throws {
        try await updateStagedClosure(key, mutate)
    }

    public func publishStagedInsert(
        _ key: ID,
        metadata: [String: CollectionValue] = [:]
    ) async throws -> CollectionTransaction {
        try await publishStagedInsertClosure(key, metadata)
    }

    public func discardStagedInsert(_ key: ID) async throws {
        try await discardStagedInsertClosure(key)
    }

    /// Returns the currently parked permanent-failure groups for this collection.
    public func conflicts() async throws -> [CollectionConflict] {
        try await conflictsClosure()
    }

    /// Complete conflict snapshots, beginning with the current committed state.
    /// Each access creates an independent newest-value-buffered subscription.
    public var conflictUpdates: AsyncThrowingStream<[CollectionConflict], any Error> {
        get async { await conflictUpdatesClosure() }
    }

    /// Abandons all local intent in a conflicted dispatch group and rebuilds the
    /// visible rows from retained authoritative evidence plus surviving intent.
    public func discard(_ conflictID: UUID) async throws {
        try await discardConflictClosure(conflictID)
    }

    /// Groups that `CollectionConflictDisposition.discard` abandoned automatically,
    /// each delivered once with the diagnostic snapshot captured before repair.
    ///
    /// Subscribe when the application needs to tell someone that their work was
    /// dropped; `conflictUpdates` reports only intent that is still parked.
    public var discardedConflicts: AsyncStream<CollectionConflict> {
        get async { await discardedConflictsClosure() }
    }
}
