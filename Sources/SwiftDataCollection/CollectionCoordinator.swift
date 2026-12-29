import Foundation
import SwiftData

package protocol CollectionRuntime: Actor {
    func flush() async
    func close() async
    func setConnectivityState(_ state: CollectionConnectivityState) async
    func retryConnection() async
    func reportAdapterApplied(
        sourceID: String,
        observedTokens: Set<String>,
        lastSyncedAt: Date?,
        offset: String?
    ) async
    /// Dispatches exactly one transaction on behalf of the store-wide lane.
    ///
    /// Collections no longer schedule their own outbound work: ordering is a
    /// store-level invariant, and a collection that drained itself could
    /// overtake an earlier transaction in another collection.
    func laneDispatch(transactionID: UUID) async -> CollectionDispatchOutcome
    /// Recovers a `sending` group this collection is no longer dispatching.
    func reclaimAbandonedDispatch(transactionID: UUID) async -> CollectionReclaimOutcome
}

actor CollectionCoordinator<
    Model: SwiftDataCollectionModel,
    ID: Hashable & Sendable
>: CollectionRuntime {
    private let collectionID: String
    private let configuration: CollectionOptions<Model, ID>
    private let sourceID: String
    private let adapterRuntime: any CollectionAdapterRuntime
    private let modelContainer: ModelContainer
    private let rowDecoder: CollectionRowDecoder
    private let debugLogger: CollectionDebugLogger
    private let tracer: CollectionTracer
    private let writeGate: CollectionWriteGate
    private let queue: CollectionMutationQueue
    private let reconciler: CollectionMutationReconciler
    private let retryPolicy: any PendingMutationRetryDelaying
    private let commitSave: CollectionCommitSaver
    private let willSave: CollectionWillSaveHandler?
    private let dispatchLane: CollectionDispatchLane

    private var bootstrapCompleted = false
    private var lifecycleState: CollectionLifecycleState = .idle
    /// The adapter's own state, or nil for an adapter that does not report it.
    private var syncState: CollectionLifecycleState?
    private var liveTransactions: [UUID: CollectionTransaction] = [:]
    private var awaitedTransactionIDsByToken: [String: Set<UUID>] = [:]
    private var remainingTokensByTransactionID: [UUID: Set<String>] = [:]
    private var savedObservation: CollectionObservation?
    private var confirmationRetryIDs: Set<UUID> = []
    private var confirmationRetryTask: Task<Void, Never>?
    private var isClosed = false
    private var awaitingRefreshTransactionIDs: Set<UUID> = []
    private var connectivityState: CollectionConnectivityState
    private var inFlightDispatchIDs: Set<UUID> = []
    private var abandonedDispatchIDs: Set<UUID> = []
    private var debugEvents: [String] = []
    private var conflictContinuations: [
        UUID: AsyncThrowingStream<[CollectionConflict], any Error>.Continuation
    ] = [:]
    private var discardedConflictContinuations: [
        UUID: AsyncStream<CollectionConflict>.Continuation
    ] = [:]

    init(
        collectionID: String,
        configuration: CollectionOptions<Model, ID>,
        sourceID: String,
        adapterRuntime: any CollectionAdapterRuntime,
        modelContainer: ModelContainer,
        rowDecoder: CollectionRowDecoder,
        debugLogger: CollectionDebugLogger,
        tracer: CollectionTracer,
        writeGate: CollectionWriteGate = CollectionWriteGate(),
        commitSave: @escaping CollectionCommitSaver = { try $0.save() },
        willSave: CollectionWillSaveHandler? = nil,
        retryPolicy: any PendingMutationRetryDelaying = CollectionRetryPolicy(),
        dispatchLane: CollectionDispatchLane,
        connectivityState: CollectionConnectivityState = .online
    ) {
        self.collectionID = collectionID
        self.configuration = configuration
        self.sourceID = sourceID
        self.adapterRuntime = adapterRuntime
        self.syncState = adapterRuntime.reportsSyncState ? .idle : nil
        self.modelContainer = modelContainer
        self.rowDecoder = rowDecoder
        self.debugLogger = debugLogger
        self.tracer = tracer
        self.writeGate = writeGate
        self.queue = CollectionMutationQueue(modelContainer: modelContainer)
        self.reconciler = CollectionMutationReconciler(modelContainer: modelContainer, willSave: willSave)
        // `commitSave` stays the injectable atomic-commit seam; the store's
        // will-save hook runs first, so its changes join the same commit.
        self.commitSave = { context in
            try willSave?(context)
            try commitSave(context)
        }
        self.willSave = willSave
        self.retryPolicy = retryPolicy
        self.dispatchLane = dispatchLane
        self.connectivityState = connectivityState
    }

    deinit {
        confirmationRetryTask?.cancel()
    }

    func bootstrapIfNeeded() async {
        guard bootstrapCompleted == false else { return }
        bootstrapCompleted = true
        await transitionLifecycle(to: .bootstrapping, reason: "bootstrap started", errorMessage: nil)

        let pendingTransactions = queue.fetchAllPendingTransactions(collectionID: collectionID)
        trace(
            .bootstrapStarted,
            pendingMutationCount: queue.fetchAllPendingMutations(collectionID: collectionID).count,
            message: "bootstrapping collection with persisted outbox",
            metadata: [
                "transactionCount": String(pendingTransactions.count),
                "transactions": pendingTransactions.map(transactionDebugSummary).joined(separator: " | "),
            ]
        )
        debug("bootstrapping collection with \(pendingTransactions.count) persisted transactions")

        var awaitingUnchangedIDs = Set<UUID>()
        for transaction in pendingTransactions {
            if transaction.status == .sending {
                trace(
                    .replayScheduled,
                    transactionID: transaction.id,
                    sequenceNumber: transaction.sequenceNumber,
                    attemptCount: transaction.attemptCount,
                    message: "reset persisted sending transaction for replay",
                    metadata: transactionTraceMetadata(transaction)
                )
                transaction.status = .pending
            }
            if transaction.status == .awaiting,
               let completion: CollectionMutationCompletion = transaction.completion() {
                switch completion {
                case .awaitTokens(let tokens):
                    register(transactionID: transaction.id, awaiting: tokens)
                    trace(
                        .awaitedTokensRegistered,
                        transactionID: transaction.id,
                        sequenceNumber: transaction.sequenceNumber,
                        attemptCount: transaction.attemptCount,
                        awaitedTokens: tokens.map(tokenString).sorted(),
                        message: "re-registered awaited observation tokens during bootstrap",
                        metadata: transactionTraceMetadata(transaction)
                    )
                case .refresh:
                    awaitingRefreshTransactionIDs.insert(transaction.id)
                    trace(
                        .awaitedTokensRegistered,
                        transactionID: transaction.id,
                        sequenceNumber: transaction.sequenceNumber,
                        attemptCount: transaction.attemptCount,
                        message: "re-registered refresh completion during bootstrap",
                        metadata: transactionTraceMetadata(transaction)
                    )
                case .unchanged:
                    awaitingUnchangedIDs.insert(transaction.id)
                case .immediate:
                    // Immediate completion is already represented by resolved
                    // mutation records. Keep bootstrap's cached context as the
                    // sole writer here; resolving through a second context and
                    // then saving this stale queue context could resurrect the
                    // awaiting state after a restart.
                    transaction.status = .resolved
                    for mutation in queue.fetchPendingMutations(transactionID: transaction.id) {
                        mutation.status = .resolved
                        mutation.errorMessage = nil
                    }
                }
            }
        }

        try? saveQueueContext()
        invalidateQueueContext()
        refreshPendingModelStates()
        if !awaitingUnchangedIDs.isEmpty {
            await confirmFromSavedEvidence(transactionIDs: awaitingUnchangedIDs)
        }

        let replayableTransactionIDs = pendingTransactions
            .filter { $0.status == .pending || $0.status == .failed }
            .map(\.id)
        if replayableTransactionIDs.isEmpty == false {
            trace(
                .replayStarted,
                message: "replaying persisted transactions through the store dispatch lane",
                metadata: [
                    "transactionIDs": replayableTransactionIDs.map(\.uuidString).joined(separator: ","),
                ]
            )
        }
        await drainDispatchIfNeeded()
        trace(
            .bootstrapCompleted,
            pendingMutationCount: queue.fetchAllPendingMutations(collectionID: collectionID).count,
            message: "completed collection bootstrap"
        )
        await transitionLifecycle(to: .idle, reason: "bootstrap completed", errorMessage: nil)
    }

    func start() async {
        await bootstrapIfNeeded()
        if syncState == nil {
            await transitionLifecycle(to: .syncing, reason: "collection start requested", errorMessage: nil)
        }
        await adapterRuntime.start()
        await drainDispatchIfNeeded()
    }

    func stop() async {
        await adapterRuntime.stop()
        if syncState != nil { syncState = .idle }
        await transitionLifecycle(to: .idle, reason: "collection stop requested", errorMessage: nil)
    }

    func close() async {
        isClosed = true
        confirmationRetryTask?.cancel()
        confirmationRetryIDs.removeAll()
        await stop()
        for transaction in liveTransactions.values { await transaction.close() }
        liveTransactions.removeAll()
        for continuation in conflictContinuations.values { continuation.finish(throwing: CancellationError()) }
        conflictContinuations.removeAll()
        for continuation in discardedConflictContinuations.values { continuation.finish() }
        discardedConflictContinuations.removeAll()
    }

    func refresh() async {
        await bootstrapIfNeeded()
        if syncState == nil {
            await transitionLifecycle(to: .syncing, reason: "collection refresh requested", errorMessage: nil)
        }
        await adapterRuntime.refresh()
        await drainDispatchIfNeeded()
    }

    func status() -> CollectionLifecycleState {
        lifecycleState
    }

    func flush() async {
        await bootstrapIfNeeded()
        await drainDispatchIfNeeded()
    }

    func conflicts() async throws -> [CollectionConflict] {
        await bootstrapIfNeeded()
        return try conflictSnapshot()
    }

    func conflictUpdates() async -> AsyncThrowingStream<[CollectionConflict], any Error> {
        await bootstrapIfNeeded()
        let subscriptionID = UUID()
        let pair = AsyncThrowingStream<[CollectionConflict], any Error>.makeStream(
            bufferingPolicy: .bufferingNewest(1)
        )
        conflictContinuations[subscriptionID] = pair.continuation
        pair.continuation.onTermination = { [weak self] _ in
            Task { await self?.removeConflictContinuation(subscriptionID) }
        }
        do {
            pair.continuation.yield(try conflictSnapshot())
        } catch {
            conflictContinuations.removeValue(forKey: subscriptionID)
            pair.continuation.finish(throwing: error)
        }
        return pair.stream
    }

    /*
     * Auto-discard is the only path that removes user intent without anyone
     * asking, so it must not be silent. `conflictUpdates` cannot carry it: a
     * discarded group is absent from the parked snapshot by construction, so a
     * subscriber would observe empty-to-empty and have nothing to report.
     */
    func discardedConflicts() async -> AsyncStream<CollectionConflict> {
        await bootstrapIfNeeded()
        let subscriptionID = UUID()
        let pair = AsyncStream<CollectionConflict>.makeStream(bufferingPolicy: .unbounded)
        discardedConflictContinuations[subscriptionID] = pair.continuation
        pair.continuation.onTermination = { [weak self] _ in
            Task { await self?.removeDiscardedConflictContinuation(subscriptionID) }
        }
        return pair.stream
    }

    private func removeDiscardedConflictContinuation(_ id: UUID) {
        discardedConflictContinuations.removeValue(forKey: id)
    }

    private func publishDiscardedConflict(_ conflict: CollectionConflict) {
        for continuation in discardedConflictContinuations.values {
            continuation.yield(conflict)
        }
    }

    func discard(_ conflictID: UUID) async throws {
        await bootstrapIfNeeded()
        try performDiscard(conflictID)
        publishConflictSnapshot()
        await drainDispatchIfNeeded()
    }

    /*
     * The one repair path. Automatic `.discard` and an application's explicit
     * `discard(_:)` must not diverge: both need the same atomicity, the same
     * successor-payload rebuild, and above all the same refusal to revert a row
     * whose authoritative baseline was never observed.
     */
    private func performDiscard(_ conflictID: UUID) throws {
        do {
            try writeGate.withCriticalSection {
                let context = ModelContext(modelContainer)
                let allTransactions = try context.fetch(FetchDescriptor<PendingCollectionTransaction>())
                    .filter { $0.collectionID == collectionID }
                let members = allTransactions
                    .filter { ($0.dispatchGroupID ?? $0.id) == conflictID }
                    .sorted(by: CollectionTransactionOrder.isEarlier)

                guard members.isEmpty == false else {
                    throw CollectionConflictError.notFound(conflictID)
                }
                if members.allSatisfy({ $0.status == .discarded }) {
                    return
                }
                guard members.allSatisfy({ $0.status == .conflicted }) else {
                    throw CollectionConflictError.notConflicted(conflictID)
                }

                guard let leader = members.first(where: { $0.id == conflictID }),
                      leader.submittedMutationsData != nil else {
                    throw CollectionConflictError.unsupportedLegacySubmission(conflictID)
                }

                let memberIDs = Set(members.map(\.id))
                let mutations = try context.fetch(FetchDescriptor<PendingCollectionMutation>())
                    .filter { memberIDs.contains($0.transactionID) }
                let keys = Set(mutations.map(\.targetKey))
                let materializer = makeMaterializer(in: context)
                let unknownKeys = try keys.filter {
                    guard let evidence = try materializer.baselineEvidence(for: $0) else { return true }
                    return evidence == .unknown
                }.sorted()
                guard unknownKeys.isEmpty else {
                    throw CollectionConflictError.requiresAuthoritativeRecovery(
                        conflictID,
                        keys: unknownKeys
                    )
                }

                for transaction in members {
                    transaction.status = .discarded
                    transaction.nextRetryAt = nil
                }
                for mutation in mutations {
                    mutation.status = .discarded
                    mutation.nextRetryAt = nil
                }
                try materializer.rebuildNeverSubmittedSuccessorPayloads(for: keys)
                try materializer.materialize(keys: keys)
                try commitSave(context)
            }
        } catch {
            // The fresh write context is discarded, but the long-lived queue
            // context may have retained objects from before the failed commit.
            // Clear it before the next eligibility scan, otherwise a failed
            // discard can make a successor appear permanently blocked.
            invalidateQueueContext()
            throw error
        }
        invalidateQueueContext()
    }

    func setConnectivityState(_ state: CollectionConnectivityState) async {
        guard connectivityState != state else { return }
        let oldState = connectivityState
        connectivityState = state
        trace(
            .connectivityChanged,
            message: "collection connectivity changed",
            metadata: [
                "from": oldState.rawValue,
                "to": state.rawValue,
                "connectivity": state.rawValue,
            ]
        )

        switch state {
        case .offline:
            await transitionLifecycle(to: .offline, reason: "connectivity changed offline", errorMessage: nil)
        case .online:
            makeFailedTransactionsEligibleForReconnectRetry()
            await transitionLifecycle(
                to: syncState ?? .syncing,
                reason: "connectivity changed online",
                errorMessage: syncErrorMessage
            )
            await adapterRuntime.retryNow()
            trace(
                .dispatchResumedOnline,
                message: "resuming dispatch after connectivity returned",
                metadata: ["connectivity": state.rawValue]
            )
            await drainDispatchIfNeeded()
        }
    }

    func retryConnection() async {
        await adapterRuntime.retryNow()
    }

    func adapterSyncStateChanged(to state: CollectionLifecycleState) async {
        guard !isClosed, syncState != nil else { return }
        syncState = state
        guard connectivityState == .online else { return }
        await transitionLifecycle(to: state, reason: "adapter connection changed", errorMessage: syncErrorMessage)
    }

    private var syncErrorMessage: String? {
        if case .error(let message) = syncState { message } else { nil }
    }

    func reportAdapterApplied(
        sourceID: String,
        observedTokens: Set<String>,
        lastSyncedAt: Date?,
        offset: String?
    ) async {
        guard sourceID == self.sourceID else { return }
        await didApplyFromAdapter(
            observedTokens: observedTokens,
            lastSyncedAt: lastSyncedAt,
            offset: offset
        )
    }

    func insert(
        _ build: @escaping @Sendable () throws -> Model,
        metadata: [String: CollectionValue]
    ) async throws -> CollectionTransaction {
        try await transaction { builder in
            try builder.insert(build, metadata: metadata)
        }
    }

    func update(
        _ key: ID,
        metadata: [String: CollectionValue],
        _ mutate: @escaping @Sendable (Model) throws -> Void
    ) async throws -> CollectionTransaction {
        try await transaction { builder in
            try builder.update(key, metadata: metadata, mutate)
        }
    }

    func delete(
        _ key: ID,
        metadata: [String: CollectionValue]
    ) async throws -> CollectionTransaction {
        try await transaction { builder in
            try builder.delete(key, metadata: metadata)
        }
    }

    func stageInsert(
        _ build: @escaping @Sendable () throws -> Model
    ) async throws -> StagedInsertOutcome {
        await bootstrapIfNeeded()
        let proposed = try build()
        let key = configuration.identifier.key(for: proposed)
        guard key.isEmpty == false else {
            throw CollectionError.missingStableIdentifier
        }

        let outcome = try writeGate.withCriticalSection {
            let context = ModelContext(modelContainer)
            let pending = CollectionMutationReconciler.unresolvedMutations(
                modelName: configuration.modelName,
                targetKey: key,
                in: context
            )
            guard pending.isEmpty else {
                throw CollectionError.stagedOperationHasPendingMutations(key: key, count: pending.count)
            }
            if let existing = try fetchModel(key: key, in: context) {
                switch existing.collectionSyncState {
                case .stagedCreate:
                    return StagedInsertOutcome.alreadyStaged
                case .synced:
                    return StagedInsertOutcome.alreadySynced
                default:
                    throw CollectionError.invalidStagedTransition(
                        key: key,
                        state: existing.collectionSyncState
                    )
                }
            }

            proposed.collectionSyncState = .stagedCreate
            proposed.collectionPendingMutationCount = 0
            context.insert(proposed)
            try commitSave(context)
            return StagedInsertOutcome.inserted
        }

        let previousSyncState: String = switch outcome {
        case .inserted: "absent"
        case .alreadyStaged: String(describing: CollectionSyncState.stagedCreate)
        case .alreadySynced: String(describing: CollectionSyncState.synced)
        }
        let resultingSyncState: String = switch outcome {
        case .inserted, .alreadyStaged: String(describing: CollectionSyncState.stagedCreate)
        case .alreadySynced: String(describing: CollectionSyncState.synced)
        }
        trace(
            outcome == .inserted ? .stagedInsertCreated : .stagedInsertNoOp,
            key: key,
            pendingMutationCount: 0,
            message: outcome == .inserted ? "persisted staged insert" : "staged insert was idempotent",
            metadata: [
                "outcome": String(describing: outcome),
                "previousSyncState": previousSyncState,
                "resultingSyncState": resultingSyncState,
                "raceOutcome": outcome == .alreadySynced ? "adapterWon" : "none",
            ]
        )
        return outcome
    }

    func updateStaged(
        _ key: ID,
        _ mutate: @escaping @Sendable (Model) throws -> Void
    ) async throws {
        await bootstrapIfNeeded()
        let serializedKey = configuration.identifier.serialize(key)
        guard serializedKey.isEmpty == false else {
            throw CollectionError.missingStableIdentifier
        }
        try writeGate.withCriticalSection {
            let context = ModelContext(modelContainer)
            let pending = CollectionMutationReconciler.unresolvedMutations(
                modelName: configuration.modelName,
                targetKey: serializedKey,
                in: context
            )
            guard pending.isEmpty else {
                throw CollectionError.stagedOperationHasPendingMutations(
                    key: serializedKey,
                    count: pending.count
                )
            }
            guard let model = try fetchModel(key: serializedKey, in: context) else {
                throw CollectionError.modelNotFound(serializedKey)
            }
            guard model.collectionSyncState == .stagedCreate else {
                throw CollectionError.invalidStagedTransition(
                    key: serializedKey,
                    state: model.collectionSyncState
                )
            }
            try mutate(model)
            let actualKey = configuration.identifier.key(for: model)
            guard actualKey == serializedKey else {
                throw CollectionError.stableIdentifierChanged(
                    expected: serializedKey,
                    actual: actualKey
                )
            }
            model.collectionSyncState = .stagedCreate
            model.collectionPendingMutationCount = 0
            try commitSave(context)
        }
        trace(
            .stagedInsertUpdated,
            key: serializedKey,
            pendingMutationCount: 0,
            message: "updated staged insert",
            metadata: [
                "previousSyncState": String(describing: CollectionSyncState.stagedCreate),
                "resultingSyncState": String(describing: CollectionSyncState.stagedCreate),
                "outcome": "updated",
            ]
        )
    }

    func publishStagedInsert(
        _ key: ID,
        metadata: [String: CollectionValue]
    ) async throws -> CollectionTransaction {
        try await performTransaction(promotingExistingCreate: true) { builder in
            try builder.insertExisting(key, metadata: metadata)
        }
    }

    func discardStagedInsert(_ key: ID) async throws {
        await bootstrapIfNeeded()
        let serializedKey = configuration.identifier.serialize(key)
        guard serializedKey.isEmpty == false else {
            throw CollectionError.missingStableIdentifier
        }
        try writeGate.withCriticalSection {
            let context = ModelContext(modelContainer)
            let pending = CollectionMutationReconciler.unresolvedMutations(
                modelName: configuration.modelName,
                targetKey: serializedKey,
                in: context
            )
            guard pending.isEmpty else {
                throw CollectionError.stagedOperationHasPendingMutations(
                    key: serializedKey,
                    count: pending.count
                )
            }
            guard let model = try fetchModel(key: serializedKey, in: context) else {
                throw CollectionError.modelNotFound(serializedKey)
            }
            guard model.collectionSyncState == .stagedCreate else {
                throw CollectionError.invalidStagedTransition(
                    key: serializedKey,
                    state: model.collectionSyncState
                )
            }
            context.delete(model)
            try commitSave(context)
        }
        trace(
            .stagedInsertDiscarded,
            key: serializedKey,
            pendingMutationCount: 0,
            message: "discarded staged insert",
            metadata: [
                "previousSyncState": String(describing: CollectionSyncState.stagedCreate),
                "resultingSyncState": "absent",
                "outcome": "discarded",
            ]
        )
    }

    func transaction(
        _ body: @escaping @Sendable (CollectionTransactionBuilder<Model, ID>) throws -> Void
    ) async throws -> CollectionTransaction {
        try await performTransaction(promotingExistingCreate: false, body)
    }

    private func performTransaction(
        promotingExistingCreate: Bool,
        _ body: @escaping @Sendable (CollectionTransactionBuilder<Model, ID>) throws -> Void
    ) async throws -> CollectionTransaction {
        await bootstrapIfNeeded()

        let liveTransaction = CollectionTransaction(collectionID: collectionID)
        liveTransactions[liveTransaction.id] = liveTransaction
        trace(
            .transactionStarted,
            transactionID: liveTransaction.id,
            message: "created collection transaction"
        )

        let builder = CollectionTransactionBuilder(
            modelContainer: modelContainer,
            transactionID: liveTransaction.id,
            collectionID: collectionID,
            shapeID: sourceID,
            modelName: configuration.modelName,
            identifier: configuration.identifier,
            rowDecoder: rowDecoder,
            tracer: tracer
        )

        do {
            try body(builder)
            let preparedTransaction = builder.preparedTransaction(
                promotingExistingCreate: promotingExistingCreate
            )

            if preparedTransaction.isEmpty {
                trace(
                    .transactionCompleted,
                    transactionID: liveTransaction.id,
                    message: "transaction completed without persisted mutations"
                )
                await liveTransaction.complete()
                liveTransactions.removeValue(forKey: liveTransaction.id)
                return liveTransaction
            }

            let persistedMutations = try preparedTransaction.persistedMutations()
            let sequenceNumber = try commitPreparedTransaction(
                preparedTransaction,
                persistedMutations: persistedMutations
            )
            await liveTransaction.markQueued()
            trace(
                .transactionPersisted,
                transactionID: liveTransaction.id,
                sequenceNumber: sequenceNumber,
                pendingMutationCount: preparedTransaction.mutations.count,
                message: "persisted transaction to durable outbox"
            )
            if promotingExistingCreate {
                trace(
                    .stagedInsertPublished,
                    transactionID: liveTransaction.id,
                    key: preparedTransaction.touchedKeys.first,
                    pendingMutationCount: preparedTransaction.mutations.count,
                    message: "published staged insert",
                    metadata: [
                        "previousSyncState": String(describing: CollectionSyncState.stagedCreate),
                        "resultingSyncState": String(describing: CollectionSyncState.pendingCreate),
                        "outcome": "published",
                    ]
                )
            }

            trace(
                .dispatchEnqueued,
                transactionID: liveTransaction.id,
                sequenceNumber: sequenceNumber,
                pendingMutationCount: preparedTransaction.mutations.count,
                message: "enqueued transaction for dispatch"
            )
            enqueueDispatchWithoutWaiting()
            return liveTransaction
        } catch {
            liveTransactions.removeValue(forKey: liveTransaction.id)
            trace(
                .transactionFailed,
                transactionID: liveTransaction.id,
                message: "transaction failed before dispatch",
                error: error
            )
            throw error
        }
    }

    func applyAndConfirm(
        _ observation: @escaping CollectionObservation,
        apply: @escaping @Sendable (ModelContext) throws -> Void
    ) async throws {
        try Task.checkCancellation()
        let completed = try saveAuthoritativeChanges(observation, apply: apply)
        savedObservation = observation
        if syncState != nil { syncState = .ready }
        await finishConfirmedTransactions(completed)
        await transitionLifecycle(
            to: .ready,
            reason: "authoritative changes saved",
            errorMessage: nil,
            lastSyncedAt: Date()
        )
        publishConflictSnapshot()
        enqueueDispatchWithoutWaiting()
    }

    private func saveAuthoritativeChanges(
        _ observation: CollectionObservation,
        transactionIDs: Set<UUID>? = nil,
        apply: ((ModelContext) throws -> Void)? = nil
    ) throws -> [UUID] {
        defer { invalidateQueueContext() }
        return try writeGate.withCriticalSection {
            let context = ModelContext(modelContainer)
            try apply?(context)
            let materializer = makeMaterializer(in: context)
            let completed = try reconciler.stageConfirmedTransactions(
                collectionID: collectionID,
                transactionIDs: transactionIDs,
                observation: observation,
                in: context,
                baselineEvidence: materializer.baselineEvidence(for:),
                materialize: { keys in
                    try materializer.rebuildNeverSubmittedSuccessorPayloads(for: keys)
                    try materializer.materialize(keys: keys)
                }
            )
            if apply != nil || !completed.isEmpty {
                try willSave?(context)
                try context.save()
            }
            return completed
        }
    }

    private func confirmFromSavedEvidence(transactionIDs: Set<UUID>) async {
        guard !isClosed else { return }
        do {
            let completed = try saveAuthoritativeChanges(
                savedObservation ?? { _ in false },
                transactionIDs: transactionIDs
            )
            confirmationRetryIDs.subtract(transactionIDs)
            await finishConfirmedTransactions(completed)
            if !completed.isEmpty {
                publishConflictSnapshot()
                enqueueDispatchWithoutWaiting()
            }
        } catch {
            // The server response is durable. Retry only local confirmation,
            // independently of connectivity and the outbound dispatch lane.
            confirmationRetryIDs.formUnion(transactionIDs)
            scheduleConfirmationRetry()
            debugLogger.log(
                .error,
                category: "CollectionCoordinator",
                message: "Failed to save write confirmation for \(configuration.debugName). Will retry: \(error)"
            )
        }
    }

    private func scheduleConfirmationRetry() {
        guard confirmationRetryTask == nil else { return }
        confirmationRetryTask = Task { [weak self] in
            var delay = Duration.milliseconds(100)
            while !Task.isCancelled {
                do {
                    try await Task.sleep(for: delay)
                } catch {
                    return
                }
                guard await self?.retrySavedConfirmations() == true else { return }
                delay = min(delay * 2, .seconds(5))
            }
        }
    }

    private func retrySavedConfirmations() async -> Bool {
        if !confirmationRetryIDs.isEmpty {
            await confirmFromSavedEvidence(transactionIDs: confirmationRetryIDs)
        }
        guard !confirmationRetryIDs.isEmpty else {
            confirmationRetryTask = nil
            return false
        }
        return true
    }

    private func finishConfirmedTransactions(_ transactionIDs: [UUID]) async {
        confirmationRetryIDs.subtract(transactionIDs)
        let handles = transactionIDs.compactMap { id -> CollectionTransaction? in
            for token in remainingTokensByTransactionID.removeValue(forKey: id) ?? [] {
                awaitedTransactionIDsByToken[token]?.remove(id)
                if awaitedTransactionIDsByToken[token]?.isEmpty == true {
                    awaitedTransactionIDsByToken.removeValue(forKey: token)
                }
            }
            trace(.transactionCompleted, transactionID: id, message: "completed transaction from saved observation")
            return liveTransactions.removeValue(forKey: id)
        }
        for handle in handles {
            await handle.complete()
        }
    }

    func didApplyFromAdapter(
        observedTokens: Set<String>,
        lastSyncedAt: Date?,
        offset: String?
    ) async {
        trace(
            .adapterBatchObserved,
            observedTokens: observedTokens.map(tokenString).sorted(),
            offset: offset,
            message: "coordinator observed applied adapter batch",
            metadata: [
                "observedTXIDs": observedTokens.map(tokenString).sorted().joined(separator: ","),
                "awaitingTransactions": String(remainingTokensByTransactionID.count),
            ]
        )
        trace(
            .shapeBatchApplied,
            observedTokens: observedTokens.map(tokenString).sorted(),
            offset: offset,
            message: "applied incoming adapter batch"
        )
        if observedTokens.isEmpty == false {
            debug("observed tokens \(observedTokens.map(tokenString).sorted()) for source \(sourceID)")
        }

        let completedTransactionIDs: [UUID]
        do {
            completedTransactionIDs = try writeGate.withCriticalSection {
                try reconciler.resolveTransactions(
                    observedTokens: observedTokens,
                    collectionID: collectionID,
                    remainingTokensByTransactionID: &remainingTokensByTransactionID,
                    awaitedTransactionIDsByToken: &awaitedTransactionIDsByToken,
                    materialize: { context, keys in
                        try self.makeMaterializer(in: context).materialize(keys: keys)
                    }
                )
            }
            invalidateQueueContext()
        } catch {
            invalidateQueueContext()
            await transitionLifecycle(
                to: .error(String(describing: error)),
                reason: "failed to persist adapter acknowledgement",
                errorMessage: String(describing: error)
            )
            return
        }
        for transactionID in completedTransactionIDs {
            if let liveTransaction = liveTransactions.removeValue(forKey: transactionID) {
                await liveTransaction.complete()
            }
            trace(
                .transactionCompleted,
                transactionID: transactionID,
                observedTokens: observedTokens.map(tokenString).sorted(),
                message: "completed transaction after reconciliation",
                metadata: ["observedTXIDs": observedTokens.map(tokenString).sorted().joined(separator: ",")]
            )
        }

        await transitionLifecycle(to: .ready, reason: "adapter batch applied", errorMessage: nil, lastSyncedAt: lastSyncedAt)
        publishConflictSnapshot()
        await drainDispatchIfNeeded()
    }

    func didRefreshComplete(lastSyncedAt: Date?) async {
        let transactionIDs = awaitingRefreshTransactionIDs
        awaitingRefreshTransactionIDs.removeAll()

        for transactionID in transactionIDs {
            let resolved = (try? writeGate.withCriticalSection {
                try reconciler.resolveTransaction(
                    id: transactionID,
                    collectionID: collectionID,
                    materialize: { context, keys in
                        try self.makeMaterializer(in: context).materialize(keys: keys)
                    }
                )
            }) ?? false
            guard resolved else {
                awaitingRefreshTransactionIDs.insert(transactionID)
                continue
            }
            if let liveTransaction = liveTransactions.removeValue(forKey: transactionID) {
                await liveTransaction.complete()
            }
            trace(
                .transactionCompleted,
                transactionID: transactionID,
                message: "completed transaction after refresh confirmation"
            )
        }

        refreshPendingModelStates()
        invalidateQueueContext()
        publishConflictSnapshot()
        await transitionLifecycle(to: .ready, reason: "adapter refresh completed", errorMessage: nil, lastSyncedAt: lastSyncedAt)
    }

    func didEncounterAdapterError(_ error: Error) async {
        if syncState != nil { syncState = .error(String(describing: error)) }
        await transitionLifecycle(
            to: .error(String(describing: error)),
            reason: "adapter error",
            errorMessage: String(describing: error)
        )
        debug("adapter error for \(configuration.debugName): \(error)")
    }

    func recordedDebugEvents() -> [String] {
        debugEvents
    }

    /*
     * Ordering is a store-level invariant, so a collection never dispatches
     * its own queue. It hands the decision to the shared lane, which calls back
     * into `laneDispatch(transactionID:)` when this collection owns the next
     * transaction in store-wide sequence order. A write returns once local
     * state is durable; reaching the server is the lane's job. Callers that
     * genuinely need the round trip await `CollectionTransaction.wait()`; tests
     * force it with `flush()`.
     */
    private func enqueueDispatchWithoutWaiting() {
        Task { await self.drainDispatchIfNeeded() }
    }

    /// Reports offline the way `drainDispatchIfNeeded` does, so a write made
    /// while offline still settles this collection's lifecycle state.
    private func laneIsAcceptingDispatch() async -> Bool {
        guard connectivityState == .online else {
            trace(
                .dispatchPausedOffline,
                message: "dispatch paused while offline",
                metadata: ["connectivity": connectivityState.rawValue]
            )
            await transitionLifecycle(to: .offline, reason: "dispatch paused while offline", errorMessage: nil)
            return false
        }
        return true
    }

    private func drainDispatchIfNeeded() async {
        guard connectivityState == .online else {
            trace(
                .dispatchPausedOffline,
                message: "dispatch paused while offline",
                metadata: ["connectivity": connectivityState.rawValue]
            )
            await transitionLifecycle(to: .offline, reason: "dispatch paused while offline", errorMessage: nil)
            return
        }
        await dispatchLane.drain()
    }

    func laneDispatch(transactionID id: UUID) async -> CollectionDispatchOutcome {
        // Offline pauses this collection, not this transaction. Reporting it as
        // a skip would let the lane run everything recorded after it.
        guard connectivityState == .online else { return .deferred }
        invalidateQueueContext()
        let transactionRecord = queue.fetchPendingTransaction(id: id, collectionID: collectionID)
        guard let transactionRecord else { return .skipped }
        guard transactionRecord.status == .pending || transactionRecord.status == .failed else { return .skipped }
        guard transactionRecord.nextRetryAt.map({ $0 <= Date() }) ?? true else { return .skipped }
        /*
         * The lane orders submission, but it releases on server acceptance
         * rather than on readback, so an earlier transaction for this key may
         * still be `awaiting` or parked `conflicted`. Same-key work stays
         * behind it; the lane steps past and keeps unrelated keys moving.
         */
        guard queue.hasUnresolvedPredecessor(for: transactionRecord, collectionID: collectionID) == false else {
            trace(
                .dispatchDeferred,
                transactionID: id,
                sequenceNumber: transactionRecord.sequenceNumber,
                attemptCount: transactionRecord.attemptCount,
                message: "deferred dispatch behind earlier same-key transaction",
                metadata: transactionTraceMetadata(transactionRecord)
            )
            return .skipped
        }

        if syncState == nil {
            await transitionLifecycle(
                to: .replaying,
                reason: "transaction scheduled by store dispatch lane",
                errorMessage: nil
            )
        }

        let dispatch: PreparedDispatchGroup
        do {
            dispatch = try prepareDispatchGroup(for: id)
        } catch {
            invalidateQueueContext()
            if let liveTransaction = liveTransactions.removeValue(forKey: id) {
                await liveTransaction.fail(error)
            }
            await transitionLifecycle(
                to: .error(String(describing: error)),
                reason: "failed to persist submitted dispatch representation",
                errorMessage: String(describing: error)
            )
            return .halted
        }

        // The group is durably `sending` from here until this method records an
        // outcome. If recording that outcome itself fails, the state is
        // stranded, and only this set distinguishes stranded work from work
        // still being dispatched.
        inFlightDispatchIDs.formUnion(dispatch.transactionIDs)
        defer { inFlightDispatchIDs.subtract(dispatch.transactionIDs) }

        let transaction = liveTransactions[dispatch.id]
            ?? CollectionTransaction(id: dispatch.id, collectionID: collectionID)
        liveTransactions[dispatch.id] = transaction
        for transactionID in dispatch.transactionIDs {
            let liveTransaction = liveTransactions[transactionID] ?? CollectionTransaction(id: transactionID, collectionID: collectionID)
            liveTransactions[transactionID] = liveTransaction
            await liveTransaction.markSending()
        }
        trace(
            .dispatchStarted,
            transactionID: dispatch.id,
            sequenceNumber: dispatch.sequenceNumber,
            attemptCount: dispatch.attemptCount,
            pendingMutationCount: dispatch.mutations.count,
            message: "dispatching queued transaction"
        )

        do {
            let completion = try await dispatchMutationGroups(
                transaction: transaction,
                mutations: dispatch.mutations
            )

            switch completion {
            case .immediate:
                try completeImmediately(dispatch)
                for representedTransactionID in dispatch.transactionIDs {
                    if let liveTransaction = liveTransactions.removeValue(forKey: representedTransactionID) {
                        await liveTransaction.complete()
                    }
                    trace(
                        .transactionCompleted,
                        transactionID: representedTransactionID,
                        sequenceNumber: dispatch.sequenceNumber,
                        attemptCount: dispatch.attemptCount,
                        message: representedTransactionID == dispatch.id
                            ? "completed transaction immediately"
                            : "completed compacted transaction immediately"
                    )
                }

            case .awaitTokens, .unchanged:
                try markDispatchGroupAwaiting(dispatch, completion: completion)

                let tokens: Set<String> = if case .awaitTokens(let tokens) = completion { tokens } else { [] }
                if !tokens.isEmpty {
                    for representedTransactionID in dispatch.transactionIDs {
                        register(transactionID: representedTransactionID, awaiting: tokens)
                    }
                }
                for representedTransactionID in dispatch.transactionIDs {
                    if let liveTransaction = liveTransactions[representedTransactionID] {
                        await liveTransaction.markAwaiting()
                    }
                    trace(
                        .awaiting,
                        transactionID: representedTransactionID,
                        sequenceNumber: dispatch.sequenceNumber,
                        attemptCount: dispatch.attemptCount,
                        awaitedTokens: tokens.map(tokenString).sorted(),
                        pendingMutationCount: queue.fetchPendingMutations(transactionID: representedTransactionID).count,
                        message: representedTransactionID == dispatch.id
                            ? "awaiting observation tokens from adapter"
                            : "awaiting observation tokens from compacted adapter dispatch"
                    )
                }
                if completion == .unchanged || savedObservation != nil {
                    await confirmFromSavedEvidence(transactionIDs: Set(dispatch.transactionIDs))
                }

            case .refresh:
                try markDispatchGroupAwaiting(dispatch, completion: .refresh)
                for representedTransactionID in dispatch.transactionIDs {
                    awaitingRefreshTransactionIDs.insert(representedTransactionID)
                    if let liveTransaction = liveTransactions[representedTransactionID] {
                        await liveTransaction.markAwaiting()
                    }
                    trace(
                        .awaiting,
                        transactionID: representedTransactionID,
                        sequenceNumber: dispatch.sequenceNumber,
                        attemptCount: dispatch.attemptCount,
                        pendingMutationCount: queue.fetchPendingMutations(transactionID: representedTransactionID).count,
                        message: representedTransactionID == dispatch.id
                            ? "awaiting adapter refresh completion"
                            : "awaiting adapter refresh completion from compacted dispatch"
                    )
                }
                await adapterRuntime.refresh()
            }
        } catch {
            do {
                _ = try markDispatchGroupFailed(dispatch, error: error)
            } catch {
                // The group remains in its last durable state (normally
                // `sending`). Stop this drain: continuing with a stale queue
                // context can spin forever and/or invoke a handler twice.
                invalidateQueueContext()
                abandonedDispatchIDs.insert(dispatch.id)
                debug("failed to persist dispatch failure for \(configuration.debugName): \(error)")
                for representedTransactionID in dispatch.transactionIDs {
                    if let liveTransaction = liveTransactions.removeValue(forKey: representedTransactionID) {
                        await liveTransaction.fail(error)
                    }
                }
                await transitionLifecycle(
                    to: .error(String(describing: error)),
                    reason: "failed to persist dispatch failure",
                    errorMessage: String(describing: error)
                )
                return .halted
            }

            /*
             * Only a permanent refusal settles the transaction. A retryable
             * error keeps the caller's handle registered and waiting: dropping
             * it here reported a failure the outbox was already recovering
             * from, and orphaned the handle, because a later successful retry
             * built a fresh transaction the original caller never held.
             */
            for representedTransactionID in dispatch.transactionIDs {
                if isNonRetriable(error) {
                    if let liveTransaction = liveTransactions.removeValue(forKey: representedTransactionID) {
                        await liveTransaction.fail(error)
                    }
                } else {
                    await liveTransactions[representedTransactionID]?.markRetrying(error)
                }
            }

            if syncState == nil {
                await transitionLifecycle(
                    to: .error(String(describing: error)),
                    reason: "dispatch failed",
                    errorMessage: String(describing: error)
                )
            }
            trace(
                .transactionFailed,
                transactionID: dispatch.id,
                sequenceNumber: dispatch.sequenceNumber,
                attemptCount: dispatch.attemptCount,
                pendingMutationCount: dispatch.mutations.count,
                message: isNonRetriable(error) ? "dispatch failed permanently" : "dispatch failed",
                error: error,
                metadata: ["nonRetriable": String(isNonRetriable(error))]
            )
            debug("failed dispatch for \(configuration.debugName) transaction \(dispatch.id): \(error)")
        }
        return .dispatched
    }

    /*
     * A dispatch whose handler failed and whose failure could not be written
     * down leaves the group durably `sending`, owned by nobody. The lane cannot
     * step past it without letting later work overtake it, so it asks the
     * owning collection to record the failure it could not record before.
     *
     * This records a failed attempt with normal backoff rather than resetting
     * to `pending`. A persistent commit failure would otherwise loop straight
     * back into the handler.
     */
    func reclaimAbandonedDispatch(transactionID id: UUID) async -> CollectionReclaimOutcome {
        /*
         * Only a dispatch this coordinator abandoned is its to reclaim. Any
         * other `sending` record is a crash remnant that bootstrap rewrites to
         * `pending`; rewriting it here as a failed attempt would push a replay
         * that should run now behind a retry delay.
         */
        guard abandonedDispatchIDs.contains(id) else { return .deferred }
        guard inFlightDispatchIDs.contains(id) == false else { return .deferred }

        let error = CollectionAbandonedDispatchError()
        do {
            let reclaimed = try writeGate.withCriticalSection {
                let context = ModelContext(modelContainer)
                let members = try context.fetch(FetchDescriptor<PendingCollectionTransaction>())
                    .filter { $0.collectionID == collectionID }
                    .filter { ($0.dispatchGroupID ?? $0.id) == id }
                guard members.contains(where: { $0.status == .sending }) else {
                    return false
                }

                let now = Date()
                let memberIDs = Set(members.map(\.id))
                let mutations = try context.fetch(FetchDescriptor<PendingCollectionMutation>())
                    .filter { memberIDs.contains($0.transactionID) }
                for member in members where member.status == .sending {
                    member.markFailed(error, retryPolicy: retryPolicy, now: now)
                }
                for mutation in mutations where mutation.status == .sending {
                    mutation.markFailed(error, retryPolicy: retryPolicy, now: now)
                }
                try makeMaterializer(in: context).materialize(keys: Set(mutations.map(\.targetKey)))
                try commitSave(context)
                return true
            }
            invalidateQueueContext()
            guard reclaimed else {
                // Something already moved it out of `sending`.
                abandonedDispatchIDs.remove(id)
                return .deferred
            }
            trace(
                .transactionFailed,
                transactionID: id,
                message: "recorded the failure of an abandoned dispatch",
                error: error
            )
            abandonedDispatchIDs.remove(id)
            return .reclaimed
        } catch {
            invalidateQueueContext()
            debug("failed to reclaim abandoned dispatch for \(configuration.debugName): \(error)")
            return .unreclaimable
        }
    }

    private func makeFailedTransactionsEligibleForReconnectRetry(now: Date = Date()) {
        let failedTransactions = queue.fetchAllPendingTransactions(collectionID: collectionID)
            .filter { $0.status == .failed }
        guard failedTransactions.isEmpty == false else { return }

        for transaction in failedTransactions {
            transaction.nextRetryAt = now
            transaction.updatedAt = now
            for mutation in queue.fetchPendingMutations(transactionID: transaction.id) where mutation.status == .failed {
                mutation.nextRetryAt = now
            }
        }
        try? saveQueueContext()
    }

    private func commitPreparedTransaction(
        _ preparedTransaction: PreparedCollectionTransaction,
        persistedMutations: [PendingCollectionMutation]
    ) throws -> Int {
        do {
            let sequenceNumber = try writeGate.withCriticalSection {
                let context = ModelContext(modelContainer)
                // Store-wide, not collection-wide: the sequence is what orders
                // a child behind its parent across collections. The write gate
                // is shared by the store, so allocation and this commit are one
                // critical section.
                let seededNext = try CollectionDispatchLane.allocateSequenceNumber(in: context)

                let pendingTransaction = PendingCollectionTransaction(
                    id: preparedTransaction.transactionID,
                    collectionID: collectionID,
                    shapeID: sourceID,
                    modelName: configuration.modelName,
                    sequenceNumber: seededNext,
                    status: .pending
                )
                try validatePromotions(
                    preparedTransaction.optimisticChanges,
                    in: context
                )
                let materializer = makeMaterializer(in: context)
                for mutation in preparedTransaction.mutations {
                    try materializer.captureBaselineIfNeeded(
                        for: mutation.key,
                        operation: mutation.operation
                    )
                }
                context.insert(pendingTransaction)
                for mutation in persistedMutations {
                    context.insert(mutation)
                }

                try applyOptimisticChanges(
                    preparedTransaction.optimisticChanges,
                    in: context
                )

                for key in preparedTransaction.touchedKeys {
                    try materializer.materialize(key: key)
                }

                try commitSave(context)

                try traceCommittedOptimisticChanges(
                    preparedTransaction.mutations,
                    transactionID: preparedTransaction.transactionID,
                    in: context
                )
                return seededNext
            }
            // The queue context may have fetched this collection before the
            // fresh atomic write. Refresh it before scheduling the new ID.
            invalidateQueueContext()
            return sequenceNumber
        } catch {
            invalidateQueueContext()
            throw error
        }
    }

    private struct PreparedDispatchGroup {
        let id: UUID
        let transactionIDs: [UUID]
        let mutations: [CollectionMutation]
        let touchedKeys: Set<String>
        let sequenceNumber: Int
        let attemptCount: Int
    }

    private func prepareDispatchGroup(for requestedID: UUID) throws -> PreparedDispatchGroup {
        do {
            let dispatch = try writeGate.withCriticalSection {
                let context = ModelContext(modelContainer)
                let storeTransactions = try context.fetch(FetchDescriptor<PendingCollectionTransaction>())
                    .sorted(by: CollectionTransactionOrder.isEarlier)
                let transactions = storeTransactions.filter { $0.collectionID == collectionID }
                guard let requested = transactions.first(where: { $0.id == requestedID }) else {
                    throw CollectionConflictError.notFound(requestedID)
                }
                guard requested.status == .pending || requested.status == .failed else {
                    throw CollectionConflictError.notConflicted(requestedID)
                }
                let allMutations = try context.fetch(FetchDescriptor<PendingCollectionMutation>())
                let mutationsByTransaction = Dictionary(grouping: allMutations, by: \.transactionID)

                let groupID = requested.dispatchGroupID ?? requested.id
                var members: [PendingCollectionTransaction]
                var submitted: [CollectionMutation]

                if requested.dispatchGroupID != nil {
                    members = transactions.filter { $0.dispatchGroupID == groupID }
                    guard let leader = members.first(where: { $0.id == groupID }),
                          let data = leader.submittedMutationsData else {
                        throw CollectionConflictError.unsupportedLegacySubmission(groupID)
                    }
                    submitted = try JSONDecoder().decode([CollectionMutation].self, from: data)
                    guard submitted.isEmpty == false else {
                        throw CollectionError.modelNotFound(groupID.uuidString)
                    }
                } else {
                    members = [requested]
                    let leadingPending = (mutationsByTransaction[requested.id] ?? [])
                        .sorted(by: Self.mutationIsEarlier)
                    guard leadingPending.isEmpty == false else {
                        throw CollectionError.modelNotFound(requested.id.uuidString)
                    }
                    submitted = leadingPending.map(makeCollectionMutation(from:))

                    if leadingPending.count == 1,
                       let leading = leadingPending.first,
                       leading.operation == .create || leading.operation == .update {
                        /*
                         * Compaction submits a later transaction's changes
                         * inside this earlier request, so it may not step over
                         * anything still waiting to be submitted -- in this
                         * collection or any other. Scanning store-wide is the
                         * point: a collection-local scan cannot see the
                         * intervening transaction it is reordering past.
                         *
                         * Already-submitted and terminal states are not
                         * barriers. Their position in the submission order is
                         * settled, so folding across them changes nothing.
                         */
                        for successor in storeTransactions
                        where CollectionTransactionOrder.isEarlier(requested, successor) {
                            guard successor.status == .pending || successor.status == .failed else {
                                continue
                            }
                            guard successor.collectionID == collectionID else { break }
                            let pending = (mutationsByTransaction[successor.id] ?? [])
                                .sorted(by: Self.mutationIsEarlier)
                            guard pending.contains(where: { $0.targetKey == leading.targetKey }) else {
                                break
                            }
                            guard successor.status == .pending,
                                  successor.dispatchGroupID == nil,
                                  successor.submittedMutationsData == nil,
                                  successor.attemptCount == 0 else {
                                break
                            }
                            guard pending.count == 1,
                                  let successorMutation = pending.first,
                                  successorMutation.targetKey == leading.targetKey,
                                  successorMutation.operation == .update,
                                  successorMutation.status == .pending,
                                  let merged = try CollectionMutationMerger.merge(
                                    existing: submitted[0],
                                    incoming: makeCollectionMutation(from: successorMutation)
                                  ) else {
                                break
                            }
                            submitted[0] = merged
                            members.append(successor)
                        }
                    }

                    let frozenData = try JSONEncoder().encode(submitted)
                    for member in members {
                        member.dispatchGroupID = groupID
                    }
                    requested.submittedMutationsData = frozenData
                }

                members.sort(by: CollectionTransactionOrder.isEarlier)
                let memberIDs = Set(members.map(\.id))
                let stateMutations = allMutations.filter { memberIDs.contains($0.transactionID) }
                for member in members {
                    member.status = .sending
                    member.recordAttempt()
                    member.lastErrorMessage = nil
                    member.nextRetryAt = nil
                }
                for mutation in stateMutations {
                    mutation.status = .sending
                    mutation.recordAttempt()
                    mutation.errorMessage = nil
                    mutation.nextRetryAt = nil
                }
                try makeMaterializer(in: context).materialize(keys: stateMutations.map(\.targetKey))
                try commitSave(context)

                return PreparedDispatchGroup(
                    id: groupID,
                    transactionIDs: members.map(\.id),
                    mutations: submitted,
                    touchedKeys: Set(stateMutations.map(\.targetKey)),
                    sequenceNumber: members.first?.sequenceNumber ?? requested.sequenceNumber,
                    attemptCount: members.first?.attemptCount ?? requested.attemptCount
                )
            }
            invalidateQueueContext()
            return dispatch
        } catch {
            invalidateQueueContext()
            throw error
        }
    }

    private func completeImmediately(_ dispatch: PreparedDispatchGroup) throws {
        try updateDispatchGroup(dispatch) { transactions, mutations, materializer in
            for mutation in dispatch.mutations {
                switch mutation.operation {
                case .create:
                    guard let row = mutation.modified else {
                        throw CollectionMaterializationError.invalidPersistedRow(key: mutation.key)
                    }
                    try materializer.accept(.create(row), for: mutation.key)
                case .update:
                    try materializer.accept(.update(mutation.changes), for: mutation.key)
                case .delete:
                    try materializer.accept(.delete, for: mutation.key)
                }
            }
            for transaction in transactions {
                transaction.setCompletion(.immediate)
                transaction.status = .resolved
                transaction.lastErrorMessage = nil
            }
            for mutation in mutations {
                mutation.status = .resolved
                mutation.errorMessage = nil
            }
            try materializer.materialize(keys: dispatch.touchedKeys)
        }
    }

    private func markDispatchGroupAwaiting(
        _ dispatch: PreparedDispatchGroup,
        completion: CollectionMutationCompletion
    ) throws {
        try updateDispatchGroup(dispatch) { transactions, mutations, materializer in
            for transaction in transactions {
                transaction.setCompletion(completion)
                transaction.status = .awaiting
                transaction.lastErrorMessage = nil
            }
            for mutation in mutations {
                mutation.status = .awaiting
                mutation.errorMessage = nil
            }
            try materializer.materialize(keys: dispatch.touchedKeys)
        }
    }

    private func markDispatchGroupFailed(
        _ dispatch: PreparedDispatchGroup,
        error: Error
    ) throws -> Bool {
        let nonRetriable = isNonRetriable(error)
        try updateDispatchGroup(dispatch) { transactions, mutations, materializer in
            let now = Date()
            for transaction in transactions {
                if nonRetriable {
                    transaction.status = .conflicted
                    transaction.lastErrorMessage = String(describing: error)
                    transaction.nextRetryAt = nil
                    transaction.conflictOccurredAt = now
                } else {
                    transaction.markFailed(error, retryPolicy: retryPolicy, now: now)
                }
            }
            for mutation in mutations {
                if nonRetriable {
                    mutation.status = .conflicted
                    mutation.errorMessage = String(describing: error)
                    mutation.nextRetryAt = nil
                } else {
                    mutation.markFailed(error, retryPolicy: retryPolicy, now: now)
                }
            }
            try materializer.materialize(keys: dispatch.touchedKeys)
        }
        guard nonRetriable else { return false }

        /*
         * The intent is parked before this point, so a discard that cannot
         * prove its baseline simply leaves it parked -- the safe outcome, not a
         * special case. `quarantine` skips repair entirely and keeps the row.
         */
        if conflictDisposition(error) == .discard {
            let parked = try? conflictSnapshot().first { $0.id == dispatch.id }
            do {
                try performDiscard(dispatch.id)
                if let parked {
                    publishDiscardedConflict(parked)
                }
                trace(
                    .conflictDiscarded,
                    transactionID: dispatch.id,
                    sequenceNumber: dispatch.sequenceNumber,
                    attemptCount: dispatch.attemptCount,
                    message: "discarded permanently refused intent and repaired local rows",
                    error: error,
                    metadata: [
                        "disposition": CollectionConflictDisposition.discard.rawValue,
                        "keys": dispatch.touchedKeys.sorted().joined(separator: ","),
                    ]
                )
                publishConflictSnapshot()
                return true
            } catch {
                trace(
                    .conflictParked,
                    transactionID: dispatch.id,
                    sequenceNumber: dispatch.sequenceNumber,
                    attemptCount: dispatch.attemptCount,
                    message: "kept refused intent parked because it cannot be safely discarded",
                    error: error,
                    metadata: [
                        "disposition": CollectionConflictDisposition.discard.rawValue,
                        "keys": dispatch.touchedKeys.sorted().joined(separator: ","),
                    ]
                )
            }
        } else {
            trace(
                .conflictParked,
                transactionID: dispatch.id,
                sequenceNumber: dispatch.sequenceNumber,
                attemptCount: dispatch.attemptCount,
                message: "quarantined permanently refused intent for inspection",
                error: error,
                metadata: [
                    "disposition": CollectionConflictDisposition.quarantine.rawValue,
                    "keys": dispatch.touchedKeys.sorted().joined(separator: ","),
                ]
            )
        }

        publishConflictSnapshot()
        return false
    }

    private func updateDispatchGroup(
        _ dispatch: PreparedDispatchGroup,
        _ update: (
            [PendingCollectionTransaction],
            [PendingCollectionMutation],
            CollectionMaterializer<Model, ID>
        ) throws -> Void
    ) throws {
        do {
            try writeGate.withCriticalSection {
                let context = ModelContext(modelContainer)
                let memberIDs = Set(dispatch.transactionIDs)
                let transactions = try context.fetch(FetchDescriptor<PendingCollectionTransaction>())
                    .filter { $0.collectionID == collectionID && memberIDs.contains($0.id) }
                let mutations = try context.fetch(FetchDescriptor<PendingCollectionMutation>())
                    .filter { memberIDs.contains($0.transactionID) }
                try update(transactions, mutations, makeMaterializer(in: context))
                try commitSave(context)
            }
            invalidateQueueContext()
        } catch {
            invalidateQueueContext()
            throw error
        }
    }

    private func dispatchMutationGroups(
        transaction: CollectionTransaction,
        mutations: [CollectionMutation]
    ) async throws -> CollectionMutationCompletion {
        var awaitedTokens = Set<String>()
        var requiresRefresh = false
        var receivedUnchanged = false

        for group in CollectionMutationDispatcher.groups(from: mutations) {
            let context = CollectionMutationContext<Model, ID>(transaction: transaction, mutations: group)
            trace(
                .handlerInvoked,
                transactionID: transaction.id,
                key: group.first?.key,
                operation: group.first?.operation,
                pendingMutationCount: group.count,
                message: "invoking outbound mutation handler",
                metadata: [
                    "keys": group.map(\.key).joined(separator: ","),
                    "mutations": debugString(group.map(mutationDebugPayload)),
                ]
            )

            let completion: CollectionMutationCompletion
            switch group[0].operation {
            case .create:
                guard let handler = configuration.onInsert else {
                    throw CollectionError.missingMutationHandler(.create)
                }
                completion = try await handler(context)
            case .update:
                guard let handler = configuration.onUpdate else {
                    throw CollectionError.missingMutationHandler(.update)
                }
                completion = try await handler(context)
            case .delete:
                guard let handler = configuration.onDelete else {
                    throw CollectionError.missingMutationHandler(.delete)
                }
                completion = try await handler(context)
            }

            switch completion {
            case .immediate:
                trace(
                    .handlerReturned,
                    transactionID: transaction.id,
                    key: group.first?.key,
                    operation: group.first?.operation,
                    pendingMutationCount: group.count,
                    message: "outbound handler completed immediately",
                    metadata: ["completion": "immediate"]
                )
            case .unchanged:
                receivedUnchanged = true
                trace(
                    .handlerReturned,
                    transactionID: transaction.id,
                    key: group.first?.key,
                    operation: group.first?.operation,
                    pendingMutationCount: group.count,
                    message: "outbound handler reported no row changes",
                    metadata: ["completion": "unchanged"]
                )
            case .refresh:
                requiresRefresh = true
                trace(
                    .handlerReturned,
                    transactionID: transaction.id,
                    key: group.first?.key,
                    operation: group.first?.operation,
                    pendingMutationCount: group.count,
                    message: "outbound handler requested refresh completion",
                    metadata: ["completion": "refresh"]
                )
            case .awaitTokens(let tokens):
                guard tokens.isEmpty == false else {
                    throw CollectionError.missingAwaitedObservationTokens
                }
                awaitedTokens.formUnion(tokens)
                trace(
                    .handlerReturned,
                    transactionID: transaction.id,
                    key: group.first?.key,
                    operation: group.first?.operation,
                    awaitedTokens: tokens.map(tokenString).sorted(),
                    pendingMutationCount: group.count,
                    message: "outbound handler returned awaited observation tokens",
                    metadata: [
                        "completion": "awaitTokens",
                        "awaitedTXIDs": tokens.map(tokenString).sorted().joined(separator: ","),
                    ]
                )
            }
        }

        if requiresRefresh {
            return .refresh
        }
        if awaitedTokens.isEmpty == false {
            return .awaitTokens(awaitedTokens)
        }
        return receivedUnchanged ? .unchanged : .immediate
    }

    private func applyOptimisticChanges(
        _ changes: [OptimisticModelChange],
        in context: ModelContext
    ) throws {
        for change in changes {
            switch change {
            case .create(_, let row):
                let model = try Model(collectionRow: row, decoder: rowDecoder)
                context.insert(model)
            case .promoteExistingCreate(let key, _):
                guard let model = try fetchModel(key: key, in: context) else {
                    throw CollectionError.modelNotFound(key)
                }
                model.collectionSyncState = .stagedCreate
                model.collectionPendingMutationCount = 0
            case .update(let key, let row):
                guard let model = try fetchModel(key: key, in: context) else {
                    throw CollectionError.modelNotFound(key)
                }
                try model.apply(collectionRow: row, decoder: rowDecoder)
            case .delete(let key):
                guard let model = try fetchModel(key: key, in: context) else {
                    throw CollectionError.modelNotFound(key)
                }
                model.collectionSyncState = .pendingDelete
            }
        }
    }

    private func validatePromotions(
        _ changes: [OptimisticModelChange],
        in context: ModelContext
    ) throws {
        for change in changes {
            guard case .promoteExistingCreate(let key, _) = change else { continue }
            let pending = CollectionMutationReconciler.unresolvedMutations(
                modelName: configuration.modelName,
                targetKey: key,
                in: context
            )
            guard pending.isEmpty else {
                throw CollectionError.stagedOperationHasPendingMutations(key: key, count: pending.count)
            }
            guard let model = try fetchModel(key: key, in: context) else {
                throw CollectionError.modelNotFound(key)
            }
            guard model.collectionSyncState == .stagedCreate else {
                throw CollectionError.invalidStagedTransition(key: key, state: model.collectionSyncState)
            }
            let actualKey = configuration.identifier.key(for: model)
            guard actualKey == key else {
                throw CollectionError.stableIdentifierChanged(expected: key, actual: actualKey)
            }
        }
    }

    private func traceCommittedOptimisticChanges(
        _ mutations: [CollectionMutation],
        transactionID: UUID,
        in context: ModelContext
    ) throws {
        for mutation in mutations {
            let pendingMutationCount = try fetchModel(key: mutation.key, in: context)?.collectionPendingMutationCount
            let message = switch mutation.operation {
            case .create:
                "applied optimistic insert"
            case .update:
                "applied optimistic update"
            case .delete:
                "marked row pending delete"
            }
            trace(
                .optimisticMutationRecorded,
                transactionID: transactionID,
                key: mutation.key,
                operation: mutation.operation,
                pendingMutationCount: pendingMutationCount,
                message: message,
                metadata: mutationTraceMetadata(mutation)
            )
        }
    }

    private func fetchModel(key: String, in context: ModelContext) throws -> Model? {
        try context.fetch(configuration.identifier.fetchDescriptor(forSerializedKey: key)).first
    }

    private func fetchOrCreateCollectionMetadata(in context: ModelContext) throws -> CollectionMetadata {
        if let existing = try context.fetch(FetchDescriptor<CollectionMetadata>())
            .first(where: { $0.collectionID == collectionID }) {
            return existing
        }
        let metadata = CollectionMetadata(
            collectionID: collectionID,
            shapeID: sourceID,
            modelName: configuration.modelName,
            debugName: configuration.debugName
        )
        context.insert(metadata)
        return metadata
    }

    private func makeMaterializer(
        in context: ModelContext
    ) -> CollectionMaterializer<Model, ID> {
        CollectionMaterializer(
            context: context,
            collectionID: collectionID,
            modelName: configuration.modelName,
            identifier: configuration.identifier,
            rowDecoder: rowDecoder
        )
    }

    private func conflictSnapshot() throws -> [CollectionConflict] {
        try writeGate.withCriticalSection {
            let context = ModelContext(modelContainer)
            let transactions = try context.fetch(FetchDescriptor<PendingCollectionTransaction>())
                .filter { $0.collectionID == collectionID }
                .sorted(by: CollectionTransactionOrder.isEarlier)
            let conflictedGroupIDs = Set(
                transactions
                    .filter { $0.status == .conflicted }
                    .map { $0.dispatchGroupID ?? $0.id }
            )
            let allMutations = try context.fetch(FetchDescriptor<PendingCollectionMutation>())
            let materializer = makeMaterializer(in: context)

            return try conflictedGroupIDs.map { groupID in
                let members = transactions
                    .filter { ($0.dispatchGroupID ?? $0.id) == groupID }
                    .sorted(by: CollectionTransactionOrder.isEarlier)
                let memberIDs = Set(members.map(\.id))
                let sourceMutations = allMutations
                    .filter { memberIDs.contains($0.transactionID) }
                    .sorted(by: Self.mutationIsEarlier)
                let leader = members.first(where: { $0.id == groupID }) ?? members[0]
                let submittedMutations: [CollectionMutation]?
                if let data = leader.submittedMutationsData {
                    submittedMutations = try JSONDecoder().decode([CollectionMutation].self, from: data)
                } else {
                    submittedMutations = nil
                }
                let representedMutations = submittedMutations ?? sourceMutations.map(makeCollectionMutation(from:))

                var containsUnknownBaseline = false
                let entries = try representedMutations.map { mutation in
                    let evidence = try materializer.baselineEvidence(for: mutation.key) ?? .unknown
                    if evidence == .unknown {
                        containsUnknownBaseline = true
                    }
                    return CollectionConflictEntry(
                        key: mutation.key,
                        operation: mutation.operation,
                        localChanges: mutation.changes,
                        baselineEvidence: evidence
                    )
                }
                let readiness: CollectionConflictRepairReadiness
                if submittedMutations == nil && members.contains(where: { $0.attemptCount > 0 }) {
                    readiness = .unsupportedLegacySubmission
                } else if containsUnknownBaseline {
                    readiness = .requiresAuthoritativeRecovery
                } else {
                    readiness = .ready
                }

                return CollectionConflict(
                    id: groupID,
                    transactionIDs: members.map(\.id),
                    error: leader.lastErrorMessage ?? "Permanent mutation failure",
                    occurredAt: members.compactMap(\.conflictOccurredAt).min()
                        ?? members.map(\.updatedAt).min()
                        ?? Date(),
                    repairReadiness: readiness,
                    entries: entries
                )
            }
            .sorted { lhs, rhs in
                if lhs.occurredAt != rhs.occurredAt {
                    return lhs.occurredAt < rhs.occurredAt
                }
                return lhs.id.uuidString < rhs.id.uuidString
            }
        }
    }

    private func publishConflictSnapshot() {
        guard conflictContinuations.isEmpty == false else { return }
        do {
            let snapshot = try conflictSnapshot()
            for continuation in conflictContinuations.values {
                continuation.yield(snapshot)
            }
        } catch {
            let continuations = Array(conflictContinuations.values)
            conflictContinuations.removeAll()
            continuations.forEach { $0.finish(throwing: error) }
        }
    }

    private func removeConflictContinuation(_ id: UUID) {
        conflictContinuations.removeValue(forKey: id)
    }

    private static func mutationIsEarlier(
        _ lhs: PendingCollectionMutation,
        _ rhs: PendingCollectionMutation
    ) -> Bool {
        if lhs.ordinal != rhs.ordinal {
            return lhs.ordinal < rhs.ordinal
        }
        if lhs.createdAt != rhs.createdAt {
            return lhs.createdAt < rhs.createdAt
        }
        return lhs.id.uuidString < rhs.id.uuidString
    }

    private func register(transactionID: UUID, awaiting tokens: Set<String>) {
        guard tokens.isEmpty == false else { return }
        remainingTokensByTransactionID[transactionID] = tokens
        for token in tokens {
            awaitedTransactionIDsByToken[token, default: []].insert(transactionID)
        }
        trace(
            .awaitedTokensRegistered,
            transactionID: transactionID,
            awaitedTokens: tokens.map(tokenString).sorted(),
            message: "registered awaited observation tokens",
            metadata: ["awaitedTXIDs": tokens.map(tokenString).sorted().joined(separator: ",")]
        )
    }

    private func refreshPendingModelStates(keys: Set<String>? = nil) {
        let keysToRefresh: Set<String>
        if let keys {
            keysToRefresh = keys
        } else {
            keysToRefresh = Set(
                queue.fetchAllPendingMutations(collectionID: collectionID)
                    .map(\.targetKey)
            )
        }

        writeGate.withCriticalSection {
            let context = ModelContext(modelContainer)
            for key in keysToRefresh {
                try? CollectionMutationReconciler.refreshModelState(
                    for: Model.self,
                    key: key,
                    modelName: configuration.modelName,
                    identifier: configuration.identifier,
                    in: context
                )
            }
            try? commitSave(context)
        }
        invalidateQueueContext()
        trace(
            .pendingStateRefreshed,
            pendingMutationCount: queue.fetchAllPendingMutations(collectionID: collectionID).count,
            message: "refreshed pending row sync state",
            metadata: ["keys": keysToRefresh.sorted().joined(separator: ",")]
        )
    }

    private func transitionLifecycle(
        to newState: CollectionLifecycleState,
        reason: String,
        errorMessage: String?,
        lastSyncedAt: Date? = nil
    ) async {
        let oldState = lifecycleState
        lifecycleState = newState
        trace(
            .lifecycleChanged,
            message: reason,
            metadata: [
                "from": lifecycleDebugString(oldState),
                "to": lifecycleDebugString(newState),
            ]
        )
        await persistLifecycleState(errorMessage: errorMessage, lastSyncedAt: lastSyncedAt)
    }

    private func persistLifecycleState(
        errorMessage: String?,
        lastSyncedAt: Date? = nil
    ) async {
        let metadata = queue.fetchOrCreateCollectionMetadata(
            collectionID: collectionID,
            shapeID: sourceID,
            modelName: configuration.modelName,
            debugName: configuration.debugName
        )
        metadata.status = lifecycleState
        metadata.lastErrorMessage = errorMessage
        if case .replaying = lifecycleState {
            metadata.lastReplayAt = Date()
        }
        if let lastSyncedAt {
            metadata.lastSyncedAt = lastSyncedAt
        }
        try? saveQueueContext()
    }

    private func debug(_ message: String) {
        debugEvents.append(message)
        debugLogger.log(.debug, category: "CollectionCoordinator", message: message)
    }

    private func saveQueueContext() throws {
        try writeGate.withCriticalSection {
            try willSave?(queue.context)
            try queue.saveContext()
        }
    }

    /// Fresh write contexts are used for every atomic transition, while the
    /// queue context is retained for inexpensive eligibility reads. SwiftData
    /// does not automatically invalidate objects already registered in that
    /// context when another context commits, so explicitly roll it back after
    /// each fresh-context transition (including failures).
    private func invalidateQueueContext() {
        queue.context.rollback()
    }

    private func tokenString(_ token: String) -> String {
        String(describing: token)
    }

    private func transactionTraceMetadata(_ transaction: PendingCollectionTransaction) -> [String: String] {
        [
            "status": transaction.status.rawValue,
            "completion": transaction.completion().map(String.init(describing:)) ?? "",
            "awaitedTokens": transaction.awaitedObservationTokens.joined(separator: ","),
            "awaitedTXIDs": transaction.awaitedObservationTokens.joined(separator: ","),
            "nextRetryAt": transaction.nextRetryAt.map(isoString) ?? "",
            "mutationCount": String(queue.fetchPendingMutations(transactionID: transaction.id).count),
        ]
    }

    private func transactionDebugSummary(_ transaction: PendingCollectionTransaction) -> String {
        [
            "id=\(transaction.id.uuidString)",
            "seq=\(transaction.sequenceNumber)",
            "status=\(transaction.status.rawValue)",
            "attempt=\(transaction.attemptCount)",
            "awaited=\(transaction.awaitedObservationTokens.joined(separator: ","))",
        ].joined(separator: " ")
    }

    private func mutationTraceMetadata(_ mutation: CollectionMutation) -> [String: String] {
        var metadata: [String: String] = [
            "changes": debugString(mutation.changes),
            "changedFields": mutation.changes.keys.sorted().joined(separator: ","),
            "metadata": debugString(mutation.metadata),
        ]
        if let original = mutation.original {
            metadata["original"] = debugString(original)
        }
        if let modified = mutation.modified {
            metadata["modified"] = debugString(modified)
        }
        return metadata
    }

    private func mutationDebugPayload(_ mutation: CollectionMutation) -> MutationDebugPayload {
        MutationDebugPayload(
            operation: mutation.operation.rawValue,
            key: mutation.key,
            original: mutation.original,
            modified: mutation.modified,
            changes: mutation.changes,
            metadata: mutation.metadata.mapValues(String.init(describing:))
        )
    }

    private struct MutationDebugPayload: Encodable {
        let operation: String
        let key: String
        let original: CollectionRow?
        let modified: CollectionRow?
        let changes: CollectionRow
        let metadata: [String: String]
    }

    private func debugString<T: Encodable>(_ value: T) -> String {
        guard let data = try? JSONEncoder().encode(value),
              let string = String(data: data, encoding: .utf8) else {
            return String(describing: value)
        }
        return string
    }

    private func changedFields(from original: CollectionRow, to modified: CollectionRow) -> Set<String> {
        Set(modified.compactMap { key, value in
            original[key] == value ? nil : key
        })
    }

    private func lifecycleDebugString(_ state: CollectionLifecycleState) -> String {
        switch state {
        case .idle: "idle"
        case .bootstrapping: "bootstrapping"
        case .syncing: "syncing"
        case .replaying: "replaying"
        case .ready: "ready"
        case .offline: "offline"
        case .error(let message): "error(\(message))"
        }
    }

    private func isoString(_ date: Date) -> String {
        ISO8601DateFormatter().string(from: date)
    }

    private func isNonRetriable(_ error: Error) -> Bool {
        error is CollectionNonRetriableError
    }

    private func conflictDisposition(_ error: Error) -> CollectionConflictDisposition? {
        (error as? CollectionNonRetriableError)?.disposition
    }

    private func trace(
        _ kind: CollectionTraceEventKind,
        transactionID: UUID? = nil,
        key: String? = nil,
        operation: CollectionMutationOperation? = nil,
        sequenceNumber: Int? = nil,
        attemptCount: Int? = nil,
        awaitedTokens: [String] = [],
        observedTokens: [String] = [],
        resolvedTransactionIDs: [UUID] = [],
        offset: String? = nil,
        pendingMutationCount: Int? = nil,
        message: String? = nil,
        error: Error? = nil,
        metadata: [String: String] = [:]
    ) {
        tracer.record(
            CollectionTraceEvent(
                kind: kind,
                collectionID: collectionID,
                shapeID: sourceID,
                modelName: configuration.modelName,
                transactionID: transactionID,
                key: key,
                operation: operation,
                sequenceNumber: sequenceNumber,
                attemptCount: attemptCount,
                awaitedTokens: awaitedTokens,
                observedTokens: observedTokens,
                resolvedTransactionIDs: resolvedTransactionIDs,
                offset: offset,
                pendingMutationCount: pendingMutationCount,
                message: message,
                errorDescription: error.map(String.init(describing:)),
                metadata: metadata
            )
        )
    }

    private func makeCollectionMutation(from pending: PendingCollectionMutation) -> CollectionMutation {
        let original = pending.originalRow
        let modified: CollectionRow?
        switch pending.operation {
        case .create, .update:
            modified = pending.payload
        case .delete:
            modified = nil
        }

        let changes = pending.payload.reduce(into: CollectionRow()) { partialResult, entry in
            if pending.changedFields.contains(entry.key) {
                partialResult[entry.key] = entry.value
            }
        }

        return CollectionMutation(
            operation: pending.operation,
            key: pending.targetKey,
            original: original,
            modified: modified,
            changes: changes,
            metadata: pending.metadata
        )
    }
}
