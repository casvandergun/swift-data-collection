import Foundation
import NeonRealtimeSwift
import SwiftData
import SwiftDataCollection

actor NeonCollectionRuntime<Model: SwiftDataCollectionModel, ID: Hashable & Sendable>: CollectionAdapterRuntime {
    private let context: CollectionAdapterContext<Model, ID>
    private let modelName: String
    private let subscription: RawLiveQuerySubscription
    private let ownedRows: @Sendable () -> FetchDescriptor<Model>
    private let decodeRow: @Sendable (NeonRow, [NeonColumn]) throws -> CollectionRow

    private let sleepBeforeRetry: @Sendable (Duration) async throws -> Void

    private var reader: Task<Void, Never>?
    private var pendingRefreshID: UUID?
    private var observation = NeonCollectionObservation()

    init(
        context: CollectionAdapterContext<Model, ID>,
        modelName: String,
        subscription: RawLiveQuerySubscription,
        ownedRows: @escaping @Sendable () -> FetchDescriptor<Model>,
        decodeRow: @escaping @Sendable (NeonRow, [NeonColumn]) throws -> CollectionRow,
        sleepBeforeRetry: @escaping @Sendable (Duration) async throws -> Void = { try await Task.sleep(for: $0) }
    ) {
        self.context = context
        self.modelName = modelName
        self.subscription = subscription
        self.ownedRows = ownedRows
        self.decodeRow = decodeRow
        self.sleepBeforeRetry = sleepBeforeRetry
    }

    func start() {
        guard reader == nil else { return }
        reader = Task { [weak self] in
            await self?.read()
        }
    }

    func stop() async {
        pendingRefreshID = nil
        await stopReader()
    }

    func refresh() async {
        let id = UUID()
        pendingRefreshID = id
        await stopReader()
        guard pendingRefreshID == id else { return }
        pendingRefreshID = nil
        start()
    }

    func retryNow() async {
        await subscription.retryNow()
    }

    nonisolated var reportsSyncState: Bool { true }

    private func stopReader() async {
        guard let reader else { return }
        reader.cancel()
        // The reader owns subscription teardown. A later lifecycle call may
        // start a replacement once this reader has finished.
        await reader.value
    }

    private func read() async {
        defer { reader = nil }
        var failedSaves = 0
        while !Task.isCancelled {
            await context.reportSyncState(.syncing)
            var result: NeonCollectionResult?
            var liveSince: ContinuousClock.Instant?
            do {
                for try await update in await subscription.updates() {
                    try Task.checkCancellation()
                    switch update {
                    case .event(let event):
                        result = try await apply(event, to: result)
                        if case .snapshot = event { liveSince = .now }
                    case .stateChanged(.reconnecting), .stateChanged(.connecting):
                        // Saved rows stay visible, but they may be out of date.
                        result = nil
                        liveSince = nil
                        await context.reportSyncState(.syncing)
                    case .stateChanged:
                        break
                    }
                }
                break
            } catch let failure as SaveFailure where !Task.isCancelled {
                // The change was not saved, so only a fresh snapshot can
                // continue from the rows that are.
                await subscription.stop()
                await context.reportError(failure.underlying)
                if let liveSince, liveSince.duration(to: .now) >= .seconds(30) { failedSaves = 0 }
                let longest = min(Duration.seconds(60), .seconds(1 << min(failedSaves, 6)))
                failedSaves += 1
                do {
                    try await sleepBeforeRetry(longest * .random(in: 0.5..<1))
                } catch { break }
            } catch NeonRealtimeSubscriptionError.queryFingerprintChanged where !Task.isCancelled {
                await context.reportError(NeonCollectionError.queryFingerprintChanged)
                break
            } catch {
                if !Task.isCancelled { await context.reportError(error) }
                break
            }
        }
        await subscription.stop()
    }

    private struct SaveFailure: Error {
        let underlying: any Error
    }

    private func apply(
        _ event: NeonRealtimeEvent,
        to result: NeonCollectionResult?
    ) async throws -> NeonCollectionResult? {
        var candidate = observation
        var changes: [String: CollectionAuthoritativeEvidence] = [:]
        switch event {
        case .snapshot(let snapshot):
            var result = NeonCollectionResult(columns: snapshot.columns)
            for raw in snapshot.rows {
                let (key, row) = try decode(raw, snapshot.columns)
                try result.insert(raw.rowID, key: key, row: row, changes: &changes)
            }
            candidate.include(snapshot.visibility)
            for batch in snapshot.bufferedBatches {
                try result.apply(batch, changes: &changes, decode: decode)
                try candidate.include(batch.transactionIDs)
            }
            try await save(changes, observation: candidate, replacing: true)
            return result
        case .changes(let batch):
            guard var result else { throw NeonCollectionError.missingSnapshot }
            try result.apply(batch, changes: &changes, decode: decode)
            try candidate.include(batch.transactionIDs)
            try await save(changes, observation: candidate)
            return result
        case .progress(let visibility):
            guard result != nil else { throw NeonCollectionError.missingSnapshot }
            candidate.include(visibility)
            if candidate != observation {
                try await save([:], observation: candidate)
            }
            return result
        case .resetRequired:
            return nil
        }
    }

    private func decode(_ raw: NeonRow, _ columns: [NeonColumn]) throws -> (key: String, row: CollectionRow) {
        let row = try decodeRow(raw, columns)
        let model = try Model(collectionRow: row, decoder: context.rowDecoder)
        let key = context.identifier.key(for: model)
        guard !key.isEmpty else { throw NeonCollectionError.missingStableIdentifier }
        return (key, row)
    }

    private func save(
        _ incoming: [String: CollectionAuthoritativeEvidence],
        observation candidate: NeonCollectionObservation,
        replacing: Bool = false
    ) async throws {
        let context = context
        let modelName = modelName
        let ownedRows = ownedRows
        do { try await context.applyAndConfirm(candidate.contains) { modelContext in
            guard replacing || !incoming.isEmpty else { return }
            let owned = replacing ? try modelContext.fetch(ownedRows()) : []
            let materializer = try CollectionMaterializer(
                context: modelContext,
                collectionID: context.collectionID,
                modelName: modelName,
                identifier: context.identifier,
                rowDecoder: context.rowDecoder
            ).batched(models: owned)
            var changes = incoming
            if replacing {
                let keys = try Set(owned.map(context.identifier.key(for:)))
                    .union(materializer.baselineKeys())
                for key in keys where changes[key] == nil {
                    changes[key] = .absence
                }
            }
            for (key, evidence) in changes {
                try materializer.reconcile(evidence, for: key)
            }
        } } catch { throw SaveFailure(underlying: error) }
        observation = candidate
    }
}
