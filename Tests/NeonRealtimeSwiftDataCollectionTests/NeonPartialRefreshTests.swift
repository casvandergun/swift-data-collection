import Foundation
import os
@testable import NeonRealtimeSwift
@testable import NeonRealtimeSwiftDataCollection
import SwiftData
@testable import SwiftDataCollection
import Testing

private let rowA = String(repeating: "a", count: 64)
private let rowB = String(repeating: "b", count: 64)
private let segment = String(repeating: "1", count: 64)

@Suite("Neon partial refreshes", .timeLimit(.minutes(1)))
struct NeonPartialRefreshTests {
    /// Runs protocol v4 frames through the real client, collection and store.
    @Test func confirmsAWriteInTheSaveThatInstallsItsRefreshedRows() async throws {
        let container = try makeNeonTestContainer()
        let socket = FrameSocket()
        // The title each confirming save would leave on the written row.
        let titlesAtConfirmation = OSAllocatedUnfairLock(initialState: [String?]())
        let store = SwiftDataCollectionStore(
            modelContainer: container,
            willSave: { context in
                let confirms = context.changedModelsArray.contains {
                    ($0 as? PendingCollectionTransaction)?.status == .resolved
                }
                guard confirms else { return }
                let title = try context.fetch(neonTestIdentifier.fetchDescriptor(for: "1")).first?.title
                titlesAtConfirmation.withLock { $0.append(title) }
            },
            connectivityMonitor: OnlineNeonTestMonitor()
        )
        let client = RealtimeClient(url: try #require(URL(string: "wss://example.invalid"))) { _ in socket }
        let collection = try await store.collection(NeonTestTodo.self, options: neonCollectionOptions(
            scopeID: "fixture",
            identifier: neonTestIdentifier,
            client: client,
            loadQuery: {
                SealedLiveQuery(
                    capability: "fixture",
                    queryFingerprint: "query",
                    expiresAt: Int64(Date.now.timeIntervalSince1970 * 1_000) + 600_000
                )
            },
            ownedRows: neonTestScope,
            decodeRow: decodeNeonTestRow,
            onUpdate: { _ in .committed(txid: "25") }
        ))
        await collection.start()
        socket.deliver(
            #"{"type":"ready"}"#,
            """
            {"type":"subscribed","request_id":"1","live_id":"7","epoch":"1","first_sequence":"1","columns":[
                {"name":"id","type_oid":25,"typmod":-1,"codec":"pg_text"},
                {"name":"title","type_oid":25,"typmod":-1,"codec":"pg_text"}]}
            """,
            baselineStart(attempt: 1, scope: #"{"kind":"all"}"#, through: 20),
            baselineBatch(attempt: 1, rows: [(rowA, "1", "Before write"), (rowB, "2", "Leaves the result")]),
            baselineEnd(attempt: 1)
        )
        try await eventually {
            try titles(in: container) == ["1": "Before write", "2": "Leaves the result"]
        }

        let transaction = try await collection.update("1") { $0.title = "Optimistic" }
        await collection.flush()
        try #require(await transaction.status == .awaiting)

        // The write's commit needs a refresh, and visibility already covers it.
        socket.deliver(
            #"{"type":"open","publication_id":"p"}"#,
            """
            {"type":"segments_pending","publication_id":"p","index":0,"txids":["25"],
             "targets":[{"live_id":"7","epoch":"1","sequence":"1"}]}
            """,
            #"{"type":"commit","publication_id":"p","body_count":1,"frontier":{"lsn":"0/19"}}"#,
            #"{"type":"progress","mvcc":\#(visibility(through: 30))}"#,
            baselineStart(attempt: 2, scope: """
                {"kind":"selected","selectors":[{"segment_tag":"\(segment)"}],
                 "covered":{"from_sequence":"1","through_sequence":"1"}}
                """, through: 25),
            baselineBatch(attempt: 2, rows: [(rowA, "1", "Saved by server")])
        )
        // Give an early confirmation time to reach the store.
        try await Task.sleep(for: .milliseconds(200))
        #expect(await transaction.status == .awaiting)
        #expect(try titles(in: container) == ["1": "Optimistic", "2": "Leaves the result"])

        socket.deliver(baselineEnd(attempt: 2))
        try await transaction.wait()
        #expect(try titles(in: container) == ["1": "Saved by server"])
        #expect(titlesAtConfirmation.withLock { $0 } == ["Saved by server"])
        await store.close()
    }

    @Test func modelKeysCanPassBetweenRowsWithinABatch() throws {
        var result = NeonCollectionResult(columns: [])
        var changes: [String: CollectionAuthoritativeEvidence] = [:]
        try result.apply(batch([.upsert(raw(rowA, "1")), .upsert(raw(rowB, "2"))]), changes: &changes, decode: decode)

        changes = [:]
        try result.apply(batch([.upsert(raw(rowA, "2")), .upsert(raw(rowB, "3"))]), changes: &changes, decode: decode)
        #expect(changes == [
            "1": .absence,
            "2": .replacement(["row": .string(rowA)]),
            "3": .replacement(["row": .string(rowB)]),
        ])

        #expect(throws: NeonCollectionError.duplicateModelKey("3")) {
            try result.apply(batch([.upsert(raw(rowA, "3"))]), changes: &changes, decode: decode)
        }
        #expect(throws: NeonCollectionError.unknownRowID("missing")) {
            try result.apply(batch([.remove(rowID: "missing")]), changes: &changes, decode: decode)
        }
    }

    private func batch(_ changes: [NeonChange]) -> NeonChangeBatch {
        NeonChangeBatch(changes: changes, transactionIDs: ["1"], lsn: "0/1")
    }

    private func raw(_ rowID: String, _ key: String) -> NeonRow {
        NeonRow(rowID: rowID, values: [.text(key)])
    }

    private func decode(_ row: NeonRow, _ columns: [NeonColumn]) throws -> (key: String, row: CollectionRow) {
        guard case .text(let key)? = row.values.first else { throw TestFixtureError.unexpectedRow }
        return (key, ["row": .string(row.rowID)])
    }
}

private func visibility(through transactionID: Int) -> String {
    #"{"xmin":"\#(transactionID + 1)","xmax":"\#(transactionID + 1)","xip":[]}"#
}

private func baselineStart(attempt: Int, scope: String, through transactionID: Int) -> String {
    """
    {"type":"baseline_sync_start","live_id":"7","epoch":"1","baseline_sync_attempt":"\(attempt)",
     "scope":\(scope),"mvcc":\(visibility(through: transactionID))}
    """
}

private func baselineBatch(attempt: Int, rows: [(rowID: String, id: String, title: String)]) -> String {
    let rows = rows.map {
        #"{"row_key":"\#($0.rowID)","values":["\#($0.id)","\#($0.title)"],"segment_tag":"\#(segment)"}"#
    }
    return """
    {"type":"baseline_sync_batch","live_id":"7","epoch":"1","baseline_sync_attempt":"\(attempt)",
     "index":0,"rows":[\(rows.joined(separator: ","))]}
    """
}

private func baselineEnd(attempt: Int) -> String {
    #"{"type":"baseline_sync_end","live_id":"7","epoch":"1","baseline_sync_attempt":"\#(attempt)","batch_count":1}"#
}

private struct FrameSocket: NeonWebSocket {
    private let frames = AsyncStream<String>.makeStream()

    func deliver(_ frames: String...) {
        for frame in frames { self.frames.continuation.yield(frame) }
    }

    func negotiatedSubprotocol() -> String? { "neon.realtime.v4" }
    func send(_ text: String) {}
    func close() { frames.continuation.finish() }

    func receive() async throws -> String {
        var iterator = frames.stream.makeAsyncIterator()
        guard let frame = await iterator.next() else { throw URLError(.networkConnectionLost) }
        return frame
    }
}
