import NeonRealtimeSwift
import SwiftDataCollection

/// Tracks the current result's identity mapping. Row values live in SwiftData.
struct NeonCollectionResult {
    let columns: [NeonColumn]
    private var keysByRowID: [String: String] = [:]
    private var rowIDsByKey: [String: String] = [:]

    init(columns: [NeonColumn]) {
        self.columns = columns
    }

    mutating func insert(
        _ rowID: String,
        key: String,
        row: CollectionRow,
        changes: inout [String: CollectionAuthoritativeEvidence]
    ) throws {
        guard rowIDsByKey[key] == nil else {
            throw NeonCollectionError.duplicateModelKey(key)
        }
        keysByRowID[rowID] = key
        rowIDsByKey[key] = rowID
        changes[key] = .replacement(row)
    }

    mutating func apply(
        _ batch: NeonChangeBatch,
        changes: inout [String: CollectionAuthoritativeEvidence],
        decode: (NeonRow, [NeonColumn]) throws -> (key: String, row: CollectionRow)
    ) throws {
        // Reduce the batch to each row's final state. A refresh merges several
        // commits, so a model key can pass between rows that both remain.
        var rowOrder: [String] = []
        var finalRows: [String: NeonRow?] = [:]
        func contains(_ rowID: String) -> Bool {
            finalRows[rowID].map { $0 != nil } ?? (keysByRowID[rowID] != nil)
        }
        for change in batch.changes {
            switch change {
            case .upsert(let raw):
                if finalRows.updateValue(raw, forKey: raw.rowID) == nil { rowOrder.append(raw.rowID) }
            case .remove(let rowID):
                guard contains(rowID) else { throw NeonCollectionError.unknownRowID(rowID) }
                if finalRows.updateValue(nil, forKey: rowID) == nil { rowOrder.append(rowID) }
            case .move(let rowID, let predecessor):
                // SwiftData views own ordering. Both IDs still belong to the result.
                for id in [rowID, predecessor].compactMap({ $0 }) where !contains(id) {
                    throw NeonCollectionError.unknownRowID(id)
                }
            }
        }

        // Release every touched key before assigning the new ones.
        for rowID in rowOrder {
            guard let key = keysByRowID.removeValue(forKey: rowID) else { continue }
            rowIDsByKey.removeValue(forKey: key)
            changes[key] = .absence
        }
        for rowID in rowOrder {
            guard case .some(.some(let raw)) = finalRows[rowID] else { continue }
            let (key, row) = try decode(raw, columns)
            try insert(rowID, key: key, row: row, changes: &changes)
        }
    }
}

/// Retains exact IDs until visibility covers them. Visibility can arrive with a
/// lower upper bound, so merge coverage instead of replacing the older proof.
struct NeonCollectionObservation: Sendable, Equatable {
    private var exact: Set<UInt64> = []
    private var upperBound: UInt64 = 0
    private var inProgress: Set<UInt64> = []

    func contains(_ token: String) -> Bool {
        guard let id = try? parseNeonTransactionID(token) else { return false }
        return exact.contains(id) || isVisible(id)
    }

    mutating func include(_ transactionIDs: [String]) throws {
        for token in transactionIDs {
            let id = try parseNeonTransactionID(token)
            if !isVisible(id) { exact.insert(id) }
        }
    }

    mutating func include(_ visibility: NeonTransactionVisibility) {
        if visibility.xmax >= upperBound {
            inProgress = visibility.inProgress.filter { !isVisible($0) }
            upperBound = visibility.xmax
        } else {
            inProgress = inProgress.filter { !visibility.includes(committedTransactionID: $0) }
        }
        exact = exact.filter { !isVisible($0) }
    }

    private func isVisible(_ id: UInt64) -> Bool {
        id < upperBound && !inProgress.contains(id)
    }
}
