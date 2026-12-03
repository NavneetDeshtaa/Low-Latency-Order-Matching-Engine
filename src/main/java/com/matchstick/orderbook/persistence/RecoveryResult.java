package com.matchstick.orderbook.persistence;

import com.matchstick.orderbook.engine.MatchingEngine;

import java.util.List;

/**
 * Result of cold crash recovery performed by {@link PartitionRecovery}.
 */
public record RecoveryResult(
        MatchingEngine matchingEngine,
        long snapshotSequenceId,
        long replayedEventCount,
        long lastSequenceId,
        List<LoggedTradeRecord> replayedTrades
) {
}
