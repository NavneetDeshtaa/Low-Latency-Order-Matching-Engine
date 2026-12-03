package com.matchstick.orderbook.persistence;

import com.matchstick.orderbook.engine.OrderBook;
import com.matchstick.orderbook.engine.OrderLifecycleListener;
import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;
import com.matchstick.orderbook.pipeline.EnginePartition;
import com.matchstick.orderbook.pool.SequenceGenerator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.EOFException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Demonstrates the failure modes addressed in Phase 4:
 * 1. Partial Snapshot Write Failure (direct truncated write throws EOFException vs atomic temp-file rename).
 * 2. Non-Deterministic Replay Divergence (using System.nanoTime() during replay diverges from historical trades).
 */
class Phase4FailureModesTest {

    @Test
    @DisplayName("Failure Test 1: Partial Snapshot Write Failure throws EOFException; atomic rename protects active file")
    void testFailure1_PartialSnapshotWriteFailure(@TempDir Path tempDir) throws IOException {
        OrderBook book = new OrderBook("AAPL");
        book.addOrder(new Order(1L, 10000, 10, 100L, Side.BUY, "AAPL"));
        book.addOrder(new Order(2L, 10200, 20, 200L, Side.SELL, "AAPL"));
        SequenceGenerator seqGen = new SequenceGenerator(5L, 10L);

        SnapshotManager snapshotManager = new SnapshotManager(tempDir);

        // 1. Save a valid atomic snapshot first
        snapshotManager.saveSnapshot(book, 10L, seqGen);
        assertThat(snapshotManager.hasSnapshot()).isTrue();

        // 2. Simulate direct non-atomic write interrupted midway through writing to a snapshot file
        Path corruptedDirectFile = tempDir.resolve("snapshot_direct_corrupt.bin");
        snapshotManager.writeSnapshotToPath(corruptedDirectFile, book, 11L, 5L, 11L);
        byte[] fullBytes = Files.readAllBytes(corruptedDirectFile);
        // Truncate halfway through (simulating crash midway through direct file write)
        Files.write(corruptedDirectFile, Arrays.copyOf(fullBytes, fullBytes.length / 2));

        // Reading the partial direct snapshot fails with EOFException
        assertThatThrownBy(() -> snapshotManager.loadSnapshotFromPath(corruptedDirectFile))
                .isInstanceOf(EOFException.class);

        // 3. Contrast with atomic staging: an incomplete snapshot.bin.tmp never corrupts snapshot.bin
        Files.write(snapshotManager.getTempSnapshotFile(), Arrays.copyOf(fullBytes, fullBytes.length / 2));
        SnapshotData intact = snapshotManager.loadSnapshot();
        assertThat(intact).isNotNull();
        assertThat(intact.lastAppliedSequence()).isEqualTo(10L);
        assertThat(intact.bidOrders()).hasSize(1);
        assertThat(intact.askOrders()).hasSize(1);
    }

    @Test
    @DisplayName("Failure Test 2: Non-Deterministic Replay Divergence (System.nanoTime() diverges from logged trades)")
    void testFailure2_NonDeterministicReplayDivergence(@TempDir Path tempDir) throws IOException {
        EnginePartition partition = new EnginePartition(
                "AAPL",
                trade -> { },
                OrderLifecycleListener.NO_OP,
                tempDir,
                0L
        );

        partition.start();
        try {
            partition.submitNewOrder(new Order(1L, 10000, 10, 1_000_000L, Side.SELL, "AAPL"));
            partition.submitNewOrder(new Order(2L, 10200, 20, 2_000_000L, Side.SELL, "AAPL"));
            partition.submitNewOrder(new Order(3L, 10500, 25, 3_000_000L, Side.BUY, "AAPL"));

            assertThat(partition.awaitProcessed(3L, 5_000)).isTrue();
            assertThat(partition.getEventLog().awaitLoggedEvents(3L, 5_000)).isTrue();
        } finally {
            partition.shutdown();
        }

        ReplayProcessor replayProcessor = new ReplayProcessor("AAPL", tempDir);

        // Deterministic replay passes bit-for-bit
        assertThat(replayProcessor.replayAndVerify(false)).hasSize(2);

        // Non-deterministic replay using System.nanoTime() diverges from logged historical trade timestamps
        assertThatThrownBy(() -> replayProcessor.replayAndVerify(true))
                .isInstanceOf(ReplayDivergenceException.class)
                .hasMessageContaining("Replay divergence at trade index 0");
    }
}
