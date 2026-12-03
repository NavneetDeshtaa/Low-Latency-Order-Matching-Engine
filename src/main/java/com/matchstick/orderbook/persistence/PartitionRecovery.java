package com.matchstick.orderbook.persistence;

import com.matchstick.orderbook.engine.MatchingEngine;
import com.matchstick.orderbook.engine.OrderBook;
import com.matchstick.orderbook.engine.OrderLifecycleListener;
import com.matchstick.orderbook.engine.TradeListener;
import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.pipeline.OrderEventType;
import com.matchstick.orderbook.pool.SequenceGenerator;
import com.matchstick.orderbook.pool.TradePool;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Restoration manager that reconstructs an instrument's {@link MatchingEngine} and
 * {@link OrderBook} after a crash by loading the latest valid {@code snapshot.bin}
 * and deterministically replaying subsequent records from {@code events.bin}.
 */
public class PartitionRecovery {

    private final String instrumentId;
    private final Path dataDirectory;

    public PartitionRecovery(String instrumentId, Path dataDirectory) {
        this.instrumentId = Objects.requireNonNull(instrumentId, "instrumentId cannot be null");
        this.dataDirectory = Objects.requireNonNull(dataDirectory, "dataDirectory cannot be null");
    }

    public RecoveryResult recover() throws IOException {
        return recover(TradeListener.NO_OP, OrderLifecycleListener.NO_OP);
    }

    public RecoveryResult recover(TradeListener externalTradeListener,
                                  OrderLifecycleListener lifecycleListener) throws IOException {
        OrderBook book = new OrderBook(instrumentId);
        SequenceGenerator sequenceGenerator = new SequenceGenerator();
        SnapshotManager snapshotManager = new SnapshotManager(dataDirectory);

        long snapshotSequenceId = 0L;
        SnapshotData snapshot = snapshotManager.loadSnapshot();
        if (snapshot != null) {
            if (!instrumentId.equals(snapshot.instrumentId())) {
                throw new IOException("Snapshot instrument mismatch: expected " + instrumentId
                        + ", got " + snapshot.instrumentId());
            }
            for (Order bid : snapshot.bidOrders()) {
                book.addOrder(bid);
            }
            for (Order ask : snapshot.askOrders()) {
                book.addOrder(ask);
            }
            sequenceGenerator.restore(snapshot.lastTradeId(), snapshot.lastEngineSequence());
            snapshotSequenceId = snapshot.lastAppliedSequence();
        }

        List<LoggedTradeRecord> replayedTrades = new ArrayList<>();
        TradeListener combinedListener = trade -> {
            replayedTrades.add(LoggedTradeRecord.fromTrade(trade));
            if (externalTradeListener != null) {
                externalTradeListener.onTrade(trade);
            }
        };

        MatchingEngine engine = new MatchingEngine(
                book,
                new TradePool(),
                sequenceGenerator,
                combinedListener,
                lifecycleListener != null ? lifecycleListener : OrderLifecycleListener.NO_OP
        );

        List<LoggedEventRecord> events = AsyncFileEventLog.readAllEvents(dataDirectory.resolve("events.bin"));
        long replayedCount = 0L;
        long lastSequenceId = snapshotSequenceId;

        for (LoggedEventRecord record : events) {
            if (record.sequenceId() <= snapshotSequenceId) {
                continue;
            }
            if (record.eventType() == OrderEventType.NEW_ORDER) {
                Order order = new Order(
                        record.orderId(),
                        record.price(),
                        record.quantity(),
                        record.timestamp(),
                        record.side(),
                        instrumentId
                );
                engine.onNewOrder(order);
            } else if (record.eventType() == OrderEventType.CANCEL) {
                engine.onCancel(record.orderId());
            }
            replayedCount++;
            lastSequenceId = record.sequenceId();
        }

        return new RecoveryResult(engine, snapshotSequenceId, replayedCount, lastSequenceId, replayedTrades);
    }
}
