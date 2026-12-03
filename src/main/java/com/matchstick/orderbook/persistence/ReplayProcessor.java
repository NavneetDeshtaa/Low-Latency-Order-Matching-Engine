package com.matchstick.orderbook.persistence;

import com.matchstick.orderbook.engine.MatchingEngine;
import com.matchstick.orderbook.engine.OrderBook;
import com.matchstick.orderbook.engine.OrderLifecycleListener;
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
 * Re-executes logged events from {@code events.bin} against a clean engine and asserts
 * bit-for-bit determinism against historical logged trades from {@code trades.bin}.
 */
public class ReplayProcessor {

    private final String instrumentId;
    private final Path dataDirectory;

    public ReplayProcessor(String instrumentId, Path dataDirectory) {
        this.instrumentId = Objects.requireNonNull(instrumentId, "instrumentId cannot be null");
        this.dataDirectory = Objects.requireNonNull(dataDirectory, "dataDirectory cannot be null");
    }

    /**
     * Replays all events deterministically and asserts that replayed trades match
     * the historical {@code trades.bin} execution log bit for bit.
     */
    public List<LoggedTradeRecord> replayAndVerify() throws IOException {
        return replayAndVerify(false);
    }

    /**
     * Replays all events and asserts bit-for-bit trade equality against {@code trades.bin}.
     *
     * @param useSystemClockForTrades if true, uses {@link System#nanoTime()} for trade timestamps
     *                                instead of the logged event timestamp (non-deterministic mode)
     */
    public List<LoggedTradeRecord> replayAndVerify(boolean useSystemClockForTrades) throws IOException {
        List<LoggedEventRecord> events = AsyncFileEventLog.readAllEvents(dataDirectory.resolve("events.bin"));
        List<LoggedTradeRecord> historicalTrades = AsyncFileEventLog.readAllTrades(dataDirectory.resolve("trades.bin"));
        return replayAndVerify(events, historicalTrades, useSystemClockForTrades);
    }

    public List<LoggedTradeRecord> replayAndVerify(List<LoggedEventRecord> events,
                                                   List<LoggedTradeRecord> historicalTrades,
                                                   boolean useSystemClockForTrades) {
        List<LoggedTradeRecord> replayedTrades = new ArrayList<>(historicalTrades.size());
        MatchingEngine engine = new MatchingEngine(
                new OrderBook(instrumentId),
                new TradePool(),
                new SequenceGenerator(),
                trade -> replayedTrades.add(LoggedTradeRecord.fromTrade(trade)),
                OrderLifecycleListener.NO_OP
        );
        engine.setUseSystemClockForTrades(useSystemClockForTrades);

        for (LoggedEventRecord record : events) {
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
        }

        verifyTradesMatch(historicalTrades, replayedTrades);
        return replayedTrades;
    }

    public static void verifyTradesMatch(List<LoggedTradeRecord> expected, List<LoggedTradeRecord> actual) {
        if (expected.size() != actual.size()) {
            throw new ReplayDivergenceException(String.format(
                    "Trade count divergence: expected=%d, actual=%d", expected.size(), actual.size()));
        }
        for (int i = 0; i < expected.size(); i++) {
            LoggedTradeRecord exp = expected.get(i);
            LoggedTradeRecord act = actual.get(i);
            if (!exp.equals(act)) {
                throw new ReplayDivergenceException(String.format(
                        "Replay divergence at trade index %d: expected=%s, actual=%s", i, exp, act));
            }
        }
    }
}
