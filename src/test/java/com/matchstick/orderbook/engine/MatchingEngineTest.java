package com.matchstick.orderbook.engine;

import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;
import com.matchstick.orderbook.model.Trade;
import com.matchstick.orderbook.pool.SequenceGenerator;
import com.matchstick.orderbook.pool.TradePool;
import com.sun.management.ThreadMXBean;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class MatchingEngineTest {

    private record TradeSnapshot(long tradeId, long buyOrderId, long sellOrderId, int price, int quantity, long timestamp) {
        static TradeSnapshot of(Trade t) {
            return new TradeSnapshot(t.getTradeId(), t.getBuyOrderId(), t.getSellOrderId(),
                    t.getPrice(), t.getQuantity(), t.getTimestamp());
        }
    }

    @Test
    @DisplayName("Price Improvement & Multi-Level Fill Invariant (Phase 2 Core Scenario)")
    void testPriceImprovementAndMultiLevelFill() {
        List<TradeSnapshot> trades = new ArrayList<>();
        List<Long> fullyFilledOrderIds = new ArrayList<>();

        OrderLifecycleListener lifecycle = new OrderLifecycleListener() {
            @Override
            public void onOrderFullyFilled(Order order) {
                fullyFilledOrderIds.add(order.getOrderId());
            }
        };

        MatchingEngine engine = new MatchingEngine("AAPL",
                trade -> trades.add(TradeSnapshot.of(trade)),
                lifecycle);

        // Seed book with resting SELL: 10 units at $100.00 (10000) and 20 units at $102.00 (10200)
        engine.onNewOrder(new Order(1L, 10000, 10, 1000L, Side.SELL, "AAPL"));
        engine.onNewOrder(new Order(2L, 10200, 20, 2000L, Side.SELL, "AAPL"));

        // Submit aggressive BUY: 25 units at $105.00 (10500) limit
        Order takerBuy = new Order(3L, 10500, 25, 3000L, Side.BUY, "AAPL");
        engine.onNewOrder(takerBuy);

        assertThat(trades).hasSize(2);

        // Trade 1 executes 10 units at $100.00 (maker price)
        assertThat(trades.get(0).tradeId()).isEqualTo(1L);
        assertThat(trades.get(0).buyOrderId()).isEqualTo(3L);
        assertThat(trades.get(0).sellOrderId()).isEqualTo(1L);
        assertThat(trades.get(0).price()).isEqualTo(10000);
        assertThat(trades.get(0).quantity()).isEqualTo(10);

        // Trade 2 executes 15 units at $102.00 (maker price)
        assertThat(trades.get(1).tradeId()).isEqualTo(2L);
        assertThat(trades.get(1).buyOrderId()).isEqualTo(3L);
        assertThat(trades.get(1).sellOrderId()).isEqualTo(2L);
        assertThat(trades.get(1).price()).isEqualTo(10200);
        assertThat(trades.get(1).quantity()).isEqualTo(15);

        // Remaining 5 units of the second sell order stay resting on the book
        OrderBook book = engine.getOrderBook();
        assertThat(book.hasBids()).isFalse();
        assertThat(book.bestAsk()).isEqualTo(10200);
        assertThat(book.getTotalAskVolume()).isEqualTo(5);
        assertThat(book.getOrderCount()).isEqualTo(1);
        assertThat(book.getOrder(2L).getOrder().getQuantity()).isEqualTo(5);
        assertThat(book.getOrder(1L)).isNull();
        assertThat(book.getOrder(3L)).isNull();
        book.assertInvariants();

        // Lifecycle: Order 1 (maker) and Order 3 (taker) fully filled; Order 2 partially filled
        assertThat(fullyFilledOrderIds).containsExactly(1L, 3L);
    }

    @Test
    @DisplayName("Assert zero heap allocations occur during matching hot path")
    void testZeroHeapAllocationsDuringMatching() {
        ThreadMXBean threadMxBean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        assertThat(threadMxBean.isThreadAllocatedMemorySupported()).isTrue();
        threadMxBean.setThreadAllocatedMemoryEnabled(true);

        // Allocation-free listener updating primitive counters
        final long[] stats = new long[2]; // [0] = tradeCount, [1] = totalQty
        TradeListener zeroAllocTradeListener = trade -> {
            stats[0]++;
            stats[1] += trade.getQuantity();
        };
        final int[] filledCount = new int[1];
        OrderLifecycleListener zeroAllocLifecycle = new OrderLifecycleListener() {
            @Override
            public void onOrderFullyFilled(Order order) {
                filledCount[0]++;
            }
        };

        MatchingEngine engine = new MatchingEngine(
                new OrderBook("AAPL"),
                new TradePool(1024),
                new SequenceGenerator(),
                zeroAllocTradeListener,
                zeroAllocLifecycle);

        // Pre-allocate reusable Order instances for warmup and measurement
        Order sellA = new Order();
        Order sellB = new Order();
        Order buyTaker = new Order();

        // Warmup JIT & pre-load all code paths and Fastutil tables
        for (int i = 0; i < 2_000; i++) {
            long baseId = i * 10L + 1;
            sellA.reset(baseId, 10000, 10, i, Side.SELL, "AAPL");
            sellB.reset(baseId + 1, 10200, 20, i, Side.SELL, "AAPL");
            buyTaker.reset(baseId + 2, 10500, 25, i, Side.BUY, "AAPL");

            engine.onNewOrder(sellA);
            engine.onNewOrder(sellB);
            engine.onNewOrder(buyTaker);
            engine.onCancel(baseId + 1); // Clear remaining 5 units
        }

        // Seed exact scenario before measurement
        sellA.reset(90001L, 10000, 10, 1000L, Side.SELL, "AAPL");
        sellB.reset(90002L, 10200, 20, 2000L, Side.SELL, "AAPL");
        buyTaker.reset(90003L, 10500, 25, 3000L, Side.BUY, "AAPL");

        engine.onNewOrder(sellA);
        engine.onNewOrder(sellB);

        stats[0] = 0;
        stats[1] = 0;
        long tid = Thread.currentThread().getId();

        long bytesBefore = threadMxBean.getThreadAllocatedBytes(tid);
        engine.onNewOrder(buyTaker);
        long bytesAfter = threadMxBean.getThreadAllocatedBytes(tid);

        long allocatedBytes = bytesAfter - bytesBefore;
        assertThat(stats[0]).isEqualTo(2L);
        assertThat(stats[1]).isEqualTo(25L);
        assertThat(engine.getOrderBook().getTotalAskVolume()).isEqualTo(5);
        assertThat(allocatedBytes)
                .as("Matching hot path must allocate 0 bytes on the heap")
                .isZero();
    }

    @Test
    @DisplayName("Aggressive SELL matches resting bids at maker price and rests unfilled remainder")
    void testAggressiveSellAndPartialRest() {
        List<TradeSnapshot> trades = new ArrayList<>();
        MatchingEngine engine = new MatchingEngine("AAPL", t -> trades.add(TradeSnapshot.of(t)), null);

        // Resting bids at $101.00 and $99.00
        engine.onNewOrder(new Order(1L, 10100, 10, 100L, Side.BUY, "AAPL"));
        engine.onNewOrder(new Order(2L, 9900, 15, 200L, Side.BUY, "AAPL"));

        // Aggressive SELL 20 @ $100.00 -> fills 10 @ $101.00 (maker price improvement), rests 10 @ $100.00
        Order sell = new Order(3L, 10000, 20, 300L, Side.SELL, "AAPL");
        engine.onNewOrder(sell);

        assertThat(trades).hasSize(1);
        assertThat(trades.get(0).price()).isEqualTo(10100);
        assertThat(trades.get(0).quantity()).isEqualTo(10);

        OrderBook book = engine.getOrderBook();
        assertThat(book.bestBid()).isEqualTo(9900);
        assertThat(book.bestAsk()).isEqualTo(10000);
        assertThat(book.getTotalBidVolume()).isEqualTo(15);
        assertThat(book.getTotalAskVolume()).isEqualTo(10);
        book.assertInvariants();
    }

    @Test
    @DisplayName("Time priority FIFO: makers at same price fill in arrival order")
    void testStrictFIFOMatchingAtSamePrice() {
        List<TradeSnapshot> trades = new ArrayList<>();
        MatchingEngine engine = new MatchingEngine("AAPL", t -> trades.add(TradeSnapshot.of(t)), null);

        engine.onNewOrder(new Order(10L, 10000, 5, 1L, Side.SELL, "AAPL"));
        engine.onNewOrder(new Order(20L, 10000, 5, 2L, Side.SELL, "AAPL"));
        engine.onNewOrder(new Order(30L, 10000, 5, 3L, Side.SELL, "AAPL"));

        engine.onNewOrder(new Order(40L, 10000, 12, 4L, Side.BUY, "AAPL"));

        assertThat(trades).hasSize(3);
        assertThat(trades.get(0).sellOrderId()).isEqualTo(10L);
        assertThat(trades.get(0).quantity()).isEqualTo(5);
        assertThat(trades.get(1).sellOrderId()).isEqualTo(20L);
        assertThat(trades.get(1).quantity()).isEqualTo(5);
        assertThat(trades.get(2).sellOrderId()).isEqualTo(30L);
        assertThat(trades.get(2).quantity()).isEqualTo(2);

        assertThat(engine.getOrderBook().getOrder(30L).getOrder().getQuantity()).isEqualTo(3);
    }

    @Test
    @DisplayName("Strict Determinism: identical order sequences produce identical trades and book state")
    void testStrictDeterminism() {
        List<TradeSnapshot> run1Trades = runSampleSession();
        List<TradeSnapshot> run2Trades = runSampleSession();

        assertThat(run1Trades).isEqualTo(run2Trades);
    }

    private List<TradeSnapshot> runSampleSession() {
        List<TradeSnapshot> trades = new ArrayList<>();
        MatchingEngine engine = new MatchingEngine("AAPL", t -> trades.add(TradeSnapshot.of(t)), null);

        engine.onNewOrder(new Order(1L, 10000, 10, 100L, Side.SELL, "AAPL"));
        engine.onNewOrder(new Order(2L, 10100, 15, 200L, Side.SELL, "AAPL"));
        engine.onNewOrder(new Order(3L, 9900, 20, 300L, Side.BUY, "AAPL"));
        engine.onCancel(3L);
        engine.onNewOrder(new Order(4L, 10200, 18, 400L, Side.BUY, "AAPL"));
        engine.onNewOrder(new Order(5L, 10050, 10, 500L, Side.SELL, "AAPL"));
        return trades;
    }

    @Test
    @DisplayName("Order lifecycle events fire on cancellation and validation rejections")
    void testLifecycleCancelAndRejections() {
        List<Long> cancelledIds = new ArrayList<>();
        List<String> rejectionReasons = new ArrayList<>();

        OrderLifecycleListener listener = new OrderLifecycleListener() {
            @Override
            public void onOrderCancelled(Order order) {
                cancelledIds.add(order.getOrderId());
            }

            @Override
            public void onOrderRejected(Order order, String reason) {
                rejectionReasons.add(reason);
            }
        };

        MatchingEngine engine = new MatchingEngine("AAPL", null, listener);

        // Valid resting order then cancel
        engine.onNewOrder(new Order(1L, 10000, 10, 10L, Side.BUY, "AAPL"));
        assertThat(engine.onCancel(1L)).isTrue();
        assertThat(engine.onCancel(999L)).isFalse();
        assertThat(cancelledIds).containsExactly(1L);

        // Rejections: null, non-positive price, non-positive qty, null side, wrong instrument, duplicate ID
        engine.onNewOrder(null);
        engine.onNewOrder(new Order(2L, 0, 10, 10L, Side.BUY, "AAPL"));
        engine.onNewOrder(new Order(3L, 10000, -1, 10L, Side.BUY, "AAPL"));
        engine.onNewOrder(new Order(4L, 10000, 10, 10L, null, "AAPL"));
        engine.onNewOrder(new Order(5L, 10000, 10, 10L, Side.BUY, "MSFT"));

        engine.onNewOrder(new Order(6L, 10000, 10, 10L, Side.BUY, "AAPL"));
        engine.onNewOrder(new Order(6L, 10000, 10, 10L, Side.BUY, "AAPL"));

        assertThat(rejectionReasons).hasSize(6);
    }
}
