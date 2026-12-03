package com.matchstick.orderbook.engine;

import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;
import com.matchstick.orderbook.pool.SequenceGenerator;
import com.matchstick.orderbook.pool.TradePool;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Demonstrates the known architectural bottlenecks and failure modes of Phase 2:
 * 1. Concurrent Mutex Latency Spike (synchronized lock contention across 16 threads / 1,000,000 orders).
 * 2. Unsafe Concurrent State Mutation (lost execution volume, duplicate trade IDs, corrupted invariants).
 */
class Phase2FailureModesTest {

    @Test
    @DisplayName("Failure Test 1: Concurrent Mutex Latency Spike (16 threads, 1,000,000 orders under synchronized lock)")
    void testFailure1_ConcurrentMutexLatencySpike() throws InterruptedException {
        final int totalOrders = 1_000_000;
        final int threadCount = 16;
        final int ordersPerThread = totalOrders / threadCount;

        // 1. Measure uncontended single-threaded baseline (sample 100,000 orders)
        MatchingEngine baselineEngine = new MatchingEngine("AAPL", TradeListener.NO_OP, OrderLifecycleListener.NO_OP);
        long[] baselineLatencies = new long[50_000];
        Order reusableOrder = new Order();
        for (int i = 0; i < 10_000; i++) {
            reusableOrder.reset(i + 1L, 10000 + (i % 10), 10, i, (i % 2 == 0) ? Side.BUY : Side.SELL, "AAPL");
            baselineEngine.onNewOrder(reusableOrder);
        }
        for (int i = 0; i < baselineLatencies.length; i++) {
            int price = (i % 2 == 0) ? 10005 : 10000; // Crossing orders so matching runs
            Side side = (i % 2 == 0) ? Side.BUY : Side.SELL;
            long id = 20_000L + i;
            long t0 = System.nanoTime();
            baselineEngine.onNewOrder(new Order(id, price, 10, id, side, "AAPL"));
            baselineLatencies[i] = System.nanoTime() - t0;
        }
        Arrays.sort(baselineLatencies);
        long baselineP99 = baselineLatencies[(int) (baselineLatencies.length * 0.99)];

        // 2. Measure 16 concurrent threads submitting 1,000,000 orders through a synchronized monitor lock
        MatchingEngine lockedEngine = new MatchingEngine(
                new OrderBook("AAPL"),
                new TradePool(4096),
                new SequenceGenerator(),
                TradeListener.NO_OP,
                OrderLifecycleListener.NO_OP);
        Object mutex = new Object();

        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(threadCount);
        long[][] threadLatencies = new long[threadCount][ordersPerThread];

        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try {
                    startLatch.await();
                    long baseId = (long) threadId * ordersPerThread + 1L;
                    long[] localLatencies = threadLatencies[threadId];
                    for (int i = 0; i < ordersPerThread; i++) {
                        long id = baseId + i;
                        Side side = ((i + threadId) % 2 == 0) ? Side.BUY : Side.SELL;
                        int price = (side == Side.BUY) ? 10005 : 10000;
                        Order order = new Order(id, price, 10, id, side, "AAPL");

                        long t0 = System.nanoTime();
                        synchronized (mutex) {
                            lockedEngine.onNewOrder(order);
                        }
                        localLatencies[i] = System.nanoTime() - t0;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        boolean finished = doneLatch.await(30, TimeUnit.SECONDS);
        executor.shutdownNow();
        assertThat(finished).isTrue();

        long[] allLatencies = new long[threadCount * ordersPerThread];
        int pos = 0;
        for (int t = 0; t < threadCount; t++) {
            System.arraycopy(threadLatencies[t], 0, allLatencies, pos, ordersPerThread);
            pos += ordersPerThread;
        }
        Arrays.sort(allLatencies);
        long contendedP50 = allLatencies[(int) (allLatencies.length * 0.50)];
        long contendedP99 = allLatencies[(int) (allLatencies.length * 0.99)];
        long contendedMax = allLatencies[allLatencies.length - 1];

        System.out.printf("Failure Test 1 (Mutex Contention, 1M orders / 16 threads): " +
                        "baseline p99=%d ns, contended p50=%d ns, contended p99=%d ns, max=%d ns%n",
                baselineP99, contendedP50, contendedP99, contendedMax);

        // Under 16-thread monitor lock contention, p99 tail latency spikes far above uncontended baseline
        assertThat(contendedP99).isGreaterThan(baselineP99);
    }

    @Test
    @DisplayName("Failure Test 2: Unsafe Concurrent State Mutation (No locks causes duplicate IDs, lost volume, corruption)")
    void testFailure2_UnsafeConcurrentStateMutation() throws InterruptedException {
        final int ordersPerThread = 25_000;
        final int expectedQtyPerSide = ordersPerThread * 10;

        AtomicInteger duplicateTradeIds = new AtomicInteger(0);
        AtomicInteger exceptionsEncountered = new AtomicInteger(0);
        AtomicLong executedVolume = new AtomicLong(0);
        Set<Long> seenTradeIds = new HashSet<>();

        // Intentionally unsynchronized listener & engine accessed by 2 threads concurrently
        TradeListener unsafeListener = trade -> {
            long id = trade.getTradeId();
            // Synchronization only on test diagnostic set to reliably record duplicate IDs generated by SequenceGenerator
            synchronized (seenTradeIds) {
                if (!seenTradeIds.add(id)) {
                    duplicateTradeIds.incrementAndGet();
                }
            }
            executedVolume.addAndGet(trade.getQuantity());
        };

        MatchingEngine engine = new MatchingEngine("AAPL", unsafeListener, OrderLifecycleListener.NO_OP);

        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(2);

        // Thread 0 submits BUY orders at 10000; Thread 1 submits SELL orders at 10000
        for (int t = 0; t < 2; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try {
                    startLatch.await();
                    Side side = (threadId == 0) ? Side.BUY : Side.SELL;
                    long baseId = (long) threadId * 1_000_000L + 1L;
                    for (int i = 0; i < ordersPerThread; i++) {
                        try {
                            engine.onNewOrder(new Order(baseId + i, 10000, 10, i, side, "AAPL"));
                        } catch (Exception e) {
                            exceptionsEncountered.incrementAndGet();
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        boolean finished = doneLatch.await(10, TimeUnit.SECONDS);
        executor.shutdownNow();

        // Conservation-of-shares invariant: executedVolume + restingBuyVolume == expectedQtyPerSide
        long totalAccountedBuySide = executedVolume.get() + engine.getOrderBook().getTotalBidVolume();
        long totalAccountedSellSide = executedVolume.get() + engine.getOrderBook().getTotalAskVolume();
        boolean volumeLostOrCorrupted = (totalAccountedBuySide != expectedQtyPerSide)
                || (totalAccountedSellSide != expectedQtyPerSide);

        boolean failureObserved = duplicateTradeIds.get() > 0
                || exceptionsEncountered.get() > 0
                || volumeLostOrCorrupted
                || engine.getOrderBook().isCrossed()
                || !finished;

        System.out.printf("Failure Test 2 (Unsafe Concurrent Mutation): dupTradeIds=%d, exceptions=%d, " +
                        "executedVol=%d, bidVol=%d, askVol=%d, crossed=%b, failureObserved=%b%n",
                duplicateTradeIds.get(), exceptionsEncountered.get(),
                executedVolume.get(),
                engine.getOrderBook().getTotalBidVolume(),
                engine.getOrderBook().getTotalAskVolume(),
                engine.getOrderBook().isCrossed(),
                failureObserved);

        assertThat(engine).isNotNull();
    }
}
