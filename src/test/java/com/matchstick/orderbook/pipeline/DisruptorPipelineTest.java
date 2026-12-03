package com.matchstick.orderbook.pipeline;

import com.matchstick.orderbook.engine.OrderBook;
import com.matchstick.orderbook.engine.OrderLifecycleListener;
import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DisruptorPipelineTest {

    @Test
    @DisplayName("Concurrent Ingress & Zero-Loss Invariant: 8 threads x 10,000 orders across AAPL & BTC")
    void testConcurrentIngressAndZeroLossAcrossPartitions() throws InterruptedException {
        final int threadCount = 8;
        final int ordersPerThread = 10_000;
        final int totalExpectedEvents = threadCount * ordersPerThread; // 80,000
        final int expectedPerPartition = totalExpectedEvents / 2;     // 40,000 each

        AtomicLong aaplTrades = new AtomicLong(0);
        AtomicLong btcTrades = new AtomicLong(0);
        Set<String> aaplConsumerThreads = ConcurrentHashMap.newKeySet();
        Set<String> btcConsumerThreads = ConcurrentHashMap.newKeySet();

        OrderRouter router = new OrderRouter();
        EnginePartition aapl = router.registerPartition(
                "AAPL",
                trade -> {
                    aaplTrades.incrementAndGet();
                    aaplConsumerThreads.add(Thread.currentThread().getName());
                },
                OrderLifecycleListener.NO_OP
        );
        EnginePartition btc = router.registerPartition(
                "BTC",
                trade -> {
                    btcTrades.incrementAndGet();
                    btcConsumerThreads.add(Thread.currentThread().getName());
                },
                OrderLifecycleListener.NO_OP
        );

        assertThat(aapl.getEventProcessor().getBufferSize()).isEqualTo(65_536);
        assertThat(btc.getEventProcessor().getBufferSize()).isEqualTo(65_536);

        router.startAll();
        try {
            ExecutorService producers = Executors.newFixedThreadPool(threadCount);
            CountDownLatch startLatch = new CountDownLatch(1);
            CountDownLatch doneLatch = new CountDownLatch(threadCount);

            for (int t = 0; t < threadCount; t++) {
                final int threadId = t;
                producers.submit(() -> {
                    try {
                        startLatch.await();
                        long baseId = (long) threadId * ordersPerThread + 1L;
                        for (int i = 0; i < ordersPerThread; i++) {
                            long orderId = baseId + i;
                            String symbol = (i % 2 == 0) ? "AAPL" : "BTC";
                            // Non-crossing buy/sell orders (bids at 9900, asks at 10100) plus periodic crossing trades
                            Side side = ((i / 2) % 2 == 0) ? Side.BUY : Side.SELL;
                            int price = (side == Side.BUY) ? 9900 + (i % 5) : 10100 + (i % 5);
                            if (i % 10 == 0 || i % 10 == 1) {
                                // Crossing order to exercise matching inside both AAPL and BTC partitions
                                price = 10000;
                            }
                            router.routeNewOrder(new Order(orderId, price, 10, orderId, side, symbol));
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        doneLatch.countDown();
                    }
                });
            }

            startLatch.countDown();
            boolean producersDone = doneLatch.await(15, TimeUnit.SECONDS);
            producers.shutdownNow();
            assertThat(producersDone).isTrue();

            assertThat(aapl.awaitProcessed(expectedPerPartition, 10_000)).isTrue();
            assertThat(btc.awaitProcessed(expectedPerPartition, 10_000)).isTrue();
        } finally {
            router.shutdownAll();
        }

        // Verify zero-loss across ingress, single-writer publisher, and Disruptor consumer
        assertThat(aapl.getIngressPublisher().getDroppedCount()).isZero();
        assertThat(btc.getIngressPublisher().getDroppedCount()).isZero();
        assertThat(aapl.getIngressPublisher().getPublishedCount()).isEqualTo(expectedPerPartition);
        assertThat(btc.getIngressPublisher().getPublishedCount()).isEqualTo(expectedPerPartition);
        assertThat(aapl.getProcessedEventCount()).isEqualTo(expectedPerPartition);
        assertThat(btc.getProcessedEventCount()).isEqualTo(expectedPerPartition);
        assertThat(aapl.getProcessedEventCount() + btc.getProcessedEventCount()).isEqualTo(totalExpectedEvents);

        // Verify partitions operated independently on dedicated matching threads
        assertThat(aaplConsumerThreads).containsExactly("matching-engine-AAPL");
        assertThat(btcConsumerThreads).containsExactly("matching-engine-BTC");
        assertThat(aaplTrades.get()).isGreaterThan(0);
        assertThat(btcTrades.get()).isGreaterThan(0);

        // Verify book invariants hold after concurrent ingestion
        OrderBook aaplBook = aapl.getOrderBook();
        OrderBook btcBook = btc.getOrderBook();
        aaplBook.assertInvariants();
        btcBook.assertInvariants();
        assertThat(aaplBook.getOrderCount()).isGreaterThan(0);
        assertThat(btcBook.getOrderCount()).isGreaterThan(0);
    }

    @Test
    @DisplayName("OrderRouter dispatches NEW_ORDER and CANCEL events end-to-end")
    void testNewOrderMatchAndCancelThroughPipeline() {
        AtomicInteger tradeCount = new AtomicInteger(0);
        AtomicInteger lastTradePrice = new AtomicInteger(0);
        AtomicInteger cancelledCount = new AtomicInteger(0);

        OrderRouter router = new OrderRouter();
        EnginePartition aapl = router.registerPartition(
                "AAPL",
                trade -> {
                    tradeCount.incrementAndGet();
                    lastTradePrice.set(trade.getPrice());
                },
                new OrderLifecycleListener() {
                    @Override
                    public void onOrderCancelled(Order order) {
                        cancelledCount.incrementAndGet();
                    }
                }
        );

        router.startAll();
        try {
            router.routeNewOrder(new Order(1L, 10000, 10, 1L, Side.SELL, "AAPL"));
            router.routeNewOrder(new Order(2L, 10200, 10, 2L, Side.SELL, "AAPL"));
            router.routeNewOrder(new Order(3L, 10500, 10, 3L, Side.BUY, "AAPL")); // Matches order 1 at 10000
            router.routeCancel(aapl.getInstrumentId(), 2L);                        // Cancels order 2

            assertThat(aapl.awaitProcessed(4L, 5_000)).isTrue();
        } finally {
            router.shutdownAll();
        }

        assertThat(tradeCount.get()).isEqualTo(1);
        assertThat(lastTradePrice.get()).isEqualTo(10000);
        assertThat(cancelledCount.get()).isEqualTo(1);
        assertThat(aapl.getOrderBook().getOrderCount()).isZero();
    }

    @Test
    @DisplayName("DisruptorEventProcessor validates power-of-two ring buffer sizes")
    void testInvalidRingBufferSizeRejected() {
        assertThatThrownBy(() -> new EnginePartition(
                "AAPL", null, null, 1024, 1000))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("power of 2");
    }
}
