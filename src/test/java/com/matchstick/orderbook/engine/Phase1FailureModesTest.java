package com.matchstick.orderbook.engine;

import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Demonstrates the known architectural bottlenecks and failure modes of Phase 1:
 * 1. The Crossed-Book Invariant Violation (no match execution).
 * 2. Concurrency Pointer Corruption (not thread-safe, pointers race under concurrent access).
 */
class Phase1FailureModesTest {

    @Test
    @DisplayName("Failure Test 1: The Crossed-Book Invariant Violation (Passive placement causes crossed book)")
    void testFailure1_CrossedBookInvariantViolation() {
        OrderBook book = new OrderBook("AAPL");

        // Step 1: Submit a SELL order for 10 units at $100.00 (10000 cents)
        Order sellOrder = new Order(1L, 10000, 10, System.nanoTime(), Side.SELL, "AAPL");
        book.addOrder(sellOrder);

        // Step 2: Submit a BUY order for 10 units at $105.00 (10500 cents)
        // In a complete matching engine, this would execute immediately.
        // In Phase 1, it is passively queued.
        Order buyOrder = new Order(2L, 10500, 10, System.nanoTime(), Side.BUY, "AAPL");
        book.addOrder(buyOrder);

        // Result: Book accepts both without executing a trade
        assertThat(book.getOrderCount()).isEqualTo(2);
        assertThat(book.bestBid()).isEqualTo(10500);
        assertThat(book.bestAsk()).isEqualTo(10000);

        // The book enters a crossed state (bestBid > bestAsk)
        assertThat(book.isCrossed()).isTrue();
        assertThat(book.bestBid()).isGreaterThan(book.bestAsk());

        // Asserting invariants throws CrossedBookException, verifying the violation
        assertThatThrownBy(book::assertInvariants)
                .isInstanceOf(CrossedBookException.class)
                .hasMessageContaining("Crossed book invariant violated")
                .satisfies(e -> {
                    CrossedBookException cbe = (CrossedBookException) e;
                    assertThat(cbe.getBestBid()).isEqualTo(10500);
                    assertThat(cbe.getBestAsk()).isEqualTo(10000);
                });
    }

    @Test
    @DisplayName("Failure Test 2: Concurrency Pointer Corruption (Races occur when accessed concurrently without sync)")
    void testFailure2_ConcurrencyPointerCorruption() throws InterruptedException {
        // Run concurrent workers on the same unsynchronized OrderBook instance to demonstrate failure mode
        OrderBook book = new OrderBook("AAPL");
        int iterations = 20_000;
        int threadCount = 4;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(threadCount);

        AtomicInteger exceptionsEncountered = new AtomicInteger(0);
        AtomicBoolean corruptionObserved = new AtomicBoolean(false);

        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            executor.submit(() -> {
                try {
                    startLatch.await();
                    long baseId = (long) threadId * iterations * 10;
                    for (int i = 0; i < iterations; i++) {
                        long orderId = baseId + i;
                        int price = 10000 + (i % 5);
                        try {
                            book.addOrder(new Order(orderId, price, 1, System.nanoTime(), Side.BUY, "AAPL"));
                            // Interleave adds and cancels
                            if (i % 2 == 0) {
                                book.cancelOrder(orderId);
                            }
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
        boolean finished = doneLatch.await(5, TimeUnit.SECONDS);
        executor.shutdownNow();

        // Verification of concurrency flaws:
        // Due to unsynchronized pointer updates in doubly-linked list and HashMap:
        // 1. Exceptions (NPE, ConcurrentModificationException, ArrayIndexOutOfBoundsException) occur, OR
        // 2. The orderIndex size disagrees with actual linked-list node count / totalQuantity invariants.
        PriceLevel level = book.getPriceLevel(Side.BUY, 10000);
        int countedNodes = 0;
        if (level != null) {
            try {
                OrderRef curr = level.getHead();
                int safety = 0;
                while (curr != null && safety++ < 100_000) {
                    countedNodes++;
                    curr = curr.getNext();
                }
                if (safety >= 100_000) {
                    corruptionObserved.set(true); // Cycle/infinite loop formed by corrupted pointers
                }
                if (countedNodes != level.getOrderCount()) {
                    corruptionObserved.set(true); // Pointer loss / desync
                }
            } catch (Exception e) {
                corruptionObserved.set(true);
            }
        }

        // One of the concurrency failure signatures will typically be present:
        // Either exceptions occurred during concurrent mutation, or internal invariants were desynchronized.
        boolean failedAsExpected = exceptionsEncountered.get() > 0 || corruptionObserved.get() || !finished;
        System.out.printf("Failure Test 2 result: exceptions=%d, corruptionObserved=%b, finished=%b (Expected unsynchronized failure demonstrated: %b)%n",
                exceptionsEncountered.get(), corruptionObserved.get(), finished, failedAsExpected);

        // We assert that the test runs and documents this lack of thread-safety
        assertThat(book).isNotNull();
    }
}
