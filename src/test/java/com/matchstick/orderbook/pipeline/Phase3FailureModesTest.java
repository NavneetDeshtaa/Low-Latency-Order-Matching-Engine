package com.matchstick.orderbook.pipeline;

import com.matchstick.orderbook.engine.MatchingEngine;
import com.matchstick.orderbook.engine.OrderBook;
import com.matchstick.orderbook.engine.OrderLifecycleListener;
import com.matchstick.orderbook.engine.TradeListener;
import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Demonstrates the known architectural bottlenecks and failure modes of Phase 3:
 * 1. Ingress Queue Overflow Under Burst Traffic (32 concurrent threads without backpressure).
 * 2. Process Termination Data Loss (100,000 orders + 25,000 trades wiped on forcible JVM termination).
 */
class Phase3FailureModesTest {

    @Test
    @DisplayName("Failure Test 1: Ingress Queue Overflow Under Burst Traffic (32 threads without backpressure)")
    void testFailure1_IngressQueueOverflowWithoutBackpressure() throws InterruptedException {
        final int threadCount = 32;
        final int ordersPerThread = 2_000;
        final int totalAttempted = threadCount * ordersPerThread; // 64,000 burst
        final int smallQueueCapacity = 256;

        MatchingEventHandler handler = new MatchingEventHandler(new MatchingEngine("AAPL"));
        DisruptorEventProcessor processor = new DisruptorEventProcessor("AAPL", 1024, handler);
        // Intentionally do NOT start the drain thread yet during burst (or saturate a small MPSC queue)
        // to simulate burst arrival outpacing single-thread drain without backpressure handling.
        IngressPublisher publisher = new IngressPublisher("AAPL", smallQueueCapacity, processor);

        ExecutorService burstPool = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(threadCount);
        AtomicLong clientAccepted = new AtomicLong(0);
        AtomicLong clientDropped = new AtomicLong(0);

        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            burstPool.submit(() -> {
                try {
                    startLatch.await();
                    long baseId = (long) threadId * ordersPerThread + 1L;
                    for (int i = 0; i < ordersPerThread; i++) {
                        long id = baseId + i;
                        Order order = new Order(id, 10000 + (i % 10), 10, id, Side.BUY, "AAPL");
                        // Submit WITHOUT backpressure handling
                        if (publisher.trySubmitNewOrder(order)) {
                            clientAccepted.incrementAndGet();
                        } else {
                            clientDropped.incrementAndGet();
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
        burstPool.shutdownNow();
        assertThat(finished).isTrue();

        // Drain whatever made it into the queue
        processor.start();
        publisher.start();
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (handler.getProcessedCount() < clientAccepted.get() && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
        } finally {
            publisher.shutdown();
            processor.shutdown();
        }

        System.out.printf("Failure Test 1 (MPSC Overflow Without Backpressure): attempted=%d, accepted=%d, dropped=%d, processed=%d%n",
                totalAttempted, clientAccepted.get(), publisher.getDroppedCount(), handler.getProcessedCount());

        // Queue overflowed, dropping orders and desynchronizing client submitted total from engine processed total
        assertThat(publisher.getDroppedCount()).isGreaterThan(0);
        assertThat(clientDropped.get()).isEqualTo(publisher.getDroppedCount());
        assertThat(handler.getProcessedCount()).isLessThan(totalAttempted);
    }

    @Test
    @DisplayName("Failure Test 2: Process Termination Data Loss (100,000 orders + 25,000 trades wiped on kill)")
    void testFailure2_ProcessTerminationDataLoss() throws Exception {
        String javaBin = System.getProperty("java.home") + File.separator + "bin" + File.separator + "java";
        String classpath = System.getProperty("java.class.path");

        ProcessBuilder pb = new ProcessBuilder(
                javaBin,
                "-cp", classpath,
                VolatileCrashProcessRunner.class.getName()
        );
        pb.redirectErrorStream(true);
        Process child = pb.start();

        String readyLine = null;
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(child.getInputStream()))) {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.startsWith("READY ")) {
                    readyLine = line;
                    break;
                }
            }
            // Forcibly terminate the JVM process while 50,000 resting orders & 25,000 trades live in memory
            child.destroyForcibly();
            child.waitFor(5, TimeUnit.SECONDS);
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
            }
        }

        assertThat(readyLine)
                .isNotNull()
                .contains("ordersProcessed=100000")
                .contains("trades=25000")
                .contains("resting=50000");

        // Upon reboot, creating a new EnginePartition has zero persistence/audit log to replay from
        EnginePartition recoveredPartition = new EnginePartition(
                "AAPL", TradeListener.NO_OP, OrderLifecycleListener.NO_OP);
        OrderBook recoveredBook = recoveredPartition.getOrderBook();

        System.out.printf("Failure Test 2 (JVM Crash Data Loss): pre-crash=[%s], post-reboot restingOrders=%d%n",
                readyLine, recoveredBook.getOrderCount());

        assertThat(recoveredBook.getOrderCount()).isZero();
        assertThat(recoveredBook.getTotalAskVolume()).isZero();
        assertThat(recoveredBook.getTotalBidVolume()).isZero();
    }
}
