package com.matchstick.orderbook.pipeline;

import com.matchstick.orderbook.engine.OrderLifecycleListener;
import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Helper child-JVM main class for Phase 3 Failure Test 2 (Process Termination Data Loss).
 * Submits 100,000 orders producing 25,000 trades and 50,000 resting orders in volatile memory,
 * prints a READY status line, and waits until forcibly terminated.
 */
public class VolatileCrashProcessRunner {

    public static void main(String[] args) throws InterruptedException {
        AtomicLong tradeCount = new AtomicLong(0);
        EnginePartition partition = new EnginePartition(
                "AAPL",
                trade -> tradeCount.incrementAndGet(),
                OrderLifecycleListener.NO_OP
        );
        partition.start();

        // 1. Submit 50,000 resting SELL orders at $110.00 (non-crossing)
        long id = 1L;
        for (int i = 0; i < 50_000; i++) {
            partition.submitNewOrder(new Order(id++, 11000, 10, id, Side.SELL, "AAPL"));
        }

        // 2. Submit 25,000 resting SELL orders at $100.00
        for (int i = 0; i < 25_000; i++) {
            partition.submitNewOrder(new Order(id++, 10000, 10, id, Side.SELL, "AAPL"));
        }

        // 3. Submit 25,000 crossing BUY orders at $100.00 -> executes 25,000 trades
        for (int i = 0; i < 25_000; i++) {
            partition.submitNewOrder(new Order(id++, 10000, 10, id, Side.BUY, "AAPL"));
        }

        // Total submitted = 100,000 orders; expected trades = 25,000; resting orders = 50,000
        boolean processed = partition.awaitProcessed(100_000L, 15_000L);
        if (!processed) {
            System.err.println("Timed out waiting for 100,000 orders");
            System.exit(1);
        }

        System.out.printf("READY ordersProcessed=%d trades=%d resting=%d%n",
                partition.getProcessedEventCount(),
                tradeCount.get(),
                partition.getOrderBook().getOrderCount());
        System.out.flush();

        // Hold alive until the parent test calls destroyForcibly()
        Thread.sleep(60_000L);
    }
}
