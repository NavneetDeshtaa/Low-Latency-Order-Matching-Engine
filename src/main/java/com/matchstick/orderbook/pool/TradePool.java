package com.matchstick.orderbook.pool;

import com.matchstick.orderbook.model.Trade;

/**
 * Pre-allocated circular ring of reusable {@link Trade} instances.
 * Eliminates heap allocation and GC churn on the matching engine hot path.
 * <p>
 * Note: Designed for single-threaded engine confinement. Downstream listeners that
 * retain trade records beyond the ring capacity must copy primitive fields out of
 * the borrowed instance before the ring wraps around.
 */
public class TradePool {

    public static final int DEFAULT_CAPACITY = 4096;

    private final Trade[] ring;
    private final int capacity;
    private int cursor;
    private long borrowCount;

    public TradePool() {
        this(DEFAULT_CAPACITY);
    }

    public TradePool(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("TradePool capacity must be positive, got: " + capacity);
        }
        this.capacity = capacity;
        this.ring = new Trade[capacity];
        for (int i = 0; i < capacity; i++) {
            this.ring[i] = new Trade();
        }
        this.cursor = 0;
        this.borrowCount = 0L;
    }

    /**
     * Borrows the next pre-allocated {@link Trade} instance from the circular ring,
     * resetting all fields in-place with zero heap allocations.
     */
    public Trade borrow() {
        Trade trade = ring[cursor];
        trade.reset();
        advanceCursor();
        return trade;
    }

    /**
     * Borrows the next pre-allocated {@link Trade} instance and populates it in-place
     * with zero heap allocations.
     */
    public Trade borrow(long tradeId, long buyOrderId, long sellOrderId, int price, int quantity, long timestamp) {
        Trade trade = ring[cursor];
        trade.reset(tradeId, buyOrderId, sellOrderId, price, quantity, timestamp);
        advanceCursor();
        return trade;
    }

    private void advanceCursor() {
        cursor++;
        if (cursor == capacity) {
            cursor = 0;
        }
        borrowCount++;
    }

    public int getCapacity() {
        return capacity;
    }

    public long getBorrowCount() {
        return borrowCount;
    }
}
