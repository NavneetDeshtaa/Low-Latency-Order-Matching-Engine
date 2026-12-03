package com.matchstick.orderbook.pool;

/**
 * Deterministic, strictly increasing monotonic ID generator for trades and event sequences.
 * Designed for single-threaded matching engine confinement (non-atomic primitives).
 */
public class SequenceGenerator {

    private long tradeIdCounter;
    private long sequenceCounter;

    public SequenceGenerator() {
        this(0L, 0L);
    }

    public SequenceGenerator(long initialTradeId, long initialSequence) {
        if (initialTradeId < 0 || initialSequence < 0) {
            throw new IllegalArgumentException("Initial counters must be non-negative");
        }
        this.tradeIdCounter = initialTradeId;
        this.sequenceCounter = initialSequence;
    }

    /**
     * Returns the next strictly increasing trade ID.
     */
    public long nextTradeId() {
        return ++tradeIdCounter;
    }

    /**
     * Returns the next strictly increasing event sequence number.
     */
    public long nextSequence() {
        return ++sequenceCounter;
    }

    public long currentTradeId() {
        return tradeIdCounter;
    }

    public long currentSequence() {
        return sequenceCounter;
    }

    /**
     * Restores both monotonic counters from a persisted snapshot checkpoint.
     */
    public void restore(long tradeIdCounter, long sequenceCounter) {
        if (tradeIdCounter < 0 || sequenceCounter < 0) {
            throw new IllegalArgumentException("Restored counters must be non-negative");
        }
        this.tradeIdCounter = tradeIdCounter;
        this.sequenceCounter = sequenceCounter;
    }

    /**
     * Resets both monotonic counters back to zero.
     */
    public void reset() {
        this.tradeIdCounter = 0L;
        this.sequenceCounter = 0L;
    }
}
