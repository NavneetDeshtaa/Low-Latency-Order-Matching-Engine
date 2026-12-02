package com.matchstick.orderbook.engine;

/**
 * Thrown when the book invariant (bestBid < bestAsk) is violated,
 * e.g., when aggressive orders are added without a matching engine in Phase 1.
 */
public class CrossedBookException extends IllegalStateException {

    private final int bestBid;
    private final int bestAsk;

    public CrossedBookException(int bestBid, int bestAsk) {
        super(String.format("Crossed book invariant violated: Best Bid (%d) >= Best Ask (%d)", bestBid, bestAsk));
        this.bestBid = bestBid;
        this.bestAsk = bestAsk;
    }

    public int getBestBid() {
        return bestBid;
    }

    public int getBestAsk() {
        return bestAsk;
    }
}
