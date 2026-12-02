package com.matchstick.orderbook.model;

/**
 * Represents the order side in financial markets.
 */
public enum Side {
    BUY,
    SELL;

    public Side opposite() {
        return this == BUY ? SELL : BUY;
    }
}
