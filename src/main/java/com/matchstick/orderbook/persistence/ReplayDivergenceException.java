package com.matchstick.orderbook.persistence;

/**
 * Thrown by {@link ReplayProcessor} when replayed execution results diverge from
 * the logged historical trades.
 */
public class ReplayDivergenceException extends IllegalStateException {

    public ReplayDivergenceException(String message) {
        super(message);
    }
}
