package com.matchstick.orderbook.pipeline;

/**
 * Event types processed by the Disruptor matching pipeline.
 */
public enum OrderEventType {
    NEW_ORDER,
    CANCEL
}
