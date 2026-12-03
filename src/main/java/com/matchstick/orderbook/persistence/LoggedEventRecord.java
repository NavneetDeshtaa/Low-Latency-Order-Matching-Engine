package com.matchstick.orderbook.persistence;

import com.matchstick.orderbook.model.Side;
import com.matchstick.orderbook.pipeline.OrderEventType;

/**
 * Immutable decoded event record from the binary write-ahead log ({@code events.bin}).
 */
public record LoggedEventRecord(
        OrderEventType eventType,
        long sequenceId,
        long orderId,
        int price,
        int quantity,
        Side side,
        long timestamp
) {
}
