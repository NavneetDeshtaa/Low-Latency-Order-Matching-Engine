package com.matchstick.orderbook.persistence;

import com.matchstick.orderbook.model.Order;

import java.util.List;

/**
 * Deserialized point-in-time snapshot state for an {@code EnginePartition}.
 */
public record SnapshotData(
        String instrumentId,
        long lastAppliedSequence,
        long lastTradeId,
        long lastEngineSequence,
        List<Order> bidOrders,
        List<Order> askOrders
) {
}
