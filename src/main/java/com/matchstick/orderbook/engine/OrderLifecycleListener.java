package com.matchstick.orderbook.engine;

import com.matchstick.orderbook.model.Order;

/**
 * Callback interface emitting order lifecycle notifications from the {@link MatchingEngine}.
 */
public interface OrderLifecycleListener {

    OrderLifecycleListener NO_OP = new OrderLifecycleListener() { };

    default void onOrderCancelled(Order order) {
    }

    default void onOrderFullyFilled(Order order) {
    }

    default void onOrderRejected(Order order, String reason) {
    }
}
