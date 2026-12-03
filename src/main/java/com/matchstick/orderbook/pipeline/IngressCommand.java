package com.matchstick.orderbook.pipeline;

import com.matchstick.orderbook.model.Order;

/**
 * Lightweight command envelope submitted through the Agrona MPSC ingress queue.
 */
public final class IngressCommand {

    private final OrderEventType eventType;
    private final Order order;
    private final long orderId;

    private IngressCommand(OrderEventType eventType, Order order, long orderId) {
        this.eventType = eventType;
        this.order = order;
        this.orderId = orderId;
    }

    public static IngressCommand newOrder(Order order) {
        return new IngressCommand(OrderEventType.NEW_ORDER, order, order != null ? order.getOrderId() : 0L);
    }

    public static IngressCommand cancel(long orderId) {
        return new IngressCommand(OrderEventType.CANCEL, null, orderId);
    }

    public OrderEventType getEventType() {
        return eventType;
    }

    public Order getOrder() {
        return order;
    }

    public long getOrderId() {
        return orderId;
    }
}
