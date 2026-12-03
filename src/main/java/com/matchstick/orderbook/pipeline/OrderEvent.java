package com.matchstick.orderbook.pipeline;

import com.lmax.disruptor.EventFactory;
import com.matchstick.orderbook.model.Order;

/**
 * Pre-allocated slot in the LMAX Disruptor ring buffer.
 * Carries the sequence ID, event type ({@link OrderEventType}), and order/cancel payload.
 */
public class OrderEvent {

    public static final EventFactory<OrderEvent> FACTORY = OrderEvent::new;

    private long sequenceId;
    private OrderEventType eventType;
    private Order order;
    private long orderId;

    public void setNewOrder(long sequenceId, Order order) {
        this.sequenceId = sequenceId;
        this.eventType = OrderEventType.NEW_ORDER;
        this.order = order;
        this.orderId = order != null ? order.getOrderId() : 0L;
    }

    public void setCancel(long sequenceId, long orderId) {
        this.sequenceId = sequenceId;
        this.eventType = OrderEventType.CANCEL;
        this.order = null;
        this.orderId = orderId;
    }

    public void clear() {
        this.sequenceId = 0L;
        this.eventType = null;
        this.order = null;
        this.orderId = 0L;
    }

    public long getSequenceId() {
        return sequenceId;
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
