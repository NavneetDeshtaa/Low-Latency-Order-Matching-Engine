package com.matchstick.orderbook.model;

import java.util.Objects;

/**
 * Flat order model with primitive fields to minimize heap allocation and GC churn.
 * Represents fixed-point price in ticks or cents.
 */
public class Order {

    private long orderId;
    private int price; // Fixed-point: integer cents or ticks
    private int quantity;
    private long timestamp; // Nanoseconds timestamp
    private Side side;
    private String instrumentId;

    public Order() {
    }

    public Order(long orderId, int price, int quantity, long timestamp, Side side, String instrumentId) {
        this.orderId = orderId;
        this.price = price;
        this.quantity = quantity;
        this.timestamp = timestamp;
        this.side = side;
        this.instrumentId = instrumentId;
    }

    /**
     * Resets state for future object pool reuse.
     */
    public void reset() {
        this.orderId = 0L;
        this.price = 0;
        this.quantity = 0;
        this.timestamp = 0L;
        this.side = null;
        this.instrumentId = null;
    }

    /**
     * Reconfigures the order instance with new parameters (useful for object pooling).
     */
    public void reset(long orderId, int price, int quantity, long timestamp, Side side, String instrumentId) {
        this.orderId = orderId;
        this.price = price;
        this.quantity = quantity;
        this.timestamp = timestamp;
        this.side = side;
        this.instrumentId = instrumentId;
    }

    public long getOrderId() {
        return orderId;
    }

    public void setOrderId(long orderId) {
        this.orderId = orderId;
    }

    public int getPrice() {
        return price;
    }

    public void setPrice(int price) {
        this.price = price;
    }

    public int getQuantity() {
        return quantity;
    }

    public void setQuantity(int quantity) {
        this.quantity = quantity;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public Side getSide() {
        return side;
    }

    public void setSide(Side side) {
        this.side = side;
    }

    public String getInstrumentId() {
        return instrumentId;
    }

    public void setInstrumentId(String instrumentId) {
        this.instrumentId = instrumentId;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Order order = (Order) o;
        return orderId == order.orderId &&
                price == order.price &&
                quantity == order.quantity &&
                timestamp == order.timestamp &&
                side == order.side &&
                Objects.equals(instrumentId, order.instrumentId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(orderId, price, quantity, timestamp, side, instrumentId);
    }

    @Override
    public String toString() {
        return "Order{" +
                "orderId=" + orderId +
                ", price=" + price +
                ", quantity=" + quantity +
                ", timestamp=" + timestamp +
                ", side=" + side +
                ", instrumentId='" + instrumentId + '\'' +
                '}';
    }
}
