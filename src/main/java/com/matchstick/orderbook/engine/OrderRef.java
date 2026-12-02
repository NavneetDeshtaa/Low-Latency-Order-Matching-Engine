package com.matchstick.orderbook.engine;

import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;

/**
 * Metadata container and doubly-linked list node holding an order reference,
 * price, side, and a direct pointer to its parent PriceLevel for O(1) unlinking.
 */
public class OrderRef {

    private Order order;
    private int price;
    private Side side;
    private PriceLevel parent;
    OrderRef prev;
    OrderRef next;

    public OrderRef() {
    }

    public OrderRef(Order order, int price, Side side, PriceLevel parent) {
        this.order = order;
        this.price = price;
        this.side = side;
        this.parent = parent;
    }

    public Order getOrder() {
        return order;
    }

    public void setOrder(Order order) {
        this.order = order;
    }

    public int getPrice() {
        return price;
    }

    public void setPrice(int price) {
        this.price = price;
    }

    public Side getSide() {
        return side;
    }

    public void setSide(Side side) {
        this.side = side;
    }

    public PriceLevel getParent() {
        return parent;
    }

    public void setParent(PriceLevel parent) {
        this.parent = parent;
    }

    public OrderRef getPrev() {
        return prev;
    }

    public void setPrev(OrderRef prev) {
        this.prev = prev;
    }

    public OrderRef getNext() {
        return next;
    }

    public void setNext(OrderRef next) {
        this.next = next;
    }

    public void clear() {
        this.order = null;
        this.parent = null;
        this.prev = null;
        this.next = null;
    }

    @Override
    public String toString() {
        return "OrderRef{" +
                "orderId=" + (order != null ? order.getOrderId() : "null") +
                ", price=" + price +
                ", side=" + side +
                ", hasParent=" + (parent != null) +
                '}';
    }
}
