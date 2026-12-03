package com.matchstick.orderbook.engine;

import com.matchstick.orderbook.model.Side;

/**
 * Doubly-linked FIFO queue container for resting orders at a single price level.
 * Guarantees O(1) append to tail, O(1) pop from head, and O(1) arbitrary node unlinking.
 * Tracks total aggregated resting volume at this price level.
 */
public class PriceLevel {

    private final int price;
    private final Side side;
    private int totalQuantity;
    private int orderCount;

    private OrderRef head;
    private OrderRef tail;

    public PriceLevel(int price, Side side) {
        this.price = price;
        this.side = side;
        this.totalQuantity = 0;
        this.orderCount = 0;
    }

    /**
     * Appends an order reference to the tail of the queue in O(1) time (FIFO priority).
     *
     * @param ref the order reference node to append
     */
    public void append(OrderRef ref) {
        if (ref == null) {
            throw new IllegalArgumentException("OrderRef cannot be null");
        }
        if (ref.getParent() != null && ref.getParent() != this) {
            throw new IllegalStateException("OrderRef already belongs to another PriceLevel");
        }

        ref.setParent(this);
        ref.prev = tail;
        ref.next = null;

        if (tail != null) {
            tail.next = ref;
        } else {
            head = ref;
        }
        tail = ref;

        totalQuantity += ref.getOrder().getQuantity();
        orderCount++;
    }

    /**
     * Removes and returns the order reference from the head of the queue in O(1) time.
     *
     * @return the head OrderRef, or null if the queue is empty
     */
    public OrderRef popHead() {
        if (head == null) {
            return null;
        }
        OrderRef removed = head;
        unlink(removed);
        return removed;
    }

    /**
     * Unlinks an arbitrary order reference from the queue in O(1) time.
     *
     * @param ref the order reference node to unlink
     */
    public void unlink(OrderRef ref) {
        if (ref == null) {
            return;
        }
        if (ref.getParent() != this) {
            throw new IllegalArgumentException("OrderRef does not belong to this PriceLevel");
        }

        if (ref.prev != null) {
            ref.prev.next = ref.next;
        } else {
            head = ref.next;
        }

        if (ref.next != null) {
            ref.next.prev = ref.prev;
        } else {
            tail = ref.prev;
        }

        ref.prev = null;
        ref.next = null;
        ref.setParent(null);

        totalQuantity -= ref.getOrder().getQuantity();
        orderCount--;
    }

    /**
     * Decrements the head order's remaining quantity and this level's totalQuantity
     * on a partial fill without unlinking the head node.
     *
     * @param fillQuantity positive quantity filled (must be strictly less than head order quantity)
     */
    public void reduceHeadQuantity(int fillQuantity) {
        if (head == null) {
            throw new IllegalStateException("Cannot reduce head quantity on an empty PriceLevel");
        }
        if (fillQuantity <= 0 || fillQuantity >= head.getOrder().getQuantity()) {
            throw new IllegalArgumentException(
                    "Partial fillQuantity must be in (0, headQuantity), got: " + fillQuantity);
        }
        head.getOrder().setQuantity(head.getOrder().getQuantity() - fillQuantity);
        totalQuantity -= fillQuantity;
    }

    public int getPrice() {
        return price;
    }

    public Side getSide() {
        return side;
    }

    public int getTotalQuantity() {
        return totalQuantity;
    }

    public int getOrderCount() {
        return orderCount;
    }

    public boolean isEmpty() {
        return orderCount == 0;
    }

    public OrderRef getHead() {
        return head;
    }

    public OrderRef getTail() {
        return tail;
    }

    @Override
    public String toString() {
        return "PriceLevel{" +
                "price=" + price +
                ", side=" + side +
                ", totalQuantity=" + totalQuantity +
                ", orderCount=" + orderCount +
                '}';
    }
}
