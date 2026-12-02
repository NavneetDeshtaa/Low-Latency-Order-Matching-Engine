package com.matchstick.orderbook.engine;

import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class OrderBookTest {

    private OrderBook book;

    @BeforeEach
    void setUp() {
        book = new OrderBook("AAPL");
    }

    @Test
    @DisplayName("Verify bestBid() returns highest price and bestAsk() returns lowest price across varied price points")
    void testBestBidAndBestAsk() {
        // Add bids at $100.00, $101.50, $99.00
        book.addOrder(new Order(1L, 10000, 10, System.nanoTime(), Side.BUY, "AAPL"));
        book.addOrder(new Order(2L, 10150, 15, System.nanoTime(), Side.BUY, "AAPL"));
        book.addOrder(new Order(3L, 9900, 20, System.nanoTime(), Side.BUY, "AAPL"));

        // Add asks at $105.00, $103.50, $106.00
        book.addOrder(new Order(4L, 10500, 12, System.nanoTime(), Side.SELL, "AAPL"));
        book.addOrder(new Order(5L, 10350, 18, System.nanoTime(), Side.SELL, "AAPL"));
        book.addOrder(new Order(6L, 10600, 30, System.nanoTime(), Side.SELL, "AAPL"));

        // Invariant: bestBid is the highest buy price ($101.50 = 10150)
        assertThat(book.bestBid()).isEqualTo(10150);

        // Invariant: bestAsk is the lowest sell price ($103.50 = 10350)
        assertThat(book.bestAsk()).isEqualTo(10350);

        // Assert standard market invariant: bestBid < bestAsk
        assertThat(book.bestBid()).isLessThan(book.bestAsk());
        assertThat(book.isCrossed()).isFalse();
        book.assertInvariants();

        // Check ladder depth
        assertThat(book.getBidDepth()).isEqualTo(3);
        assertThat(book.getAskDepth()).isEqualTo(3);
        assertThat(book.getTotalBidVolume()).isEqualTo(10 + 15 + 20);
        assertThat(book.getTotalAskVolume()).isEqualTo(12 + 18 + 30);
    }

    @Test
    @DisplayName("Add two orders at exact same price: verify first submitted sits at the front (FIFO)")
    void testPriceTimePriorityFIFO() {
        long t1 = System.nanoTime();
        long t2 = t1 + 1000;

        Order firstOrder = new Order(101L, 10000, 50, t1, Side.BUY, "AAPL");
        Order secondOrder = new Order(102L, 10000, 75, t2, Side.BUY, "AAPL");

        book.addOrder(firstOrder);
        book.addOrder(secondOrder);

        PriceLevel level = book.getPriceLevel(Side.BUY, 10000);
        assertThat(level).isNotNull();
        assertThat(level.getOrderCount()).isEqualTo(2);
        assertThat(level.getTotalQuantity()).isEqualTo(125);

        // First submitted order is at the head
        OrderRef headRef = level.getHead();
        assertThat(headRef).isNotNull();
        assertThat(headRef.getOrder().getOrderId()).isEqualTo(101L);

        // Second submitted order is at the tail
        OrderRef tailRef = level.getTail();
        assertThat(tailRef).isNotNull();
        assertThat(tailRef.getOrder().getOrderId()).isEqualTo(102L);

        // Next pointer links first to second
        assertThat(headRef.getNext()).isSameAs(tailRef);
        assertThat(tailRef.getPrev()).isSameAs(headRef);
    }

    @Test
    @DisplayName("Cancel order in the middle: total quantity decreases and adjacent pointers remain linked")
    void testCancelMiddleOrder() {
        Order o1 = new Order(201L, 10000, 10, System.nanoTime(), Side.BUY, "AAPL");
        Order o2 = new Order(202L, 10000, 20, System.nanoTime(), Side.BUY, "AAPL");
        Order o3 = new Order(203L, 10000, 30, System.nanoTime(), Side.BUY, "AAPL");

        book.addOrder(o1);
        book.addOrder(o2);
        book.addOrder(o3);

        PriceLevel level = book.getPriceLevel(Side.BUY, 10000);
        assertThat(level.getTotalQuantity()).isEqualTo(60);
        assertThat(level.getOrderCount()).isEqualTo(3);

        // Cancel middle order (202L)
        boolean cancelled = book.cancelOrder(202L);
        assertThat(cancelled).isTrue();

        // Verify total quantity decreased by 20 to 40
        assertThat(level.getTotalQuantity()).isEqualTo(40);
        assertThat(level.getOrderCount()).isEqualTo(2);

        // Verify adjacent pointers remain linked
        OrderRef head = level.getHead();
        OrderRef tail = level.getTail();
        assertThat(head.getOrder().getOrderId()).isEqualTo(201L);
        assertThat(tail.getOrder().getOrderId()).isEqualTo(203L);
        assertThat(head.getNext()).isSameAs(tail);
        assertThat(tail.getPrev()).isSameAs(head);

        // Verify order is removed from index
        assertThat(book.getOrder(202L)).isNull();
    }

    @Test
    @DisplayName("Cancel all orders at a price level: price level is removed from ladder")
    void testPriceLevelRemovedWhenEmpty() {
        book.addOrder(new Order(301L, 10500, 10, System.nanoTime(), Side.SELL, "AAPL"));
        book.addOrder(new Order(302L, 10600, 15, System.nanoTime(), Side.SELL, "AAPL"));

        assertThat(book.getAskDepth()).isEqualTo(2);
        assertThat(book.bestAsk()).isEqualTo(10500);

        // Cancel order at 10500
        book.cancelOrder(301L);

        // Price level 10500 should be completely pruned
        assertThat(book.getPriceLevel(Side.SELL, 10500)).isNull();
        assertThat(book.getAskDepth()).isEqualTo(1);
        // Best ask now shifts to next level 10600
        assertThat(book.bestAsk()).isEqualTo(10600);

        // Cancel last order
        book.cancelOrder(302L);
        assertThat(book.getAskDepth()).isZero();
        assertThat(book.bestAsk()).isEqualTo(-1);
    }

    @Test
    @DisplayName("Direct O(1) cancel on non-existent order returns false")
    void testCancelNonExistentOrder() {
        boolean result = book.cancelOrder(999999L);
        assertThat(result).isFalse();
    }

    @Test
    @DisplayName("Duplicate orderId is rejected")
    void testDuplicateOrderIdRejected() {
        Order o1 = new Order(401L, 10000, 10, System.nanoTime(), Side.BUY, "AAPL");
        Order o2 = new Order(401L, 10100, 20, System.nanoTime(), Side.BUY, "AAPL");

        assertThat(book.addOrder(o1)).isTrue();
        assertThat(book.addOrder(o2)).isFalse();
        assertThat(book.getOrderCount()).isEqualTo(1);
    }

    @Test
    @DisplayName("Query book depth snapshots (getBidLevels / getAskLevels)")
    void testDepthQueries() {
        book.addOrder(new Order(1L, 9800, 10, System.nanoTime(), Side.BUY, "AAPL"));
        book.addOrder(new Order(2L, 9900, 20, System.nanoTime(), Side.BUY, "AAPL"));
        book.addOrder(new Order(3L, 9700, 30, System.nanoTime(), Side.BUY, "AAPL"));

        List<PriceLevel> bidLevels = book.getBidLevels(2);
        assertThat(bidLevels).hasSize(2);
        // Sorted descending: 9900 first, then 9800
        assertThat(bidLevels.get(0).getPrice()).isEqualTo(9900);
        assertThat(bidLevels.get(1).getPrice()).isEqualTo(9800);

        book.addOrder(new Order(4L, 10200, 15, System.nanoTime(), Side.SELL, "AAPL"));
        book.addOrder(new Order(5L, 10100, 25, System.nanoTime(), Side.SELL, "AAPL"));

        List<PriceLevel> askLevels = book.getAskLevels(5);
        assertThat(askLevels).hasSize(2);
        // Sorted ascending: 10100 first, then 10200
        assertThat(askLevels.get(0).getPrice()).isEqualTo(10100);
        assertThat(askLevels.get(1).getPrice()).isEqualTo(10200);
    }

    @Test
    @DisplayName("Order model supports reset() for object pooling")
    void testOrderPoolingReset() {
        Order order = new Order(501L, 10000, 100, 123456789L, Side.BUY, "AAPL");
        assertThat(order.getOrderId()).isEqualTo(501L);

        order.reset();
        assertThat(order.getOrderId()).isZero();
        assertThat(order.getPrice()).isZero();
        assertThat(order.getQuantity()).isZero();
        assertThat(order.getTimestamp()).isZero();
        assertThat(order.getSide()).isNull();
        assertThat(order.getInstrumentId()).isNull();

        order.reset(502L, 20000, 50, 987654321L, Side.SELL, "MSFT");
        assertThat(order.getOrderId()).isEqualTo(502L);
        assertThat(order.getPrice()).isEqualTo(20000);
        assertThat(order.getQuantity()).isEqualTo(50);
        assertThat(order.getTimestamp()).isEqualTo(987654321L);
        assertThat(order.getSide()).isEqualTo(Side.SELL);
        assertThat(order.getInstrumentId()).isEqualTo("MSFT");
    }
}
