package com.matchstick.orderbook.engine;

import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PriceLevelTest {

    private Order createOrder(long id, int price, int qty) {
        return new Order(id, price, qty, System.nanoTime(), Side.BUY, "AAPL");
    }

    @Test
    @DisplayName("PriceLevel appends orders to tail in strict FIFO order and updates totalQuantity")
    void testAppendFIFO() {
        PriceLevel level = new PriceLevel(10000, Side.BUY);
        assertThat(level.isEmpty()).isTrue();
        assertThat(level.getTotalQuantity()).isZero();
        assertThat(level.getOrderCount()).isZero();

        Order o1 = createOrder(1L, 10000, 10);
        Order o2 = createOrder(2L, 10000, 25);
        Order o3 = createOrder(3L, 10000, 15);

        OrderRef ref1 = new OrderRef(o1, 10000, Side.BUY, null);
        OrderRef ref2 = new OrderRef(o2, 10000, Side.BUY, null);
        OrderRef ref3 = new OrderRef(o3, 10000, Side.BUY, null);

        level.append(ref1);
        level.append(ref2);
        level.append(ref3);

        assertThat(level.isEmpty()).isFalse();
        assertThat(level.getOrderCount()).isEqualTo(3);
        assertThat(level.getTotalQuantity()).isEqualTo(50);

        // FIFO verification
        assertThat(level.getHead()).isSameAs(ref1);
        assertThat(level.getTail()).isSameAs(ref3);
        assertThat(ref1.getNext()).isSameAs(ref2);
        assertThat(ref2.getNext()).isSameAs(ref3);
        assertThat(ref3.getPrev()).isSameAs(ref2);
        assertThat(ref2.getPrev()).isSameAs(ref1);
    }

    @Test
    @DisplayName("PriceLevel popHead removes orders from front in FIFO order")
    void testPopHead() {
        PriceLevel level = new PriceLevel(10000, Side.BUY);
        OrderRef ref1 = new OrderRef(createOrder(1L, 10000, 10), 10000, Side.BUY, null);
        OrderRef ref2 = new OrderRef(createOrder(2L, 10000, 20), 10000, Side.BUY, null);

        level.append(ref1);
        level.append(ref2);

        OrderRef popped1 = level.popHead();
        assertThat(popped1).isSameAs(ref1);
        assertThat(level.getOrderCount()).isEqualTo(1);
        assertThat(level.getTotalQuantity()).isEqualTo(20);
        assertThat(level.getHead()).isSameAs(ref2);
        assertThat(level.getTail()).isSameAs(ref2);

        OrderRef popped2 = level.popHead();
        assertThat(popped2).isSameAs(ref2);
        assertThat(level.isEmpty()).isTrue();
        assertThat(level.getTotalQuantity()).isZero();
        assertThat(level.getHead()).isNull();
        assertThat(level.getTail()).isNull();

        assertThat(level.popHead()).isNull();
    }

    @Test
    @DisplayName("PriceLevel unlinks order in the middle: pointers stay linked and totalQuantity updates")
    void testUnlinkMiddle() {
        PriceLevel level = new PriceLevel(10000, Side.BUY);
        OrderRef ref1 = new OrderRef(createOrder(1L, 10000, 10), 10000, Side.BUY, null);
        OrderRef ref2 = new OrderRef(createOrder(2L, 10000, 20), 10000, Side.BUY, null);
        OrderRef ref3 = new OrderRef(createOrder(3L, 10000, 30), 10000, Side.BUY, null);

        level.append(ref1);
        level.append(ref2);
        level.append(ref3);

        // Unlink middle order (ref2)
        level.unlink(ref2);

        assertThat(level.getOrderCount()).isEqualTo(2);
        assertThat(level.getTotalQuantity()).isEqualTo(40);
        assertThat(level.getHead()).isSameAs(ref1);
        assertThat(level.getTail()).isSameAs(ref3);
        assertThat(ref1.getNext()).isSameAs(ref3);
        assertThat(ref3.getPrev()).isSameAs(ref1);

        // Ensure unlinked node has cleared references
        assertThat(ref2.getPrev()).isNull();
        assertThat(ref2.getNext()).isNull();
        assertThat(ref2.getParent()).isNull();
    }

    @Test
    @DisplayName("PriceLevel unlinks head or tail correctly")
    void testUnlinkHeadAndTail() {
        PriceLevel level = new PriceLevel(10000, Side.BUY);
        OrderRef ref1 = new OrderRef(createOrder(1L, 10000, 10), 10000, Side.BUY, null);
        OrderRef ref2 = new OrderRef(createOrder(2L, 10000, 20), 10000, Side.BUY, null);

        level.append(ref1);
        level.append(ref2);

        // Unlink head
        level.unlink(ref1);
        assertThat(level.getHead()).isSameAs(ref2);
        assertThat(level.getTail()).isSameAs(ref2);
        assertThat(level.getTotalQuantity()).isEqualTo(20);

        // Unlink remaining (which is both head and tail)
        level.unlink(ref2);
        assertThat(level.isEmpty()).isTrue();
        assertThat(level.getHead()).isNull();
        assertThat(level.getTail()).isNull();
        assertThat(level.getTotalQuantity()).isZero();
    }

    @Test
    @DisplayName("Cannot unlink an OrderRef belonging to another PriceLevel")
    void testUnlinkForeignNode() {
        PriceLevel level1 = new PriceLevel(10000, Side.BUY);
        PriceLevel level2 = new PriceLevel(10001, Side.BUY);

        OrderRef ref1 = new OrderRef(createOrder(1L, 10000, 10), 10000, Side.BUY, null);
        level1.append(ref1);

        assertThatThrownBy(() -> level2.unlink(ref1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not belong to this PriceLevel");
    }
}
