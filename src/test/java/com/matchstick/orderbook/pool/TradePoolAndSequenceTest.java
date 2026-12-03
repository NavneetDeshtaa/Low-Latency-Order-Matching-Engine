package com.matchstick.orderbook.pool;

import com.matchstick.orderbook.model.Trade;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TradePoolAndSequenceTest {

    @Test
    @DisplayName("TradePool pre-allocates fixed ring and reuses Trade instances circularly")
    void testTradePoolCircularReuse() {
        TradePool pool = new TradePool(3);
        assertThat(pool.getCapacity()).isEqualTo(3);
        assertThat(pool.getBorrowCount()).isZero();

        Trade t1 = pool.borrow(1L, 10L, 20L, 10000, 5, 100L);
        Trade t2 = pool.borrow(2L, 11L, 21L, 10100, 6, 200L);
        Trade t3 = pool.borrow(3L, 12L, 22L, 10200, 7, 300L);

        assertThat(t1).isNotSameAs(t2);
        assertThat(t2).isNotSameAs(t3);
        assertThat(pool.getBorrowCount()).isEqualTo(3);

        // Next borrow wraps around to the exact same object instance as t1
        Trade t4 = pool.borrow();
        assertThat(t4).isSameAs(t1);
        assertThat(t4.getTradeId()).isZero();
        assertThat(t4.getPrice()).isZero();
        assertThat(t4.getQuantity()).isZero();
        assertThat(pool.getBorrowCount()).isEqualTo(4);
    }

    @Test
    @DisplayName("TradePool rejects non-positive capacity")
    void testTradePoolInvalidCapacity() {
        assertThatThrownBy(() -> new TradePool(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TradePool(-5))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("SequenceGenerator produces deterministic strictly monotonic IDs")
    void testSequenceGeneratorMonotonic() {
        SequenceGenerator gen = new SequenceGenerator();
        assertThat(gen.currentTradeId()).isZero();
        assertThat(gen.currentSequence()).isZero();

        assertThat(gen.nextTradeId()).isEqualTo(1L);
        assertThat(gen.nextTradeId()).isEqualTo(2L);
        assertThat(gen.nextSequence()).isEqualTo(1L);
        assertThat(gen.nextSequence()).isEqualTo(2L);
        assertThat(gen.nextSequence()).isEqualTo(3L);

        assertThat(gen.currentTradeId()).isEqualTo(2L);
        assertThat(gen.currentSequence()).isEqualTo(3L);

        gen.reset();
        assertThat(gen.currentTradeId()).isZero();
        assertThat(gen.currentSequence()).isZero();
        assertThat(gen.nextTradeId()).isEqualTo(1L);
    }
}
