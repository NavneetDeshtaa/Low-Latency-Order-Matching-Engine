package com.matchstick.orderbook.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ModelTest {

    @Test
    @DisplayName("Trade record correctly encapsulates execution details")
    void testTradeModel() {
        long now = System.nanoTime();
        Trade trade = new Trade(1001L, 101L, 201L, 10500, 50, now);

        assertThat(trade.getTradeId()).isEqualTo(1001L);
        assertThat(trade.getBuyOrderId()).isEqualTo(101L);
        assertThat(trade.getSellOrderId()).isEqualTo(201L);
        assertThat(trade.getPrice()).isEqualTo(10500);
        assertThat(trade.getQuantity()).isEqualTo(50);
        assertThat(trade.getTimestamp()).isEqualTo(now);

        Trade sameTrade = new Trade(1001L, 101L, 201L, 10500, 50, now);
        assertThat(trade).isEqualTo(sameTrade);
        assertThat(trade.hashCode()).isEqualTo(sameTrade.hashCode());
    }

    @Test
    @DisplayName("Side opposite logic is correct")
    void testSideOpposite() {
        assertThat(Side.BUY.opposite()).isEqualTo(Side.SELL);
        assertThat(Side.SELL.opposite()).isEqualTo(Side.BUY);
    }
}
