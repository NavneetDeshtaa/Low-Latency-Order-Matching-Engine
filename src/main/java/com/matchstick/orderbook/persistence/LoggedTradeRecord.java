package com.matchstick.orderbook.persistence;

import com.matchstick.orderbook.model.Trade;

/**
 * Immutable trade record used for historical binary trade logging and bit-for-bit replay comparison.
 */
public record LoggedTradeRecord(
        long tradeId,
        long buyOrderId,
        long sellOrderId,
        int price,
        int quantity,
        long timestamp
) {
    public static LoggedTradeRecord fromTrade(Trade trade) {
        return new LoggedTradeRecord(
                trade.getTradeId(),
                trade.getBuyOrderId(),
                trade.getSellOrderId(),
                trade.getPrice(),
                trade.getQuantity(),
                trade.getTimestamp()
        );
    }
}
