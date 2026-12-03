package com.matchstick.orderbook.engine;

import com.matchstick.orderbook.model.Trade;

/**
 * Callback interface delivering completed trade executions from the {@link MatchingEngine}.
 * <p>
 * Note: The {@link Trade} instance passed to {@link #onTrade(Trade)} is borrowed from
 * {@link com.matchstick.orderbook.pool.TradePool}. Implementations that retain trade data
 * asynchronously must copy its primitive fields immediately.
 */
@FunctionalInterface
public interface TradeListener {

    TradeListener NO_OP = trade -> { };

    void onTrade(Trade trade);
}
