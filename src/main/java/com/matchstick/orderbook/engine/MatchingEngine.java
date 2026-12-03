package com.matchstick.orderbook.engine;

import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;
import com.matchstick.orderbook.model.Trade;
import com.matchstick.orderbook.pool.SequenceGenerator;
import com.matchstick.orderbook.pool.TradePool;

import java.util.Objects;

/**
 * Single-threaded continuous double-auction matching engine.
 * <p>
 * Executes crossing taker orders immediately against resting maker liquidity
 * using price-time priority and maker price improvement, while reusing
 * pre-allocated {@link Trade} instances from {@link TradePool} to keep the
 * matching hot path allocation-free.
 */
public class MatchingEngine {

    private static final String REJECT_NULL_ORDER = "Order cannot be null";
    private static final String REJECT_NON_POSITIVE_PRICE = "Price must be positive";
    private static final String REJECT_NON_POSITIVE_QUANTITY = "Quantity must be positive";
    private static final String REJECT_NULL_SIDE = "Side cannot be null";
    private static final String REJECT_INSTRUMENT_MISMATCH = "Instrument ID mismatch";
    private static final String REJECT_DUPLICATE_ORDER_ID = "Duplicate order ID";

    private final OrderBook orderBook;
    private final TradePool tradePool;
    private final SequenceGenerator sequenceGenerator;
    private final TradeListener tradeListener;
    private final OrderLifecycleListener lifecycleListener;
    private boolean useSystemClockForTrades;

    public MatchingEngine(String instrumentId) {
        this(new OrderBook(instrumentId), new TradePool(), new SequenceGenerator(),
                TradeListener.NO_OP, OrderLifecycleListener.NO_OP);
    }

    public MatchingEngine(String instrumentId, TradeListener tradeListener, OrderLifecycleListener lifecycleListener) {
        this(new OrderBook(instrumentId), new TradePool(), new SequenceGenerator(),
                tradeListener, lifecycleListener);
    }

    public MatchingEngine(OrderBook orderBook,
                          TradePool tradePool,
                          SequenceGenerator sequenceGenerator,
                          TradeListener tradeListener,
                          OrderLifecycleListener lifecycleListener) {
        this.orderBook = Objects.requireNonNull(orderBook, "OrderBook cannot be null");
        this.tradePool = Objects.requireNonNull(tradePool, "TradePool cannot be null");
        this.sequenceGenerator = Objects.requireNonNull(sequenceGenerator, "SequenceGenerator cannot be null");
        this.tradeListener = tradeListener != null ? tradeListener : TradeListener.NO_OP;
        this.lifecycleListener = lifecycleListener != null ? lifecycleListener : OrderLifecycleListener.NO_OP;
    }

    /**
     * Processes a new incoming limit order: validates, matches aggressively against
     * crossing opposite-side liquidity, and rests any unfilled remainder on the book.
     */
    public void onNewOrder(Order order) {
        if (!validateOrder(order)) {
            return;
        }

        sequenceGenerator.nextSequence();

        if (order.getSide() == Side.BUY) {
            matchBuy(order);
        } else {
            matchSell(order);
        }

        if (order.getQuantity() > 0) {
            orderBook.addOrder(order);
        } else {
            lifecycleListener.onOrderFullyFilled(order);
        }
    }

    /**
     * Matches an aggressive BUY order against resting asks until filled or price no longer crosses.
     */
    public void matchBuy(Order buyOrder) {
        match(buyOrder, true);
    }

    /**
     * Matches an aggressive SELL order against resting bids until filled or price no longer crosses.
     */
    public void matchSell(Order sellOrder) {
        match(sellOrder, false);
    }

    /**
     * Cancels a resting order by ID and emits {@link OrderLifecycleListener#onOrderCancelled(Order)}.
     *
     * @return true if the order existed and was cancelled, false otherwise
     */
    public boolean onCancel(long orderId) {
        sequenceGenerator.nextSequence();
        Order cancelled = orderBook.cancelAndGetOrder(orderId);
        if (cancelled == null) {
            return false;
        }
        lifecycleListener.onOrderCancelled(cancelled);
        return true;
    }

    private void match(Order incoming, boolean isBuy) {
        while (incoming.getQuantity() > 0) {
            PriceLevel bestOpposite = isBuy
                    ? orderBook.peekBestAskLevel()
                    : orderBook.peekBestBidLevel();
            if (bestOpposite == null) {
                break;
            }

            int makerPrice = bestOpposite.getPrice();
            boolean crosses = isBuy
                    ? incoming.getPrice() >= makerPrice
                    : incoming.getPrice() <= makerPrice;
            if (!crosses) {
                break;
            }

            while (incoming.getQuantity() > 0 && !bestOpposite.isEmpty()) {
                Order makerOrder = bestOpposite.getHead().getOrder();
                int incomingQty = incoming.getQuantity();
                int makerQty = makerOrder.getQuantity();
                int fillQty = Math.min(incomingQty, makerQty);

                long tradeId = sequenceGenerator.nextTradeId();
                long buyId = isBuy ? incoming.getOrderId() : makerOrder.getOrderId();
                long sellId = isBuy ? makerOrder.getOrderId() : incoming.getOrderId();

                long tradeTimestamp = useSystemClockForTrades
                        ? System.nanoTime()
                        : incoming.getTimestamp();

                Trade trade = tradePool.borrow(
                        tradeId,
                        buyId,
                        sellId,
                        makerPrice, // Maker price improvement
                        fillQty,
                        tradeTimestamp
                );

                incoming.setQuantity(incomingQty - fillQty);

                if (fillQty == makerQty) {
                    orderBook.removeHeadOrder(bestOpposite);
                    makerOrder.setQuantity(0);
                    tradeListener.onTrade(trade);
                    lifecycleListener.onOrderFullyFilled(makerOrder);
                } else {
                    bestOpposite.reduceHeadQuantity(fillQty);
                    tradeListener.onTrade(trade);
                }
            }
        }
    }

    private boolean validateOrder(Order order) {
        if (order == null) {
            lifecycleListener.onOrderRejected(null, REJECT_NULL_ORDER);
            return false;
        }
        if (order.getPrice() <= 0) {
            lifecycleListener.onOrderRejected(order, REJECT_NON_POSITIVE_PRICE);
            return false;
        }
        if (order.getQuantity() <= 0) {
            lifecycleListener.onOrderRejected(order, REJECT_NON_POSITIVE_QUANTITY);
            return false;
        }
        if (order.getSide() == null) {
            lifecycleListener.onOrderRejected(order, REJECT_NULL_SIDE);
            return false;
        }
        if (!Objects.equals(orderBook.getInstrumentId(), order.getInstrumentId())) {
            lifecycleListener.onOrderRejected(order, REJECT_INSTRUMENT_MISMATCH);
            return false;
        }
        if (orderBook.containsOrder(order.getOrderId())) {
            lifecycleListener.onOrderRejected(order, REJECT_DUPLICATE_ORDER_ID);
            return false;
        }
        return true;
    }

    public OrderBook getOrderBook() {
        return orderBook;
    }

    public TradePool getTradePool() {
        return tradePool;
    }

    public SequenceGenerator getSequenceGenerator() {
        return sequenceGenerator;
    }

    /**
     * Controls whether trade execution timestamps are deterministic (from incoming order timestamp, default)
     * or non-deterministic (from {@link System#nanoTime()}, demonstrating replay divergence).
     */
    public void setUseSystemClockForTrades(boolean useSystemClockForTrades) {
        this.useSystemClockForTrades = useSystemClockForTrades;
    }

    public boolean isUseSystemClockForTrades() {
        return useSystemClockForTrades;
    }
}
