package com.matchstick.orderbook.gateway;

import com.matchstick.orderbook.engine.OrderLifecycleListener;
import com.matchstick.orderbook.engine.TradeListener;
import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;
import com.matchstick.orderbook.model.Trade;
import com.matchstick.orderbook.pipeline.EnginePartition;
import com.matchstick.orderbook.pipeline.OrderRouter;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * FIX 4.2 protocol gateway validating incoming pipe-delimited messages via {@link FixMessageParser},
 * routing valid orders into {@link OrderRouter}, and emitting FIX Execution Reports ({@code 35=8}):
 * <ul>
 *     <li>{@code 150=0}: New Order Confirmed</li>
 *     <li>{@code 150=2}: Trade Fill</li>
 *     <li>{@code 150=4}: Order Cancelled</li>
 *     <li>{@code 150=8}: Order Rejected</li>
 * </ul>
 */
public class FixGateway {

    private final OrderRouter orderRouter;
    private final FixMessageParser parser = new FixMessageParser();
    private final ThreadLocal<ParsedFixMessage> parsedMessagePool = ThreadLocal.withInitial(ParsedFixMessage::new);
    private final List<FixExecutionReportListener> listeners = new CopyOnWriteArrayList<>();

    private final AtomicLong acceptedCount = new AtomicLong(0);
    private final AtomicLong rejectedCount = new AtomicLong(0);

    public FixGateway(OrderRouter orderRouter) {
        this.orderRouter = Objects.requireNonNull(orderRouter, "orderRouter cannot be null");
    }

    public FixGateway(OrderRouter orderRouter, FixExecutionReportListener listener) {
        this(orderRouter);
        if (listener != null) {
            this.listeners.add(listener);
        }
    }

    public void addExecutionReportListener(FixExecutionReportListener listener) {
        if (listener != null) {
            listeners.add(listener);
        }
    }

    /**
     * Parses, validates, and routes a raw pipe-delimited FIX 4.2 message.
     *
     * @return the immediate FIX Execution Report ({@code 35=8}) confirming acceptance ({@code 150=0}),
     * pending cancel ({@code 150=6}), or rejection ({@code 150=8})
     */
    public String submitFixMessage(CharSequence rawMessage) {
        ParsedFixMessage msg = parsedMessagePool.get();
        if (!parser.parse(rawMessage, msg)) {
            rejectedCount.incrementAndGet();
            String reject = formatReject(
                    msg.hasClOrdId() ? msg.getClOrdId() : 0L,
                    msg.hasSymbol() ? msg.getSymbol() : "UNKNOWN",
                    msg.getErrorReason() != null ? msg.getErrorReason() : "Malformed FIX message"
            );
            emit(reject);
            return reject;
        }

        EnginePartition partition = resolvePartitionZeroAlloc(msg);
        if (partition == null) {
            rejectedCount.incrementAndGet();
            String reject = formatReject(msg.getClOrdId(), msg.getSymbol(), "Unknown symbol: " + msg.getSymbol());
            emit(reject);
            return reject;
        }

        String symbol = partition.getInstrumentId();

        if (msg.getMsgType() == 'D') {
            Order order = new Order(
                    msg.getClOrdId(),
                    msg.getPrice(),
                    msg.getQuantity(),
                    System.nanoTime(),
                    msg.getSide(),
                    symbol
            );
            partition.submitNewOrder(order);
            acceptedCount.incrementAndGet();

            String ack = formatNewOrderAck(
                    msg.getClOrdId(),
                    symbol,
                    msg.getPrice(),
                    msg.getQuantity(),
                    msg.getSide()
            );
            emit(ack);
            return ack;
        }

        // MsgType 'F' (OrderCancelRequest)
        long targetOrderId = msg.hasOrigClOrdId() ? msg.getOrigClOrdId() : msg.getClOrdId();
        partition.submitCancel(targetOrderId);
        acceptedCount.incrementAndGet();

        String pendingCancel = "35=8|150=6|11=" + msg.getClOrdId()
                + "|41=" + targetOrderId
                + "|55=" + symbol;
        emit(pendingCancel);
        return pendingCancel;
    }

    /**
     * Creates a {@link TradeListener} for an {@link EnginePartition} that emits {@code 35=8|150=2} fill reports.
     */
    public TradeListener createTradeListener(String symbol) {
        return trade -> onTradeExecuted(symbol, trade);
    }

    /**
     * Creates an {@link OrderLifecycleListener} for an {@link EnginePartition} emitting {@code 150=4} and {@code 150=8}.
     */
    public OrderLifecycleListener createLifecycleListener(String symbol) {
        return new OrderLifecycleListener() {
            @Override
            public void onOrderCancelled(Order order) {
                String cancelReport = "35=8|150=4|11=" + order.getOrderId()
                        + "|55=" + symbol
                        + "|38=" + order.getQuantity()
                        + "|54=" + encodeSide(order.getSide());
                emit(cancelReport);
            }

            @Override
            public void onOrderRejected(Order order, String reason) {
                rejectedCount.incrementAndGet();
                long orderId = order != null ? order.getOrderId() : 0L;
                String reject = formatReject(orderId, symbol, reason);
                emit(reject);
            }
        };
    }

    public void onTradeExecuted(String symbol, Trade trade) {
        String buyFill = "35=8|150=2|17=" + trade.getTradeId()
                + "|11=" + trade.getBuyOrderId()
                + "|55=" + symbol
                + "|31=" + trade.getPrice()
                + "|32=" + trade.getQuantity()
                + "|54=1";
        emit(buyFill);

        String sellFill = "35=8|150=2|17=" + trade.getTradeId()
                + "|11=" + trade.getSellOrderId()
                + "|55=" + symbol
                + "|31=" + trade.getPrice()
                + "|32=" + trade.getQuantity()
                + "|54=2";
        emit(sellFill);
    }

    private EnginePartition resolvePartitionZeroAlloc(ParsedFixMessage msg) {
        for (EnginePartition partition : orderRouter.getPartitions()) {
            if (msg.symbolEquals(partition.getInstrumentId())) {
                return partition;
            }
        }
        return null;
    }

    private void emit(String report) {
        for (FixExecutionReportListener listener : listeners) {
            listener.onExecutionReport(report);
        }
    }

    private static String formatNewOrderAck(long clOrdId, String symbol, int price, int qty, Side side) {
        return "35=8|150=0|11=" + clOrdId
                + "|55=" + symbol
                + "|44=" + price
                + "|38=" + qty
                + "|54=" + encodeSide(side);
    }

    private static String formatReject(long clOrdId, String symbol, String reason) {
        return "35=8|150=8|11=" + clOrdId
                + "|55=" + symbol
                + "|58=" + reason;
    }

    private static String encodeSide(Side side) {
        if (side == Side.BUY) {
            return "1";
        }
        if (side == Side.SELL) {
            return "2";
        }
        return "0";
    }

    public long getAcceptedCount() {
        return acceptedCount.get();
    }

    public long getRejectedCount() {
        return rejectedCount.get();
    }
}
