package com.matchstick.orderbook.persistence;

import com.matchstick.orderbook.model.Side;
import com.matchstick.orderbook.pipeline.OrderEventType;

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * Compact fixed-width binary serializer for event and trade write-ahead logs.
 * <p>
 * Event record layout (35 bytes):
 * <pre>
 * [0]      magic byte   (0x4D)
 * [1]      record type  (1 = NEW_ORDER, 2 = CANCEL)
 * [2..9]   sequenceId   (long)
 * [10..17] orderId      (long)
 * [18..21] price        (int)
 * [22..25] quantity     (int)
 * [26]     side         (1 = BUY, 2 = SELL, 0 = NONE)
 * [27..34] timestamp    (long)
 * </pre>
 * <p>
 * Trade record layout (42 bytes):
 * <pre>
 * [0]      magic byte   (0x4D)
 * [1]      record type  (3 = TRADE)
 * [2..9]   tradeId      (long)
 * [10..17] buyOrderId   (long)
 * [18..25] sellOrderId  (long)
 * [26..29] price        (int)
 * [30..33] quantity     (int)
 * [34..41] timestamp    (long)
 * </pre>
 */
public final class BinaryLogSerializer {

    public static final byte MAGIC_BYTE = 0x4D; // 'M'
    public static final byte TYPE_NEW_ORDER = 1;
    public static final byte TYPE_CANCEL = 2;
    public static final byte TYPE_TRADE = 3;

    public static final byte SIDE_NONE = 0;
    public static final byte SIDE_BUY = 1;
    public static final byte SIDE_SELL = 2;

    public static final int EVENT_RECORD_SIZE = 35;
    public static final int TRADE_RECORD_SIZE = 42;

    private BinaryLogSerializer() {
    }

    public static void serializeEvent(ByteBuffer buffer,
                                      OrderEventType eventType,
                                      long sequenceId,
                                      long orderId,
                                      int price,
                                      int quantity,
                                      Side side,
                                      long timestamp) {
        byte typeByte = (eventType == OrderEventType.NEW_ORDER) ? TYPE_NEW_ORDER : TYPE_CANCEL;
        byte sideByte = encodeSide(side);

        buffer.put(MAGIC_BYTE);
        buffer.put(typeByte);
        buffer.putLong(sequenceId);
        buffer.putLong(orderId);
        buffer.putInt(price);
        buffer.putInt(quantity);
        buffer.put(sideByte);
        buffer.putLong(timestamp);
    }

    public static LoggedEventRecord deserializeEvent(ByteBuffer buffer) throws IOException {
        if (buffer.remaining() < EVENT_RECORD_SIZE) {
            throw new EOFException("Truncated event record: remaining=" + buffer.remaining());
        }

        byte magic = buffer.get();
        if (magic != MAGIC_BYTE) {
            throw new IOException(String.format("Invalid magic byte in event log: 0x%02X", magic));
        }

        byte typeByte = buffer.get();
        OrderEventType eventType = switch (typeByte) {
            case TYPE_NEW_ORDER -> OrderEventType.NEW_ORDER;
            case TYPE_CANCEL -> OrderEventType.CANCEL;
            default -> throw new IOException("Unknown event record type: " + typeByte);
        };

        long sequenceId = buffer.getLong();
        long orderId = buffer.getLong();
        int price = buffer.getInt();
        int quantity = buffer.getInt();
        byte sideByte = buffer.get();
        Side side = decodeSide(sideByte);
        long timestamp = buffer.getLong();

        return new LoggedEventRecord(eventType, sequenceId, orderId, price, quantity, side, timestamp);
    }

    public static void serializeTrade(ByteBuffer buffer,
                                      long tradeId,
                                      long buyOrderId,
                                      long sellOrderId,
                                      int price,
                                      int quantity,
                                      long timestamp) {
        buffer.put(MAGIC_BYTE);
        buffer.put(TYPE_TRADE);
        buffer.putLong(tradeId);
        buffer.putLong(buyOrderId);
        buffer.putLong(sellOrderId);
        buffer.putInt(price);
        buffer.putInt(quantity);
        buffer.putLong(timestamp);
    }

    public static LoggedTradeRecord deserializeTrade(ByteBuffer buffer) throws IOException {
        if (buffer.remaining() < TRADE_RECORD_SIZE) {
            throw new EOFException("Truncated trade record: remaining=" + buffer.remaining());
        }

        byte magic = buffer.get();
        if (magic != MAGIC_BYTE) {
            throw new IOException(String.format("Invalid magic byte in trade log: 0x%02X", magic));
        }

        byte typeByte = buffer.get();
        if (typeByte != TYPE_TRADE) {
            throw new IOException("Expected TRADE record type (3), got: " + typeByte);
        }

        long tradeId = buffer.getLong();
        long buyOrderId = buffer.getLong();
        long sellOrderId = buffer.getLong();
        int price = buffer.getInt();
        int quantity = buffer.getInt();
        long timestamp = buffer.getLong();

        return new LoggedTradeRecord(tradeId, buyOrderId, sellOrderId, price, quantity, timestamp);
    }

    private static byte encodeSide(Side side) {
        if (side == null) {
            return SIDE_NONE;
        }
        return (side == Side.BUY) ? SIDE_BUY : SIDE_SELL;
    }

    private static Side decodeSide(byte sideByte) throws IOException {
        return switch (sideByte) {
            case SIDE_NONE -> null;
            case SIDE_BUY -> Side.BUY;
            case SIDE_SELL -> Side.SELL;
            default -> throw new IOException("Unknown side byte: " + sideByte);
        };
    }
}
