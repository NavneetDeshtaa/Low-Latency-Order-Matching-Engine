package com.matchstick.orderbook.model;

import java.util.Objects;

/**
 * Execution record capturing trade execution details between matching buy and sell orders.
 */
public class Trade {

    private long tradeId;
    private long buyOrderId;
    private long sellOrderId;
    private int price; // Fixed-point execution price
    private int quantity; // Executed quantity
    private long timestamp; // Nanoseconds execution timestamp

    public Trade() {
    }

    public Trade(long tradeId, long buyOrderId, long sellOrderId, int price, int quantity, long timestamp) {
        this.tradeId = tradeId;
        this.buyOrderId = buyOrderId;
        this.sellOrderId = sellOrderId;
        this.price = price;
        this.quantity = quantity;
        this.timestamp = timestamp;
    }

    /**
     * Resets all fields to default values for object pool reuse.
     */
    public void reset() {
        this.tradeId = 0L;
        this.buyOrderId = 0L;
        this.sellOrderId = 0L;
        this.price = 0;
        this.quantity = 0;
        this.timestamp = 0L;
    }

    /**
     * Populates all fields in-place for zero-allocation object pool reuse.
     */
    public void reset(long tradeId, long buyOrderId, long sellOrderId, int price, int quantity, long timestamp) {
        this.tradeId = tradeId;
        this.buyOrderId = buyOrderId;
        this.sellOrderId = sellOrderId;
        this.price = price;
        this.quantity = quantity;
        this.timestamp = timestamp;
    }

    public long getTradeId() {
        return tradeId;
    }

    public void setTradeId(long tradeId) {
        this.tradeId = tradeId;
    }

    public long getBuyOrderId() {
        return buyOrderId;
    }

    public void setBuyOrderId(long buyOrderId) {
        this.buyOrderId = buyOrderId;
    }

    public long getSellOrderId() {
        return sellOrderId;
    }

    public void setSellOrderId(long sellOrderId) {
        this.sellOrderId = sellOrderId;
    }

    public int getPrice() {
        return price;
    }

    public void setPrice(int price) {
        this.price = price;
    }

    public int getQuantity() {
        return quantity;
    }

    public void setQuantity(int quantity) {
        this.quantity = quantity;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Trade trade = (Trade) o;
        return tradeId == trade.tradeId &&
                buyOrderId == trade.buyOrderId &&
                sellOrderId == trade.sellOrderId &&
                price == trade.price &&
                quantity == trade.quantity &&
                timestamp == trade.timestamp;
    }

    @Override
    public int hashCode() {
        return Objects.hash(tradeId, buyOrderId, sellOrderId, price, quantity, timestamp);
    }

    @Override
    public String toString() {
        return "Trade{" +
                "tradeId=" + tradeId +
                ", buyOrderId=" + buyOrderId +
                ", sellOrderId=" + sellOrderId +
                ", price=" + price +
                ", quantity=" + quantity +
                ", timestamp=" + timestamp +
                '}';
    }
}
