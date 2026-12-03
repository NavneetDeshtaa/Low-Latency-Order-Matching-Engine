package com.matchstick.orderbook.gateway;

import com.matchstick.orderbook.model.Side;

/**
 * Reusable, zero-allocation container holding fields parsed by {@link FixMessageParser}.
 */
public class ParsedFixMessage {

    private char msgType;
    private long clOrdId;
    private long origClOrdId;
    private int price;
    private int quantity;
    private Side side;

    private CharSequence source;
    private int symbolStart;
    private int symbolEnd;

    private boolean hasMsgType;
    private boolean hasClOrdId;
    private boolean hasOrigClOrdId;
    private boolean hasSymbol;
    private boolean hasPrice;
    private boolean hasQuantity;
    private boolean hasSide;

    private boolean malformed;
    private String errorReason;

    public void reset() {
        this.msgType = '\0';
        this.clOrdId = 0L;
        this.origClOrdId = 0L;
        this.price = 0;
        this.quantity = 0;
        this.side = null;
        this.source = null;
        this.symbolStart = 0;
        this.symbolEnd = 0;
        this.hasMsgType = false;
        this.hasClOrdId = false;
        this.hasOrigClOrdId = false;
        this.hasSymbol = false;
        this.hasPrice = false;
        this.hasQuantity = false;
        this.hasSide = false;
        this.malformed = false;
        this.errorReason = null;
    }

    /**
     * Zero-allocation comparison against a known instrument symbol.
     */
    public boolean symbolEquals(String target) {
        if (!hasSymbol || target == null || source == null) {
            return false;
        }
        int len = symbolEnd - symbolStart;
        if (len != target.length()) {
            return false;
        }
        for (int i = 0; i < len; i++) {
            if (source.charAt(symbolStart + i) != target.charAt(i)) {
                return false;
            }
        }
        return true;
    }

    public String getSymbol() {
        if (!hasSymbol || source == null) {
            return "";
        }
        return source.subSequence(symbolStart, symbolEnd).toString();
    }

    public char getMsgType() {
        return msgType;
    }

    void setMsgType(char msgType) {
        this.msgType = msgType;
        this.hasMsgType = true;
    }

    public long getClOrdId() {
        return clOrdId;
    }

    void setClOrdId(long clOrdId) {
        this.clOrdId = clOrdId;
        this.hasClOrdId = true;
    }

    public long getOrigClOrdId() {
        return origClOrdId;
    }

    void setOrigClOrdId(long origClOrdId) {
        this.origClOrdId = origClOrdId;
        this.hasOrigClOrdId = true;
    }

    public int getPrice() {
        return price;
    }

    void setPrice(int price) {
        this.price = price;
        this.hasPrice = true;
    }

    public int getQuantity() {
        return quantity;
    }

    void setQuantity(int quantity) {
        this.quantity = quantity;
        this.hasQuantity = true;
    }

    public Side getSide() {
        return side;
    }

    void setSide(Side side) {
        this.side = side;
        this.hasSide = true;
    }

    void setSymbolRange(CharSequence source, int start, int end) {
        this.source = source;
        this.symbolStart = start;
        this.symbolEnd = end;
        this.hasSymbol = (end > start);
    }

    public boolean hasMsgType() {
        return hasMsgType;
    }

    public boolean hasClOrdId() {
        return hasClOrdId;
    }

    public boolean hasOrigClOrdId() {
        return hasOrigClOrdId;
    }

    public boolean hasSymbol() {
        return hasSymbol;
    }

    public boolean hasPrice() {
        return hasPrice;
    }

    public boolean hasQuantity() {
        return hasQuantity;
    }

    public boolean hasSide() {
        return hasSide;
    }

    public boolean isMalformed() {
        return malformed;
    }

    public String getErrorReason() {
        return errorReason;
    }

    void markMalformed(String reason) {
        this.malformed = true;
        if (this.errorReason == null) {
            this.errorReason = reason;
        }
    }
}
