package com.matchstick.orderbook.gateway;

import com.matchstick.orderbook.model.Side;

/**
 * Single-pass FIX 4.2 tag-value parser operating directly on character indices
 * without regular expressions, {@code String.split()}, or intermediate string allocations.
 * <p>
 * Supported delimiters: {@code '|'} and SOH ({@code '\u0001'}).
 * Supported tags:
 * <ul>
 *     <li>35: MsgType ({@code D} = NewOrderSingle, {@code F} = OrderCancelRequest)</li>
 *     <li>11: ClOrdID (positive long)</li>
 *     <li>41: OrigClOrdID (optional cancel target long)</li>
 *     <li>55: Symbol</li>
 *     <li>44: Price (positive integer ticks/cents)</li>
 *     <li>38: OrderQty (positive integer)</li>
 *     <li>54: Side ({@code 1} = Buy, {@code 2} = Sell)</li>
 * </ul>
 */
public final class FixMessageParser {

    private static final char PIPE_DELIMITER = '|';
    private static final char SOH_DELIMITER = '\u0001';

    public boolean parse(CharSequence raw, ParsedFixMessage out) {
        out.reset();
        if (raw == null) {
            out.markMalformed("Null FIX message");
            return false;
        }

        int len = raw.length();
        int i = 0;

        while (i < len) {
            // Skip delimiters and trailing whitespace/newlines
            char c = raw.charAt(i);
            if (isDelimiterOrWhitespace(c)) {
                i++;
                continue;
            }

            // Parse integer tag ID until '='
            int tag = 0;
            int tagDigits = 0;
            boolean foundEquals = false;
            while (i < len) {
                char ch = raw.charAt(i);
                if (ch == '=') {
                    foundEquals = true;
                    i++;
                    break;
                }
                if (ch < '0' || ch > '9') {
                    out.markMalformed("Invalid tag character");
                    return false;
                }
                tag = tag * 10 + (ch - '0');
                tagDigits++;
                i++;
            }

            if (!foundEquals || tagDigits == 0) {
                out.markMalformed("Malformed tag=value pair");
                return false;
            }

            // Scan value boundaries [valStart, valEnd)
            int valStart = i;
            while (i < len && !isDelimiterOrLineEnd(raw.charAt(i))) {
                i++;
            }
            int valEnd = i;

            if (valEnd == valStart) {
                out.markMalformed("Empty tag value");
                return false;
            }

            processTag(tag, raw, valStart, valEnd, out);
            if (out.isMalformed()) {
                return false;
            }
        }

        return validateRequiredTags(out);
    }

    private void processTag(int tag, CharSequence raw, int valStart, int valEnd, ParsedFixMessage out) {
        switch (tag) {
            case 35 -> {
                if (valEnd - valStart != 1) {
                    out.markMalformed("Invalid MsgType (35)");
                    return;
                }
                char msgType = raw.charAt(valStart);
                if (msgType != 'D' && msgType != 'F') {
                    out.markMalformed("Unsupported MsgType (35)");
                    return;
                }
                out.setMsgType(msgType);
            }
            case 11 -> {
                long id = parsePositiveLong(raw, valStart, valEnd);
                if (id <= 0) {
                    out.markMalformed("Invalid ClOrdID (11)");
                    return;
                }
                out.setClOrdId(id);
            }
            case 41 -> {
                long origId = parsePositiveLong(raw, valStart, valEnd);
                if (origId <= 0) {
                    out.markMalformed("Invalid OrigClOrdID (41)");
                    return;
                }
                out.setOrigClOrdId(origId);
            }
            case 55 -> out.setSymbolRange(raw, valStart, valEnd);
            case 44 -> {
                int price = parsePositiveInt(raw, valStart, valEnd);
                if (price <= 0) {
                    out.markMalformed("Invalid Price (44)");
                    return;
                }
                out.setPrice(price);
            }
            case 38 -> {
                int qty = parsePositiveInt(raw, valStart, valEnd);
                if (qty <= 0) {
                    out.markMalformed("Invalid OrderQty (38)");
                    return;
                }
                out.setQuantity(qty);
            }
            case 54 -> {
                if (valEnd - valStart != 1) {
                    out.markMalformed("Invalid Side (54)");
                    return;
                }
                char sideChar = raw.charAt(valStart);
                if (sideChar == '1') {
                    out.setSide(Side.BUY);
                } else if (sideChar == '2') {
                    out.setSide(Side.SELL);
                } else {
                    out.markMalformed("Invalid Side (54)");
                }
            }
            default -> {
                // Ignore standard session/header tags (e.g., 8, 9, 10, 49, 56)
            }
        }
    }

    private boolean validateRequiredTags(ParsedFixMessage out) {
        if (!out.hasMsgType()) {
            out.markMalformed("Missing MsgType (35)");
            return false;
        }
        if (!out.hasClOrdId()) {
            out.markMalformed("Missing ClOrdID (11)");
            return false;
        }
        if (!out.hasSymbol()) {
            out.markMalformed("Missing Symbol (55)");
            return false;
        }

        if (out.getMsgType() == 'D') {
            if (!out.hasPrice()) {
                out.markMalformed("Missing Price (44)");
                return false;
            }
            if (!out.hasQuantity()) {
                out.markMalformed("Missing OrderQty (38)");
                return false;
            }
            if (!out.hasSide()) {
                out.markMalformed("Missing Side (54)");
                return false;
            }
        }
        return true;
    }

    private static long parsePositiveLong(CharSequence raw, int start, int end) {
        if (start >= end) {
            return -1L;
        }
        long val = 0L;
        for (int i = start; i < end; i++) {
            char ch = raw.charAt(i);
            if (ch < '0' || ch > '9') {
                return -1L;
            }
            int digit = ch - '0';
            if (val > (Long.MAX_VALUE - digit) / 10L) {
                return -1L;
            }
            val = val * 10L + digit;
        }
        return val > 0L ? val : -1L;
    }

    private static int parsePositiveInt(CharSequence raw, int start, int end) {
        long val = parsePositiveLong(raw, start, end);
        if (val <= 0L || val > Integer.MAX_VALUE) {
            return -1;
        }
        return (int) val;
    }

    private static boolean isDelimiterOrWhitespace(char c) {
        return c == PIPE_DELIMITER || c == SOH_DELIMITER || c == '\r' || c == '\n' || c == ' ' || c == '\t';
    }

    private static boolean isDelimiterOrLineEnd(char c) {
        return c == PIPE_DELIMITER || c == SOH_DELIMITER || c == '\r' || c == '\n';
    }
}
