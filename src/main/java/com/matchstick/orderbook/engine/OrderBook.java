package com.matchstick.orderbook.engine;

import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;
import it.unimi.dsi.fastutil.ints.Int2ObjectRBTreeMap;
import it.unimi.dsi.fastutil.ints.IntComparators;
import it.unimi.dsi.fastutil.longs.Long2ObjectMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * In-Memory Limit Order Book (LOB) tracking bids and asks across discrete price levels.
 * <p>
 * Key characteristics:
 * 1. Asks Ladder: Sorted ascending (lowest sell price first).
 * 2. Bids Ladder: Sorted descending (highest buy price first).
 * 3. Order Index: Primitive map (orderId -> OrderRef) using Fastutil for zero-boxing O(1) lookups.
 * 4. PriceLevel Queue: Doubly-linked FIFO list of resting orders at identical price ticks.
 * 5. O(1) direct order cancellations via direct OrderRef node pointers.
 * 6. Phase 1 characteristics: Passive order placement without match execution (crossing orders resting directly).
 */
public class OrderBook {

    private final String instrumentId;

    // Asks Ladder: Sorted ascending (lowest sell price has highest priority)
    private final Int2ObjectRBTreeMap<PriceLevel> asks;

    // Bids Ladder: Sorted descending (highest buy price has highest priority)
    private final Int2ObjectRBTreeMap<PriceLevel> bids;

    // Fastutil primitive-specialized hash map: primitive long orderId -> OrderRef (zero boxing)
    private final Long2ObjectMap<OrderRef> orderIndex;

    public OrderBook(String instrumentId) {
        this.instrumentId = instrumentId;
        this.asks = new Int2ObjectRBTreeMap<>(IntComparators.NATURAL_COMPARATOR);
        this.bids = new Int2ObjectRBTreeMap<>(IntComparators.OPPOSITE_COMPARATOR);
        this.orderIndex = new Long2ObjectOpenHashMap<>();
    }

    public String getInstrumentId() {
        return instrumentId;
    }

    /**
     * Adds an order passively to the book.
     * Orders at the same price level are queued in strict FIFO arrival order.
     *
     * @param order the order to add
     * @return true if added successfully, false if an order with the same ID already exists
     */
    public boolean addOrder(Order order) {
        if (order == null) {
            throw new IllegalArgumentException("Order cannot be null");
        }
        if (order.getPrice() <= 0) {
            throw new IllegalArgumentException("Price must be positive, got: " + order.getPrice());
        }
        if (order.getQuantity() <= 0) {
            throw new IllegalArgumentException("Quantity must be positive, got: " + order.getQuantity());
        }
        if (order.getSide() == null) {
            throw new IllegalArgumentException("Order side cannot be null");
        }

        long orderId = order.getOrderId();
        if (orderIndex.containsKey(orderId)) {
            return false;
        }

        Int2ObjectRBTreeMap<PriceLevel> ladder = (order.getSide() == Side.BUY) ? bids : asks;
        int price = order.getPrice();

        PriceLevel level = ladder.get(price);
        if (level == null) {
            level = new PriceLevel(price, order.getSide());
            ladder.put(price, level);
        }

        OrderRef ref = new OrderRef(order, price, order.getSide(), level);
        level.append(ref);
        orderIndex.put(orderId, ref);

        return true;
    }

    /**
     * Cancels an order directly by ID in O(1) time.
     * Uses the primitive map to locate the OrderRef and splices it out of its PriceLevel doubly-linked list.
     *
     * @param orderId the ID of the order to cancel
     * @return true if the order was found and cancelled, false otherwise
     */
    public boolean cancelOrder(long orderId) {
        return cancelAndGetOrder(orderId) != null;
    }

    /**
     * Cancels an order directly by ID in O(1) time and returns the cancelled Order instance.
     *
     * @param orderId the ID of the order to cancel
     * @return the cancelled Order, or null if not found
     */
    public Order cancelAndGetOrder(long orderId) {
        OrderRef ref = orderIndex.remove(orderId);
        if (ref == null) {
            return null;
        }

        Order order = ref.getOrder();
        PriceLevel level = ref.getParent();
        if (level != null) {
            level.unlink(ref);
            if (level.isEmpty()) {
                Int2ObjectRBTreeMap<PriceLevel> ladder = (ref.getSide() == Side.BUY) ? bids : asks;
                ladder.remove(ref.getPrice());
            }
        }
        ref.clear();

        return order;
    }

    /**
     * Pops and removes the head resting order from the specified PriceLevel in O(1) time
     * with zero heap allocations, pruning the level from the ladder if it becomes empty.
     *
     * @param level the PriceLevel whose head order was completely filled
     * @return the removed head Order, or null if the level was empty
     */
    public Order removeHeadOrder(PriceLevel level) {
        if (level == null || level.isEmpty()) {
            return null;
        }
        OrderRef ref = level.popHead();
        if (ref == null) {
            return null;
        }
        Order order = ref.getOrder();
        orderIndex.remove(order.getOrderId());
        if (level.isEmpty()) {
            Int2ObjectRBTreeMap<PriceLevel> ladder = (level.getSide() == Side.BUY) ? bids : asks;
            ladder.remove(level.getPrice());
        }
        ref.clear();
        return order;
    }

    public boolean containsOrder(long orderId) {
        return orderIndex.containsKey(orderId);
    }

    /**
     * Returns the best (highest) bid price.
     *
     * @return highest bid price, or -1 if no bids exist
     */
    public int bestBid() {
        if (bids.isEmpty()) {
            return -1;
        }
        return bids.firstIntKey();
    }

    /**
     * Returns the best (lowest) ask price.
     *
     * @return lowest ask price, or -1 if no asks exist
     */
    public int bestAsk() {
        if (asks.isEmpty()) {
            return -1;
        }
        return asks.firstIntKey();
    }

    /**
     * Returns the best bid PriceLevel without Optional allocation, or null if empty.
     */
    public PriceLevel peekBestBidLevel() {
        if (bids.isEmpty()) {
            return null;
        }
        return bids.get(bids.firstIntKey());
    }

    /**
     * Returns the best ask PriceLevel without Optional allocation, or null if empty.
     */
    public PriceLevel peekBestAskLevel() {
        if (asks.isEmpty()) {
            return null;
        }
        return asks.get(asks.firstIntKey());
    }

    /**
     * Returns the best bid PriceLevel.
     */
    public Optional<PriceLevel> bestBidLevel() {
        return Optional.ofNullable(peekBestBidLevel());
    }

    /**
     * Returns the best ask PriceLevel.
     */
    public Optional<PriceLevel> bestAskLevel() {
        return Optional.ofNullable(peekBestAskLevel());
    }

    public boolean hasBids() {
        return !bids.isEmpty();
    }

    public boolean hasAsks() {
        return !asks.isEmpty();
    }

    /**
     * Returns the OrderRef for a given orderId in O(1) time.
     */
    public OrderRef getOrder(long orderId) {
        return orderIndex.get(orderId);
    }

    /**
     * Returns the PriceLevel for a given side and price, or null if empty.
     */
    public PriceLevel getPriceLevel(Side side, int price) {
        Int2ObjectRBTreeMap<PriceLevel> ladder = (side == Side.BUY) ? bids : asks;
        return ladder.get(price);
    }

    /**
     * Returns the number of distinct price levels on the bid side.
     */
    public int getBidDepth() {
        return bids.size();
    }

    /**
     * Returns the number of distinct price levels on the ask side.
     */
    public int getAskDepth() {
        return asks.size();
    }

    /**
     * Returns the total resting volume across all bid levels.
     */
    public int getTotalBidVolume() {
        int volume = 0;
        for (PriceLevel level : bids.values()) {
            volume += level.getTotalQuantity();
        }
        return volume;
    }

    /**
     * Returns the total resting volume across all ask levels.
     */
    public int getTotalAskVolume() {
        int volume = 0;
        for (PriceLevel level : asks.values()) {
            volume += level.getTotalQuantity();
        }
        return volume;
    }

    /**
     * Returns the total number of resting orders across both sides.
     */
    public int getOrderCount() {
        return orderIndex.size();
    }

    /**
     * Checks if the book is crossed (bestBid >= bestAsk when both exist).
     * In Phase 1, without a matching engine, crossing orders are passively queued,
     * which causes the book to enter a crossed state.
     */
    public boolean isCrossed() {
        if (hasBids() && hasAsks()) {
            return bestBid() >= bestAsk();
        }
        return false;
    }

    /**
     * Asserts the fundamental market invariant: Best Bid Price < Best Ask Price.
     *
     * @throws CrossedBookException if the book is crossed
     */
    public void assertInvariants() {
        if (isCrossed()) {
            throw new CrossedBookException(bestBid(), bestAsk());
        }
    }

    /**
     * Returns up to maxDepth price levels from the bid ladder (highest price first).
     */
    public List<PriceLevel> getBidLevels(int maxDepth) {
        if (bids.isEmpty() || maxDepth <= 0) {
            return Collections.emptyList();
        }
        List<PriceLevel> levels = new ArrayList<>(Math.min(maxDepth, bids.size()));
        int count = 0;
        for (PriceLevel level : bids.values()) {
            levels.add(level);
            if (++count >= maxDepth) {
                break;
            }
        }
        return levels;
    }

    /**
     * Returns up to maxDepth price levels from the ask ladder (lowest price first).
     */
    public List<PriceLevel> getAskLevels(int maxDepth) {
        if (asks.isEmpty() || maxDepth <= 0) {
            return Collections.emptyList();
        }
        List<PriceLevel> levels = new ArrayList<>(Math.min(maxDepth, asks.size()));
        int count = 0;
        for (PriceLevel level : asks.values()) {
            levels.add(level);
            if (++count >= maxDepth) {
                break;
            }
        }
        return levels;
    }
}
