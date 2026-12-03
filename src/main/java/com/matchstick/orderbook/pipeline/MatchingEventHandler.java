package com.matchstick.orderbook.pipeline;

import com.lmax.disruptor.EventHandler;
import com.matchstick.orderbook.engine.MatchingEngine;

import java.util.Objects;

/**
 * Sole Disruptor consumer executing events sequentially on the single-threaded {@link MatchingEngine}.
 */
public class MatchingEventHandler implements EventHandler<OrderEvent> {

    private final MatchingEngine matchingEngine;
    private volatile long processedCount;

    public MatchingEventHandler(MatchingEngine matchingEngine) {
        this.matchingEngine = Objects.requireNonNull(matchingEngine, "MatchingEngine cannot be null");
    }

    @Override
    public void onEvent(OrderEvent event, long sequence, boolean endOfBatch) {
        OrderEventType type = event.getEventType();
        if (type == OrderEventType.NEW_ORDER) {
            matchingEngine.onNewOrder(event.getOrder());
        } else if (type == OrderEventType.CANCEL) {
            matchingEngine.onCancel(event.getOrderId());
        }
        event.clear();
        processedCount++;
    }

    public long getProcessedCount() {
        return processedCount;
    }

    public MatchingEngine getMatchingEngine() {
        return matchingEngine;
    }
}
