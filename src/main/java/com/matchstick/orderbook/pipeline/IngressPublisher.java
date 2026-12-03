package com.matchstick.orderbook.pipeline;

import com.matchstick.orderbook.model.Order;
import org.agrona.concurrent.ManyToOneConcurrentArrayQueue;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Lock-free Multi-Producer Single-Consumer (MPSC) ingress sequencer.
 * <p>
 * External client threads enqueue commands into an Agrona {@link ManyToOneConcurrentArrayQueue}
 * using spin-wait backpressure so requests are never dropped under load.
 * A single dedicated publisher thread drains batches from the MPSC queue and publishes them
 * into the {@link DisruptorEventProcessor} ({@code ProducerType.SINGLE}), enforcing the
 * Single-Writer Principle.
 */
public class IngressPublisher {

    public static final int DEFAULT_QUEUE_CAPACITY = 65_536;
    private static final int DRAIN_BATCH_LIMIT = 4096;

    private final String instrumentId;
    private final ManyToOneConcurrentArrayQueue<IngressCommand> ingressQueue;
    private final DisruptorEventProcessor eventProcessor;
    private final Consumer<IngressCommand> drainConsumer;

    private final AtomicLong submittedCount = new AtomicLong(0);
    private final AtomicLong droppedCount = new AtomicLong(0);
    private volatile long publishedCount;
    private volatile boolean running;
    private Thread publisherThread;

    public IngressPublisher(String instrumentId, DisruptorEventProcessor eventProcessor) {
        this(instrumentId, DEFAULT_QUEUE_CAPACITY, eventProcessor);
    }

    public IngressPublisher(String instrumentId, int queueCapacity, DisruptorEventProcessor eventProcessor) {
        this.instrumentId = Objects.requireNonNull(instrumentId, "instrumentId cannot be null");
        this.eventProcessor = Objects.requireNonNull(eventProcessor, "eventProcessor cannot be null");
        this.ingressQueue = new ManyToOneConcurrentArrayQueue<>(queueCapacity);
        this.drainConsumer = this::publishSingle;
    }

    /**
     * Starts the dedicated single-writer publisher thread.
     */
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        publisherThread = new Thread(this::drainLoop, "ingress-publisher-" + instrumentId);
        publisherThread.setDaemon(true);
        publisherThread.start();
    }

    /**
     * Submits a new order into the MPSC ingress queue with spin-wait backpressure.
     */
    public void submitNewOrder(Order order) {
        submitWithBackpressure(IngressCommand.newOrder(order));
    }

    /**
     * Submits a cancel command into the MPSC ingress queue with spin-wait backpressure.
     */
    public void submitCancel(long orderId) {
        submitWithBackpressure(IngressCommand.cancel(orderId));
    }

    /**
     * Attempts to enqueue a new order WITHOUT backpressure handling.
     * Drops the order and increments {@link #getDroppedCount()} if the MPSC queue is full.
     */
    public boolean trySubmitNewOrder(Order order) {
        return trySubmitWithoutBackpressure(IngressCommand.newOrder(order));
    }

    /**
     * Attempts to enqueue a cancel WITHOUT backpressure handling.
     * Drops the request and increments {@link #getDroppedCount()} if the MPSC queue is full.
     */
    public boolean trySubmitCancel(long orderId) {
        return trySubmitWithoutBackpressure(IngressCommand.cancel(orderId));
    }

    private void submitWithBackpressure(IngressCommand command) {
        while (!ingressQueue.offer(command)) {
            if (!running) {
                throw new IllegalStateException("IngressPublisher is stopped for instrument: " + instrumentId);
            }
            Thread.onSpinWait();
        }
        submittedCount.incrementAndGet();
    }

    private boolean trySubmitWithoutBackpressure(IngressCommand command) {
        if (ingressQueue.offer(command)) {
            submittedCount.incrementAndGet();
            return true;
        }
        droppedCount.incrementAndGet();
        return false;
    }

    private void drainLoop() {
        while (running || !ingressQueue.isEmpty()) {
            int drained = ingressQueue.drain(drainConsumer, DRAIN_BATCH_LIMIT);
            if (drained == 0) {
                Thread.onSpinWait();
            }
        }
    }

    private void publishSingle(IngressCommand command) {
        eventProcessor.publishCommand(command);
        publishedCount++;
    }

    /**
     * Stops the publisher thread gracefully after draining all buffered ingress commands.
     */
    public synchronized void shutdown() {
        if (!running && publisherThread == null) {
            return;
        }
        running = false;
        Thread thread = publisherThread;
        publisherThread = null;
        if (thread != null) {
            try {
                thread.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public int getQueueCapacity() {
        return ingressQueue.capacity();
    }

    public int getQueueSize() {
        return ingressQueue.size();
    }

    public long getSubmittedCount() {
        return submittedCount.get();
    }

    public long getDroppedCount() {
        return droppedCount.get();
    }

    public long getPublishedCount() {
        return publishedCount;
    }

    public boolean isRunning() {
        return running;
    }
}
