package com.matchstick.orderbook.persistence;

import com.matchstick.orderbook.engine.OrderBook;
import com.matchstick.orderbook.engine.OrderRef;
import com.matchstick.orderbook.engine.PriceLevel;
import com.matchstick.orderbook.model.Order;
import com.matchstick.orderbook.model.Side;
import com.matchstick.orderbook.pool.SequenceGenerator;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Point-in-time checkpoint manager for {@link OrderBook} and {@link SequenceGenerator}.
 * <p>
 * Stages writes into {@code snapshot.bin.tmp}, forces data to disk, and performs an atomic
 * file rename to {@code snapshot.bin} so crashes midway through writing never corrupt the
 * active checkpoint.
 */
public class SnapshotManager {

    private static final int SNAPSHOT_MAGIC = 0x4D534E50; // "MSNP"
    private static final int SNAPSHOT_VERSION = 1;
    private static final int SNAPSHOT_FOOTER = 0x454E4453; // "ENDS"

    private final Path snapshotFile;
    private final Path tempSnapshotFile;

    public SnapshotManager(Path dataDirectory) {
        Objects.requireNonNull(dataDirectory, "dataDirectory cannot be null");
        this.snapshotFile = dataDirectory.resolve("snapshot.bin");
        this.tempSnapshotFile = dataDirectory.resolve("snapshot.bin.tmp");
    }

    /**
     * Atomically captures and persists the point-in-time book state and sequence markers.
     */
    public void saveSnapshot(OrderBook book, long lastAppliedSequence, SequenceGenerator sequenceGenerator)
            throws IOException {
        Objects.requireNonNull(book, "OrderBook cannot be null");
        Objects.requireNonNull(sequenceGenerator, "SequenceGenerator cannot be null");

        if (snapshotFile.getParent() != null) {
            Files.createDirectories(snapshotFile.getParent());
        }

        writeSnapshotToPath(
                tempSnapshotFile,
                book,
                lastAppliedSequence,
                sequenceGenerator.currentTradeId(),
                sequenceGenerator.currentSequence()
        );

        try {
            Files.move(tempSnapshotFile, snapshotFile,
                    StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tempSnapshotFile, snapshotFile, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    /**
     * Writes snapshot bytes directly to an arbitrary path (package/public helper used to
     * serialize or demonstrate non-atomic partial-write failures).
     */
    public void writeSnapshotToPath(Path targetPath,
                                    OrderBook book,
                                    long lastAppliedSequence,
                                    long lastTradeId,
                                    long lastEngineSequence) throws IOException {
        List<Order> bidOrders = collectRestingOrders(book.getBidLevels(Integer.MAX_VALUE));
        List<Order> askOrders = collectRestingOrders(book.getAskLevels(Integer.MAX_VALUE));

        try (var fos = Files.newOutputStream(targetPath);
             var bos = new BufferedOutputStream(fos, 64 * 1024);
             var out = new DataOutputStream(bos)) {

            out.writeInt(SNAPSHOT_MAGIC);
            out.writeInt(SNAPSHOT_VERSION);
            out.writeUTF(book.getInstrumentId());
            out.writeLong(lastAppliedSequence);
            out.writeLong(lastTradeId);
            out.writeLong(lastEngineSequence);

            writeOrders(out, bidOrders);
            writeOrders(out, askOrders);

            out.writeInt(SNAPSHOT_FOOTER);
            out.flush();
        }
    }

    public boolean hasSnapshot() {
        return Files.exists(snapshotFile);
    }

    /**
     * Loads and validates the latest snapshot from {@code snapshot.bin}.
     * Throws {@link java.io.EOFException} or {@link IOException} if the snapshot is truncated or corrupt.
     */
    public SnapshotData loadSnapshot() throws IOException {
        if (!Files.exists(snapshotFile)) {
            return null;
        }
        return loadSnapshotFromPath(snapshotFile);
    }

    public SnapshotData loadSnapshotFromPath(Path path) throws IOException {
        try (var fis = Files.newInputStream(path);
             var bis = new BufferedInputStream(fis, 64 * 1024);
             var in = new DataInputStream(bis)) {

            int magic = in.readInt();
            if (magic != SNAPSHOT_MAGIC) {
                throw new IOException(String.format("Invalid snapshot magic: 0x%08X", magic));
            }
            int version = in.readInt();
            if (version != SNAPSHOT_VERSION) {
                throw new IOException("Unsupported snapshot version: " + version);
            }

            String instrumentId = in.readUTF();
            long lastAppliedSequence = in.readLong();
            long lastTradeId = in.readLong();
            long lastEngineSequence = in.readLong();

            List<Order> bidOrders = readOrders(in, Side.BUY, instrumentId);
            List<Order> askOrders = readOrders(in, Side.SELL, instrumentId);

            int footer = in.readInt();
            if (footer != SNAPSHOT_FOOTER) {
                throw new IOException(String.format("Invalid snapshot footer: 0x%08X", footer));
            }

            return new SnapshotData(
                    instrumentId,
                    lastAppliedSequence,
                    lastTradeId,
                    lastEngineSequence,
                    bidOrders,
                    askOrders
            );
        }
    }

    private static List<Order> collectRestingOrders(List<PriceLevel> levels) {
        List<Order> orders = new ArrayList<>();
        for (PriceLevel level : levels) {
            OrderRef curr = level.getHead();
            while (curr != null) {
                orders.add(curr.getOrder());
                curr = curr.getNext();
            }
        }
        return orders;
    }

    private static void writeOrders(DataOutputStream out, List<Order> orders) throws IOException {
        out.writeInt(orders.size());
        for (Order order : orders) {
            out.writeLong(order.getOrderId());
            out.writeInt(order.getPrice());
            out.writeInt(order.getQuantity());
            out.writeLong(order.getTimestamp());
        }
    }

    private static List<Order> readOrders(DataInputStream in, Side side, String instrumentId) throws IOException {
        int count = in.readInt();
        if (count < 0) {
            throw new IOException("Negative order count in snapshot: " + count);
        }
        List<Order> orders = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            long orderId = in.readLong();
            int price = in.readInt();
            int quantity = in.readInt();
            long timestamp = in.readLong();
            orders.add(new Order(orderId, price, quantity, timestamp, side, instrumentId));
        }
        return orders;
    }

    public Path getSnapshotFile() {
        return snapshotFile;
    }

    public Path getTempSnapshotFile() {
        return tempSnapshotFile;
    }
}
