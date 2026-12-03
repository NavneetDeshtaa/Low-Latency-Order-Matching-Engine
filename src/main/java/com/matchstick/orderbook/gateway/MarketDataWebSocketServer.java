package com.matchstick.orderbook.gateway;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.Iterator;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Non-blocking Java NIO RFC 6455 WebSocket server for streaming live market data
 * ({@code TRADE}, {@code BOOK_DEPTH}, {@code METRICS}).
 * <p>
 * Each connected client owns a bounded outbound frame queue. Slow consumers that stop
 * acknowledging TCP frames (zero-window state) trigger non-blocking frame drops rather
 * than unbounded heap growth.
 */
public class MarketDataWebSocketServer implements AutoCloseable {

    public static final int DEFAULT_PORT = 8081;
    public static final int DEFAULT_MAX_CLIENT_QUEUE = 64;
    private static final String WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

    private static final class ClientSession {
        final SocketChannel channel;
        final SelectionKey key;
        final ArrayBlockingQueue<ByteBuffer> outboundQueue;
        final StringBuilder handshakeBuffer = new StringBuilder(512);
        final ByteBuffer readBuffer = ByteBuffer.allocate(4096);
        ByteBuffer currentWriteBuffer;
        volatile boolean handshakeComplete;

        ClientSession(SocketChannel channel, SelectionKey key, int maxClientQueue) {
            this.channel = channel;
            this.key = key;
            this.outboundQueue = new ArrayBlockingQueue<>(maxClientQueue);
        }

        boolean hasPendingWrite() {
            return currentWriteBuffer != null || !outboundQueue.isEmpty();
        }
    }

    private final int requestedPort;
    private final int maxClientQueue;
    private final int socketSendBufferBytes;
    private final Set<ClientSession> sessions = ConcurrentHashMap.newKeySet();
    private final AtomicLong droppedClientFrames = new AtomicLong(0);
    private final AtomicLong sentFrames = new AtomicLong(0);

    private Selector selector;
    private ServerSocketChannel serverChannel;
    private Thread ioThread;
    private volatile boolean running;
    private volatile int boundPort = -1;

    public MarketDataWebSocketServer() {
        this(DEFAULT_PORT, DEFAULT_MAX_CLIENT_QUEUE, 0);
    }

    public MarketDataWebSocketServer(int port) {
        this(port, DEFAULT_MAX_CLIENT_QUEUE, 0);
    }

    public MarketDataWebSocketServer(int port, int maxClientQueue, int socketSendBufferBytes) {
        this.requestedPort = port;
        this.maxClientQueue = maxClientQueue;
        this.socketSendBufferBytes = socketSendBufferBytes;
    }

    public synchronized void start() {
        if (running) {
            return;
        }
        try {
            this.selector = Selector.open();
            this.serverChannel = ServerSocketChannel.open();
            this.serverChannel.configureBlocking(false);
            this.serverChannel.setOption(StandardSocketOptions.SO_REUSEADDR, true);
            this.serverChannel.bind(new InetSocketAddress(requestedPort));
            this.boundPort = ((InetSocketAddress) this.serverChannel.getLocalAddress()).getPort();
            this.serverChannel.register(selector, SelectionKey.OP_ACCEPT);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to start MarketDataWebSocketServer on port " + requestedPort, e);
        }

        this.running = true;
        this.ioThread = new Thread(this::eventLoop, "ws-market-data-server");
        this.ioThread.setDaemon(true);
        this.ioThread.start();
    }

    /**
     * Broadcasts a JSON text frame to all connected WebSocket clients using non-blocking
     * per-client bounded queues. Slow consumers drop frames safely instead of exhausting heap.
     */
    public void broadcast(String jsonPayload) {
        if (!running || jsonPayload == null || sessions.isEmpty()) {
            return;
        }
        byte[] frameBytes = encodeTextFrame(jsonPayload);
        boolean anyQueued = false;

        for (ClientSession session : sessions) {
            if (!session.handshakeComplete || !session.channel.isOpen()) {
                continue;
            }
            if (session.outboundQueue.offer(ByteBuffer.wrap(frameBytes))) {
                anyQueued = true;
            } else {
                // Slow consumer / TCP zero-window backpressure: drop frame to safeguard JVM heap
                droppedClientFrames.incrementAndGet();
            }
        }

        if (anyQueued && selector != null) {
            selector.wakeup();
        }
    }

    private void eventLoop() {
        while (running) {
            try {
                // Apply pending write interest strictly on selector thread
                for (ClientSession session : sessions) {
                    if (session.key.isValid() && session.hasPendingWrite()) {
                        session.key.interestOps(session.key.interestOps() | SelectionKey.OP_WRITE);
                    }
                }

                selector.select(50);
                Iterator<SelectionKey> iter = selector.selectedKeys().iterator();
                while (iter.hasNext()) {
                    SelectionKey key = iter.next();
                    iter.remove();
                    if (!key.isValid()) {
                        continue;
                    }
                    if (key.isAcceptable()) {
                        acceptClient();
                    } else {
                        ClientSession session = (ClientSession) key.attachment();
                        if (session == null) {
                            continue;
                        }
                        if (key.isReadable()) {
                            handleRead(session);
                        }
                        if (key.isValid() && key.isWritable()) {
                            handleWrite(session);
                        }
                    }
                }
            } catch (IOException e) {
                if (running) {
                    // Keep selector alive on transient per-client I/O errors
                }
            }
        }
    }

    private void acceptClient() throws IOException {
        SocketChannel client = serverChannel.accept();
        if (client == null) {
            return;
        }
        client.configureBlocking(false);
        client.setOption(StandardSocketOptions.TCP_NODELAY, true);
        if (socketSendBufferBytes > 0) {
            client.setOption(StandardSocketOptions.SO_SNDBUF, socketSendBufferBytes);
        }
        SelectionKey key = client.register(selector, SelectionKey.OP_READ);
        ClientSession session = new ClientSession(client, key, maxClientQueue);
        key.attach(session);
        sessions.add(session);
    }

    private void handleRead(ClientSession session) {
        try {
            session.readBuffer.clear();
            int bytesRead = session.channel.read(session.readBuffer);
            if (bytesRead == -1) {
                closeSession(session);
                return;
            }
            if (bytesRead == 0) {
                return;
            }

            session.readBuffer.flip();
            if (!session.handshakeComplete) {
                byte[] bytes = new byte[session.readBuffer.remaining()];
                session.readBuffer.get(bytes);
                session.handshakeBuffer.append(new String(bytes, StandardCharsets.US_ASCII));
                String rawReq = session.handshakeBuffer.toString();
                if (rawReq.contains("\r\n\r\n")) {
                    completeHandshake(session, rawReq);
                }
            } else {
                // Handle WebSocket control frames (Close = 0x8, Ping = 0x9)
                int firstByte = session.readBuffer.get(0) & 0xFF;
                int opcode = firstByte & 0x0F;
                if (opcode == 0x08) {
                    closeSession(session);
                } else if (opcode == 0x09) {
                    // Pong frame
                    session.outboundQueue.offer(ByteBuffer.wrap(new byte[]{(byte) 0x8A, 0x00}));
                    session.key.interestOps(session.key.interestOps() | SelectionKey.OP_WRITE);
                }
            }
        } catch (IOException e) {
            closeSession(session);
        }
    }

    private void completeHandshake(ClientSession session, String request) throws IOException {
        String key = extractWebSocketKey(request);
        if (key == null) {
            closeSession(session);
            return;
        }

        String accept = computeAcceptKey(key);
        String response = "HTTP/1.1 101 Switching Protocols\r\n"
                + "Upgrade: websocket\r\n"
                + "Connection: Upgrade\r\n"
                + "Sec-WebSocket-Accept: " + accept + "\r\n\r\n";

        ByteBuffer respBuf = ByteBuffer.wrap(response.getBytes(StandardCharsets.US_ASCII));
        while (respBuf.hasRemaining()) {
            int written = session.channel.write(respBuf);
            if (written == 0) {
                // Queue remaining handshake bytes if socket is momentarily busy
                session.currentWriteBuffer = respBuf;
                session.key.interestOps(session.key.interestOps() | SelectionKey.OP_WRITE);
                break;
            }
        }
        session.handshakeComplete = true;
        session.handshakeBuffer.setLength(0);
    }

    private void handleWrite(ClientSession session) {
        try {
            while (true) {
                if (session.currentWriteBuffer == null) {
                    session.currentWriteBuffer = session.outboundQueue.poll();
                    if (session.currentWriteBuffer == null) {
                        session.key.interestOps(session.key.interestOps() & ~SelectionKey.OP_WRITE);
                        return;
                    }
                }

                session.channel.write(session.currentWriteBuffer);
                if (session.currentWriteBuffer.hasRemaining()) {
                    // TCP send buffer full (slow consumer): wait for next OP_WRITE
                    return;
                }
                session.currentWriteBuffer = null;
                sentFrames.incrementAndGet();
            }
        } catch (IOException e) {
            closeSession(session);
        }
    }

    private void closeSession(ClientSession session) {
        sessions.remove(session);
        session.key.cancel();
        try {
            session.channel.close();
        } catch (IOException ignored) {
        }
    }

    private static String extractWebSocketKey(String request) {
        for (String line : request.split("\r\n")) {
            int colon = line.indexOf(':');
            if (colon > 0) {
                String name = line.substring(0, colon).trim();
                if ("Sec-WebSocket-Key".equalsIgnoreCase(name)) {
                    return line.substring(colon + 1).trim();
                }
            }
        }
        return null;
    }

    private static String computeAcceptKey(String key) {
        try {
            MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
            byte[] hash = sha1.digest((key + WS_GUID).getBytes(StandardCharsets.US_ASCII));
            return Base64.getEncoder().encodeToString(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-1 unavailable", e);
        }
    }

    static byte[] encodeTextFrame(String text) {
        byte[] payload = text.getBytes(StandardCharsets.UTF_8);
        int len = payload.length;
        int headerLen;
        if (len <= 125) {
            headerLen = 2;
        } else if (len <= 65535) {
            headerLen = 4;
        } else {
            headerLen = 10;
        }

        byte[] frame = new byte[headerLen + len];
        frame[0] = (byte) 0x81; // FIN + Text opcode
        if (len <= 125) {
            frame[1] = (byte) len;
        } else if (len <= 65535) {
            frame[1] = 126;
            frame[2] = (byte) ((len >> 8) & 0xFF);
            frame[3] = (byte) (len & 0xFF);
        } else {
            frame[1] = 127;
            for (int i = 0; i < 8; i++) {
                frame[2 + i] = (byte) ((len >> (56 - i * 8)) & 0xFF);
            }
        }
        System.arraycopy(payload, 0, frame, headerLen, len);
        return frame;
    }

    @Override
    public synchronized void close() {
        if (!running) {
            return;
        }
        running = false;
        if (selector != null) {
            selector.wakeup();
        }
        if (ioThread != null) {
            try {
                ioThread.join(3000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        for (ClientSession session : sessions) {
            closeSession(session);
        }
        try {
            if (serverChannel != null) {
                serverChannel.close();
            }
            if (selector != null) {
                selector.close();
            }
        } catch (IOException ignored) {
        }
    }

    public int getPort() {
        return boundPort;
    }

    public int getConnectedClientCount() {
        int count = 0;
        for (ClientSession s : sessions) {
            if (s.handshakeComplete && s.channel.isOpen()) {
                count++;
            }
        }
        return count;
    }

    public long getDroppedClientFrameCount() {
        return droppedClientFrames.get();
    }

    public long getSentFrameCount() {
        return sentFrames.get();
    }

    public boolean isRunning() {
        return running;
    }
}
