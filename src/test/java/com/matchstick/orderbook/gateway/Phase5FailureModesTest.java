package com.matchstick.orderbook.gateway;

import com.matchstick.orderbook.server.MatchstickDemoServer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Demonstrates and verifies Phase 5 resilience against failure modes:
 * 1. Malformed FIX Fuzzing Attack (cleanly emits 35=8|150=8 Reject without crashing engine).
 * 2. Slow Consumer WebSocket Starvation (drops frames for stalled TCP clients without OOM or blocking).
 */
class Phase5FailureModesTest {

    @Test
    @DisplayName("Failure Test 1: Malformed FIX Fuzzing Attack emits 150=8 Reject and keeps engine healthy")
    void testFailure1_MalformedFixFuzzingAttack() throws Exception {
        try (MatchstickDemoServer server = new MatchstickDemoServer(0, 0, List.of("AAPL", "BTC"), null)) {
            server.start();
            int port = server.getHttpPort();

            // Exact malformed FIX payload from spec (missing tag 44 Price, invalid tag 54=9)
            String[] fuzzedPayloads = {
                    "35=D|11=101|55=AAPL|38=50|54=9",
                    "35=D|11=102|55=AAPL|38=50|54=1",   // missing price 44
                    "35=X|11=103|55=AAPL|44=100|38=5|54=1", // unsupported MsgType
                    "35=D|11=abc|55=AAPL|44=100|38=5|54=1", // non-numeric ClOrdID
                    "35=D|11=104|55=UNKNOWN|44=100|38=5|54=1", // unknown symbol
                    "GARBAGE_NO_EQUALS_OR_TAGS"
            };

            for (String payload : fuzzedPayloads) {
                String response = sendRawTcpLine(port, payload);
                assertThat(response)
                        .as("Malformed payload [%s] must produce 35=8|150=8 Reject", payload)
                        .startsWith("35=8|150=8|");
            }

            // Engine remains completely operational for subsequent valid FIX orders
            String validAck = sendRawTcpLine(port, "35=D|11=999|55=AAPL|44=15000|38=25|54=1");
            assertThat(validAck).startsWith("35=8|150=0|").contains("11=999");

            assertThat(server.getOrderRouter().getPartition("AAPL").awaitProcessed(1L, 3_000)).isTrue();
            assertThat(server.getOrderRouter().getPartition("AAPL").getOrderBook().bestBid()).isEqualTo(15000);
        }
    }

    @Test
    @DisplayName("Failure Test 2: Slow Consumer WebSocket Starvation drops frames safely without OOM or blocking")
    void testFailure2_SlowConsumerWebSocketStarvation() throws Exception {
        // Small outbound client queue (16 frames) & small SO_SNDBUF (4096 bytes) to trigger TCP zero-window quickly
        try (MarketDataWebSocketServer wsServer = new MarketDataWebSocketServer(0, 16, 4096)) {
            wsServer.start();
            int wsPort = wsServer.getPort();

            // 1. Connect a FAST WebSocket consumer that reads all frames
            AtomicInteger fastReceived = new AtomicInteger(0);
            WebSocket fastClient = HttpClient.newHttpClient().newWebSocketBuilder()
                    .buildAsync(URI.create("ws://127.0.0.1:" + wsPort), new WebSocket.Listener() {
                        @Override
                        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                            if (last) {
                                fastReceived.incrementAndGet();
                            }
                            webSocket.request(1);
                            return null;
                        }
                    }).get(5, TimeUnit.SECONDS);

            // 2. Connect a SLOW WebSocket consumer via raw Socket: completes handshake then NEVER reads
            try (Socket stalledClient = new Socket("127.0.0.1", wsPort)) {
                stalledClient.setReceiveBufferSize(4096);
                completeRawWebSocketHandshake(stalledClient, wsPort);

                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (wsServer.getConnectedClientCount() < 2 && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
                assertThat(wsServer.getConnectedClientCount()).isEqualTo(2);

                // 3. Blast 3,000 ~1KB JSON frames (~3 MB total) without blocking
                String bigPayload = "{\"type\":\"BOOK_DEPTH\",\"symbol\":\"AAPL\",\"pad\":\""
                        + "X".repeat(900) + "\"}";
                long startNs = System.nanoTime();
                for (int i = 0; i < 3_000; i++) {
                    wsServer.broadcast(bigPayload);
                }
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);

                // Wait briefly for selector loop to flush fast client & hit backpressure on slow client
                Thread.sleep(200);

                System.out.printf("Failure Test 2 (Slow Consumer WS): sentTotal=%d, fastReceived=%d, droppedSlowFrames=%d, broadcastMs=%d%n",
                        wsServer.getSentFrameCount(), fastReceived.get(), wsServer.getDroppedClientFrameCount(), elapsedMs);

                // Broadcast must remain non-blocking and fast
                assertThat(elapsedMs).isLessThan(3_000L);
                // Slow consumer overflowed its bounded queue and had stale frames dropped safely
                assertThat(wsServer.getDroppedClientFrameCount()).isGreaterThan(0L);
                // Fast client continued receiving frames unimpeded
                assertThat(fastReceived.get()).isGreaterThan(0);
            }

            fastClient.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(2, TimeUnit.SECONDS);
        }
    }

    private static String sendRawTcpLine(int port, String line) throws Exception {
        try (Socket socket = new Socket("127.0.0.1", port)) {
            OutputStream out = socket.getOutputStream();
            out.write((line + "\n").getBytes(StandardCharsets.UTF_8));
            out.flush();
            BufferedReader reader = new BufferedReader(
                    new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            return reader.readLine();
        }
    }

    private static void completeRawWebSocketHandshake(Socket socket, int port) throws Exception {
        String key = Base64.getEncoder().encodeToString("1234567890123456".getBytes(StandardCharsets.US_ASCII));
        String req = "GET / HTTP/1.1\r\n"
                + "Host: 127.0.0.1:" + port + "\r\n"
                + "Upgrade: websocket\r\n"
                + "Connection: Upgrade\r\n"
                + "Sec-WebSocket-Key: " + key + "\r\n"
                + "Sec-WebSocket-Version: 13\r\n\r\n";
        OutputStream out = socket.getOutputStream();
        out.write(req.getBytes(StandardCharsets.US_ASCII));
        out.flush();

        // Read ONLY the 101 handshake response headers, then stop reading to induce TCP zero-window
        BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
        String line;
        while ((line = reader.readLine()) != null && !line.isEmpty()) {
            // Drain handshake lines only
        }
    }
}
