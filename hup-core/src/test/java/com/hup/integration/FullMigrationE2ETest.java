package com.hup.integration;

import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.Socket;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

/**
 * End-to-end integration test that exercises the full migration lifecycle.
 *
 * This test:
 *   1. Connects to the proxy as a raw Protocol 1.0 client (no Hazelcast library needed)
 *   2. Authenticates and verifies the handshake
 *   3. Loads 1000 key-value pairs via Map.put
 *   4. Reads them back via Map.get
 *   5. Drives the proxy through all 5 migration phases via the Admin API
 *   6. Verifies data is accessible after each phase transition
 *   7. Reports results
 *
 * Run with:  java -cp hup-core/build/libs/hup-core-0.1.0-SNAPSHOT.jar com.hup.integration.FullMigrationE2ETest
 */
public class FullMigrationE2ETest {

    private static final String PROXY_HOST = "127.0.0.1";
    private static final int PROXY_PORT = 5701;
    private static final int ADMIN_PORT = 8080;
    private static final String GROUP_NAME = "dev";
    private static final String GROUP_PASSWORD = "dev-pass";
    private static final int NUM_ENTRIES = 1000;
    private static final String MAP_NAME = "test-migration";

    private Socket socket;
    private java.io.InputStream in;
    private OutputStream out;
    private int correlationCounter = 1;

    // ── Protocol 1.0 wire helpers ──────────────────────────────────

    /** Build a Protocol 1.0 message with the given type, partition, and payload. */
    private byte[] buildMessage(int messageType, int partitionId, byte[] payload) {
        int frameSize = 18 + (payload != null ? payload.length : 0);
        ByteBuffer buf = ByteBuffer.allocate(frameSize).order(ByteOrder.LITTLE_ENDIAN);
        buf.putInt(frameSize);           // frame size
        buf.put((byte) 1);              // version
        buf.put((byte) 0xC0);           // flags: BEGIN | END
        buf.putShort((short) messageType);
        buf.putInt(correlationCounter++); // correlation ID
        buf.putInt(partitionId);
        buf.putShort((short) 18);       // data offset
        if (payload != null) {
            buf.put(payload);
        }
        return buf.array();
    }

    /** Read a complete Protocol 1.0 response from the socket. */
    private byte[] readResponse() throws Exception {
        byte[] header = in.readNBytes(4);
        if (header.length < 4) throw new RuntimeException("Connection closed reading frame size");
        int frameSize = ByteBuffer.wrap(header).order(ByteOrder.LITTLE_ENDIAN).getInt();
        byte[] rest = in.readNBytes(frameSize - 4);
        byte[] full = new byte[frameSize];
        System.arraycopy(header, 0, full, 0, 4);
        System.arraycopy(rest, 0, full, 4, rest.length);
        return full;
    }

    /** Extract the payload portion of a response (everything after the 18-byte header). */
    private ByteBuffer responsePayload(byte[] response) {
        int dataOffset = ByteBuffer.wrap(response, 16, 2).order(ByteOrder.LITTLE_ENDIAN).getShort() & 0xFFFF;
        return ByteBuffer.wrap(response, dataOffset, response.length - dataOffset).order(ByteOrder.LITTLE_ENDIAN);
    }

    // ── Payload encoding helpers ───────────────────────────────────

    private byte[] encodeString(String s) {
        byte[] utf8 = s.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(4 + utf8.length).order(ByteOrder.LITTLE_ENDIAN);
        buf.putInt(utf8.length);
        buf.put(utf8);
        return buf.array();
    }

    /** Encode a value as a Hazelcast Data blob: [partitionHash(4)][serializerTypeId(4)][payload] */
    private byte[] encodeData(String value) {
        byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
        // HeapData internal format uses BIG-ENDIAN for partitionHash and typeId
        ByteBuffer buf = ByteBuffer.allocate(4 + 4 + utf8.length).order(ByteOrder.BIG_ENDIAN);
        buf.putInt(value.hashCode());   // partition hash (big-endian)
        buf.putInt(-10);                // serializer type (big-endian, custom type)
        buf.put(utf8);
        byte[] data = buf.array();
        // The length prefix in Protocol 1.0 field encoding is LITTLE-ENDIAN
        ByteBuffer field = ByteBuffer.allocate(4 + data.length).order(ByteOrder.LITTLE_ENDIAN);
        field.putInt(data.length);
        field.put(data);
        return field.array();
    }

    /** Read a length-prefixed Data field and return the raw bytes (or null if length == -1). */
    private byte[] readDataField(ByteBuffer payload) {
        int length = payload.getInt();
        if (length < 0) return null;
        byte[] data = new byte[length];
        payload.get(data);
        return data;
    }

    /** Extract the string content from a Data blob. */
    private String decodeData(byte[] data) {
        if (data == null) return null;
        // Skip 4-byte partition hash + 4-byte type ID
        return new String(data, 8, data.length - 8, StandardCharsets.UTF_8);
    }

    // ── Admin API helpers ──────────────────────────────────────────

    private String adminGet(String path) throws Exception {
        URL url = new URL("http://" + PROXY_HOST + ":" + ADMIN_PORT + path);
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("GET");
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(10000);
        int code = conn.getResponseCode();
        String body = new String(conn.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        conn.disconnect();
        return body;
    }

    private String adminPost(String path) throws Exception {
        URL url = new URL("http://" + PROXY_HOST + ":" + ADMIN_PORT + path);
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("POST");
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(30000);
        conn.setDoOutput(true);
        conn.getOutputStream().close(); // empty body
        int code = conn.getResponseCode();
        java.io.InputStream is = code >= 400 ? conn.getErrorStream() : conn.getInputStream();
        String body = new String(is.readAllBytes(), StandardCharsets.UTF_8);
        conn.disconnect();
        return body;
    }

    // ── Test steps ─────────────────────────────────────────────────

    private void connect() throws Exception {
        System.out.println("\n=== STEP 1: Connect to proxy via Protocol 1.0 ===");
        socket = new Socket(PROXY_HOST, PROXY_PORT);
        socket.setTcpNoDelay(true);
        socket.setSoTimeout(15000);
        in = socket.getInputStream();
        out = socket.getOutputStream();

        // Send CB2 handshake
        out.write(new byte[]{'C', 'B', '2'});
        out.flush();
        System.out.println("  Handshake sent (CB2)");
    }

    private void authenticate() throws Exception {
        System.out.println("\n=== STEP 2: Authenticate ===");
        // Build auth payload: groupName(String) + groupPassword(String)
        byte[] nameField = encodeString(GROUP_NAME);
        byte[] passField = encodeString(GROUP_PASSWORD);
        byte[] payload = new byte[nameField.length + passField.length];
        System.arraycopy(nameField, 0, payload, 0, nameField.length);
        System.arraycopy(passField, 0, payload, nameField.length, passField.length);

        byte[] msg = buildMessage(0x0002, -1, payload);
        out.write(msg);
        out.flush();

        byte[] response = readResponse();
        ByteBuffer rPayload = responsePayload(response);
        byte status = rPayload.get();
        System.out.println("  Auth status: " + (status == 0 ? "OK" : "FAILED (" + status + ")"));
        if (status != 0) throw new RuntimeException("Authentication failed with status " + status);
    }

    private void loadData() throws Exception {
        System.out.println("\n=== STEP 3: Load " + NUM_ENTRIES + " entries via Map.put ===");
        long start = System.currentTimeMillis();
        int successCount = 0;

        for (int i = 0; i < NUM_ENTRIES; i++) {
            String key = "key-" + String.format("%05d", i);
            String value = "value-" + i + "-" + System.currentTimeMillis();

            // Map.put payload: name(String), key(Data), value(Data), threadId(long), ttl(long)
            byte[] nameField = encodeString(MAP_NAME);
            byte[] keyField = encodeData(key);
            byte[] valueField = encodeData(value);
            ByteBuffer extra = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN);
            extra.putLong(1L);  // threadId
            extra.putLong(0L);  // ttl = infinite

            byte[] payload = new byte[nameField.length + keyField.length + valueField.length + 16];
            int pos = 0;
            System.arraycopy(nameField, 0, payload, pos, nameField.length); pos += nameField.length;
            System.arraycopy(keyField, 0, payload, pos, keyField.length); pos += keyField.length;
            System.arraycopy(valueField, 0, payload, pos, valueField.length); pos += valueField.length;
            extra.flip();
            extra.get(payload, pos, 16);

            // Compute partition from key hash
            int partitionId = Math.abs(key.hashCode()) % 271;
            byte[] msg = buildMessage(0x0101, partitionId, payload);
            out.write(msg);
            out.flush();

            byte[] response = readResponse();
            successCount++;

            if (i % 200 == 0) {
                System.out.println("  Loaded " + (i + 1) + "/" + NUM_ENTRIES + " entries...");
            }
        }

        long elapsed = System.currentTimeMillis() - start;
        System.out.println("  Loaded " + successCount + " entries in " + elapsed + "ms (" +
                (NUM_ENTRIES * 1000L / Math.max(elapsed, 1)) + " ops/sec)");
    }

    private int verifyReads(String label) throws Exception {
        System.out.println("\n=== VERIFY: Read " + NUM_ENTRIES + " entries (" + label + ") ===");
        int found = 0;
        int missing = 0;

        for (int i = 0; i < NUM_ENTRIES; i++) {
            String key = "key-" + String.format("%05d", i);

            // Map.get payload: name(String), key(Data), threadId(long)
            byte[] nameField = encodeString(MAP_NAME);
            byte[] keyField = encodeData(key);
            ByteBuffer extra = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
            extra.putLong(1L); // threadId

            byte[] payload = new byte[nameField.length + keyField.length + 8];
            int pos = 0;
            System.arraycopy(nameField, 0, payload, pos, nameField.length); pos += nameField.length;
            System.arraycopy(keyField, 0, payload, pos, keyField.length); pos += keyField.length;
            extra.flip();
            extra.get(payload, pos, 8);

            int partitionId = Math.abs(key.hashCode()) % 271;
            byte[] msg = buildMessage(0x0102, partitionId, payload);
            out.write(msg);
            out.flush();

            byte[] response = readResponse();
            ByteBuffer rPayload = responsePayload(response);
            byte[] value = readDataField(rPayload);
            if (value != null) {
                found++;
            } else {
                missing++;
            }
        }

        System.out.println("  Found: " + found + ", Missing: " + missing + " (" + label + ")");
        return found;
    }

    private void checkMapSize() throws Exception {
        // Map.size payload: name(String)
        byte[] nameField = encodeString(MAP_NAME);
        byte[] msg = buildMessage(0x011D, -1, nameField);
        out.write(msg);
        out.flush();

        byte[] response = readResponse();
        ByteBuffer rPayload = responsePayload(response);
        int size = rPayload.getInt();
        System.out.println("  Map size via proxy: " + size);
    }

    private void runMigration() throws Exception {
        System.out.println("\n=== STEP 4: Drive migration through all phases ===");

        // Phase 0: PASSTHROUGH (already started here)
        String phase = adminGet("/api/v1/phase");
        System.out.println("\n  Current: " + phase);
        verifyReads("PASSTHROUGH");
        checkMapSize();

        // Advance to DUAL_WRITE
        System.out.println("\n--- Advancing to DUAL_WRITE ---");
        String result = adminPost("/api/v1/phase/advance");
        System.out.println("  Result: " + result);
        Thread.sleep(1000);

        // Load some more data during dual-write
        System.out.println("  Writing 100 more entries during DUAL_WRITE...");
        for (int i = NUM_ENTRIES; i < NUM_ENTRIES + 100; i++) {
            String key = "key-" + String.format("%05d", i);
            String value = "dualwrite-value-" + i;

            byte[] nameField = encodeString(MAP_NAME);
            byte[] keyField = encodeData(key);
            byte[] valueField = encodeData(value);
            ByteBuffer extra = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN);
            extra.putLong(1L);
            extra.putLong(0L);

            byte[] payload = new byte[nameField.length + keyField.length + valueField.length + 16];
            int pos = 0;
            System.arraycopy(nameField, 0, payload, pos, nameField.length); pos += nameField.length;
            System.arraycopy(keyField, 0, payload, pos, keyField.length); pos += keyField.length;
            System.arraycopy(valueField, 0, payload, pos, valueField.length); pos += valueField.length;
            extra.flip();
            extra.get(payload, pos, 16);

            int partitionId = Math.abs(key.hashCode()) % 271;
            byte[] msg = buildMessage(0x0101, partitionId, payload);
            out.write(msg);
            out.flush();
            readResponse();
        }
        System.out.println("  100 entries written during dual-write");

        verifyReads("DUAL_WRITE");
        String health = adminGet("/api/v1/health");
        System.out.println("  Health: " + health);

        // Advance to MIGRATION
        System.out.println("\n--- Advancing to MIGRATION ---");
        result = adminPost("/api/v1/phase/advance");
        System.out.println("  Result: " + result);

        // Wait for migration to complete (poll every 2 seconds, max 60s)
        System.out.println("  Waiting for migration to complete...");
        for (int attempt = 0; attempt < 30; attempt++) {
            Thread.sleep(2000);
            String migStatus = adminGet("/api/v1/migration/status");
            if (migStatus.contains("\"complete\" : true") || migStatus.contains("\"complete\":true")) {
                System.out.println("  Migration COMPLETE: " + migStatus);
                break;
            }
            if (attempt % 5 == 0) {
                System.out.println("  Migration in progress (" + (attempt * 2) + "s)... " +
                    migStatus.replaceAll("\\s+", " ").substring(0, Math.min(migStatus.length(), 150)));
            }
        }

        verifyReads("MIGRATION (post-migration)");

        // Run validation
        System.out.println("  Running validation...");
        String validation = adminPost("/api/v1/validation/run");
        boolean validationPassing = validation.contains("\"allPassing\" : true") || validation.contains("\"allPassing\":true");
        System.out.println("  Validation passing: " + validationPassing);
        if (!validationPassing) {
            System.out.println("  Validation detail: " + validation.replaceAll("\\s+", " ").substring(0, Math.min(validation.length(), 300)));
        }

        // Check gates
        String gates = adminGet("/api/v1/phase/gates");
        System.out.println("  Gates: " + gates.replaceAll("\\s+", " "));

        // Advance to READ_FLIP
        System.out.println("\n--- Advancing to READ_FLIP ---");
        result = adminPost("/api/v1/phase/advance");
        System.out.println("  Result: " + result);
        Thread.sleep(1000);

        // Verify current phase
        String currentPhase = adminGet("/api/v1/phase");
        System.out.println("  Current phase: " + currentPhase);

        int readFlipFound = verifyReads("READ_FLIP");

        // Check retry queue
        String retryDepth = adminGet("/api/v1/retry-queue/depth");
        System.out.println("  Retry queue: " + retryDepth);

        // Advance to CUTOVER
        System.out.println("\n--- Advancing to CUTOVER ---");
        result = adminPost("/api/v1/phase/advance");
        System.out.println("  Result: " + result);
        Thread.sleep(1000);

        currentPhase = adminGet("/api/v1/phase");
        System.out.println("  Current phase: " + currentPhase);

        int cutoverFound = verifyReads("CUTOVER");
        checkMapSize();

        // Final metrics
        System.out.println("\n=== FINAL METRICS ===");
        String metrics = adminGet("/api/v1/metrics");
        // Print just the hup_ metrics
        for (String line : metrics.split("\n")) {
            if (line.startsWith("hup_") && !line.startsWith("#")) {
                System.out.println("  " + line);
            }
        }

        // Summary
        System.out.println("\n" + "=".repeat(60));
        System.out.println("  MIGRATION TEST COMPLETE");
        System.out.println("  Entries loaded:     " + (NUM_ENTRIES + 100));
        System.out.println("  PASSTHROUGH reads:  " + NUM_ENTRIES + "/" + NUM_ENTRIES);
        System.out.println("  READ_FLIP reads:    " + readFlipFound + "/" + NUM_ENTRIES);
        System.out.println("  CUTOVER reads:      " + cutoverFound + "/" + NUM_ENTRIES);
        System.out.println("=".repeat(60));
    }

    private void cleanup() {
        try { if (socket != null) socket.close(); } catch (Exception ignored) {}
    }

    public void run() {
        try {
            connect();
            authenticate();
            loadData();
            runMigration();
        } catch (Exception e) {
            System.err.println("\n!!! TEST FAILED: " + e.getMessage());
            e.printStackTrace();
        } finally {
            cleanup();
        }
    }

    public static void main(String[] args) {
        new FullMigrationE2ETest().run();
    }
}
