package com.mapreduce.common;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Reads and writes {@link Packet} objects from / to raw byte streams.
 *
 * Frame layout (big-endian):
 * ┌──────────────┬──────────────┬─────────────────────────────┐
 * │  type (1 B)  │ length (4 B) │      JSON payload (N B)     │
 * └──────────────┴──────────────┴─────────────────────────────┘
 *
 * The length field encodes the number of UTF-8 bytes in the JSON string.
 * An empty payload is encoded as "{}" (2 bytes).
 */
public final class PacketCodec {

    /** Maximum accepted payload (1 MiB) – guards against malformed frames. */
    private static final int MAX_PAYLOAD_BYTES = 1 << 20;

    private PacketCodec() {}

    // ── Write ─────────────────────────────────────────────────

    public static void write(OutputStream out, Packet packet) throws IOException {
        DataOutputStream dos = (out instanceof DataOutputStream d) ? d
                                                                    : new DataOutputStream(out);
        byte[] jsonBytes = packet.toJson().getBytes(StandardCharsets.UTF_8);
        dos.writeByte(packet.getType());
        dos.writeInt(jsonBytes.length);
        dos.write(jsonBytes);
        dos.flush();
    }

    // ── Read ──────────────────────────────────────────────────

    /**
     * Blocks until a full packet has been read from {@code in}.
     *
     * @throws EOFException if the stream closes cleanly between frames
     * @throws IOException  on any other I/O or framing error
     */
    public static Packet read(InputStream in) throws IOException {
        DataInputStream dis = (in instanceof DataInputStream d) ? d
                                                                 : new DataInputStream(in);
        byte type   = dis.readByte();               // may throw EOFException – that is fine
        int  length = dis.readInt();

        if (length < 0 || length > MAX_PAYLOAD_BYTES) {
            throw new IOException("Invalid payload length: " + length);
        }

        byte[] jsonBytes = new byte[length];
        dis.readFully(jsonBytes);                   // blocks until all bytes arrive
        String json = new String(jsonBytes, StandardCharsets.UTF_8);

        Map<String, String> payload = Packet.parseJson(json);
        return new Packet(type, payload);
    }
}
