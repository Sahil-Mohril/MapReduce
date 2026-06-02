package com.mapreduce.common;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

public class PacketCodec {
    private static final int MAX_PAYLOAD_BYTES = 1 << 20;

    private PacketCodec() {

    }

    public static void write(OutputStream out, Packet packet) throws IOException {
        DataOutputStream dos;

        if (out instanceof DataOutputStream) {
            dos = (DataOutputStream) out;
        } else {
            dos = new DataOutputStream(out);
        }
        byte[] jsonBytes = packet.toJson().getBytes(StandardCharsets.UTF_8);
        dos.writeByte(packet.getType());
        dos.writeInt(jsonBytes.length);
        dos.write(jsonBytes);
        dos.flush();
    }

    public static Packet read(InputStream in) throws IOException {
        DataInputStream dis;

        if (in instanceof DataInputStream) {
            dis = (DataInputStream) in;
        } else {
            dis = new DataInputStream(in);
        }
        byte type = dis.readByte();
        int length = dis.readInt();
        if (length < 0 || length > MAX_PAYLOAD_BYTES) {
            throw new IOException("Invalid payload length: " + length);
        }
        byte[] jsonBytes = new byte[length];
        dis.readFully(jsonBytes); // blocks until all bytes arrive
        String json = new String(jsonBytes, StandardCharsets.UTF_8);

        Map<String, String> payload = Packet.parseJson(json);
        return new Packet(type, payload);
    }
}
