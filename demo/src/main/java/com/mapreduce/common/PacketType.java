package com.mapreduce.common;

public class PacketType {
    private PacketType() {
    }

    public static final byte REGISTER_WORKER = 0x01;
    public static final byte HEARTBEAT = 0x02;
    public static final byte TASK_COMPLETE = 0x03;
    public static final byte TASK_FAILED = 0x04;

    // ── Coordinator → Worker ──────────────────────────────────
    public static final byte ASSIGN_TASK = 0x10;
    public static final byte ACK_REGISTER = 0x11;
    public static final byte SHUTDOWN = 0x12;

    public static String name(byte type) {
        return switch (type) {
            case REGISTER_WORKER -> "REGISTER_WORKER";
            case HEARTBEAT -> "HEARTBEAT";
            case TASK_COMPLETE -> "TASK_COMPLETE";
            case TASK_FAILED -> "TASK_FAILED";
            case ASSIGN_TASK -> "ASSIGN_TASK";
            case ACK_REGISTER -> "ACK_REGISTER";
            case SHUTDOWN -> "SHUTDOWN";
            default -> String.format("UNKNOWN(0x%02X)", type);
        };
    }

}
