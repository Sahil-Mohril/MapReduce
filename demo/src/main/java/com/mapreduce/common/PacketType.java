package com.mapreduce.common;

/**
 * Defines all packet type codes used in the binary wire protocol.
 *
 * Wire frame layout (big-endian):
 * ┌──────────────┬──────────────┬─────────────────────────────┐
 * │  type (1 B)  │ length (4 B) │      JSON payload (N B)     │
 * └──────────────┴──────────────┴─────────────────────────────┘
 */
public final class PacketType {

    private PacketType() {}

    // ── Worker → Coordinator (control plane) ──────────────────
    public static final byte REGISTER_WORKER     = 0x01;
    public static final byte HEARTBEAT           = 0x02;
    public static final byte TASK_COMPLETE       = 0x03;   // map task finished OK
    public static final byte TASK_FAILED         = 0x04;   // map task failed
    public static final byte GET_MAP_LOCATIONS   = 0x05;   // Phase 3: reduce worker asks coordinator "where is the data?"
    public static final byte REDUCE_TASK_COMPLETE= 0x06;   // Phase 3: reduce worker finished its bucket
    public static final byte REDUCE_TASK_FAILED  = 0x07;   // Phase 3: reduce worker failed its bucket

    // ── Coordinator → Worker (control plane) ──────────────────
    public static final byte ASSIGN_TASK         = 0x10;   // send MapTask to worker
    public static final byte ACK_REGISTER        = 0x11;
    public static final byte SHUTDOWN            = 0x12;
    public static final byte MAP_PHASE_COMPLETE  = 0x13;   // Phase 3: broadcast "all maps done, shuffle now"
    public static final byte MAP_LOCATIONS_REPLY = 0x14;   // Phase 3: coordinator's answer to GET_MAP_LOCATIONS
    public static final byte ASSIGN_REDUCE_TASK  = 0x15;   // Phase 3: assign a bucket ID to a reduce worker

    // ── Reduce worker → Map worker (data plane, peer-to-peer) ──
    public static final byte FETCH_BUCKET        = 0x20;   // Phase 3: "give me bucket R from these taskIds"
    public static final byte BUCKET_DATA         = 0x21;   // Phase 3: streamed key-value records
    public static final byte FETCH_COMPLETE      = 0x22;   // Phase 3: end-of-stream marker

    public static String name(byte type) {
        return switch (type) {
            case REGISTER_WORKER      -> "REGISTER_WORKER";
            case HEARTBEAT            -> "HEARTBEAT";
            case TASK_COMPLETE        -> "TASK_COMPLETE";
            case TASK_FAILED          -> "TASK_FAILED";
            case GET_MAP_LOCATIONS    -> "GET_MAP_LOCATIONS";
            case REDUCE_TASK_COMPLETE -> "REDUCE_TASK_COMPLETE";
            case REDUCE_TASK_FAILED   -> "REDUCE_TASK_FAILED";
            case ASSIGN_TASK          -> "ASSIGN_TASK";
            case ACK_REGISTER         -> "ACK_REGISTER";
            case SHUTDOWN             -> "SHUTDOWN";
            case MAP_PHASE_COMPLETE   -> "MAP_PHASE_COMPLETE";
            case MAP_LOCATIONS_REPLY  -> "MAP_LOCATIONS_REPLY";
            case ASSIGN_REDUCE_TASK   -> "ASSIGN_REDUCE_TASK";
            case FETCH_BUCKET         -> "FETCH_BUCKET";
            case BUCKET_DATA          -> "BUCKET_DATA";
            case FETCH_COMPLETE       -> "FETCH_COMPLETE";
            default                   -> String.format("UNKNOWN(0x%02X)", type);
        };
    }
}
