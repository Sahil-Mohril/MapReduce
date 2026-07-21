package com.mapreduce.common;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Immutable packet that travels across the wire.
 * The JSON payload is a simple key-value map – no external library required.
 */
public final class Packet {

    private final byte type;
    private final Map<String, String> payload;

    public Packet(byte type, Map<String, String> payload) {
        this.type    = type;
        this.payload = Collections.unmodifiableMap(new HashMap<>(payload));
    }

    public Packet(byte type) {
        this(type, Collections.emptyMap());
    }

    // ── Accessors ─────────────────────────────────────────────

    public byte getType() { return type; }

    public Map<String, String> getPayload() { return payload; }

    public String get(String key) { return payload.get(key); }

    public String get(String key, String defaultValue) {
        return payload.getOrDefault(key, defaultValue);
    }

    // ── Minimal JSON serialisation (no external deps) ─────────

    /**
     * Serialises the payload map to a compact JSON object string.
     * Keys and values are escaped for double-quotes and backslashes only –
     * sufficient for the identifier / path strings used in this engine.
     */
    public String toJson() {
        if (payload.isEmpty()) return "{}";
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        for (Map.Entry<String, String> e : payload.entrySet()) {
            if (!first) sb.append(',');
            sb.append('"').append(escape(e.getKey()))
              .append("\":\"").append(escape(e.getValue())).append('"');
            first = false;
        }
        return sb.append('}').toString();
    }

    /**
     * Parses a compact JSON object string produced by {@link #toJson()}.
     * This is intentionally minimal – just enough for the engine's own packets.
     */
    public static Map<String, String> parseJson(String json) {
        Map<String, String> map = new HashMap<>();
        json = json.trim();
        if (json.equals("{}") || json.isEmpty()) return map;

        // Strip outer braces
        json = json.substring(1, json.length() - 1).trim();
        if (json.isEmpty()) return map;

        int i = 0;
        while (i < json.length()) {
            // Parse key
            if (json.charAt(i) != '"') break;
            int keyStart = i + 1;
            int keyEnd   = nextUnescapedQuote(json, keyStart);
            String key   = unescape(json.substring(keyStart, keyEnd));
            i = keyEnd + 1;

            // Skip colon
            while (i < json.length() && json.charAt(i) != '"') i++;
            int valStart = i + 1;
            int valEnd   = nextUnescapedQuote(json, valStart);
            String value = unescape(json.substring(valStart, valEnd));
            map.put(key, value);
            i = valEnd + 1;

            // Skip comma
            while (i < json.length() && (json.charAt(i) == ',' || json.charAt(i) == ' ')) i++;
        }
        return map;
    }

    // ── Helpers ───────────────────────────────────────────────

    private static int nextUnescapedQuote(String s, int from) {
        for (int i = from; i < s.length(); i++) {
            if (s.charAt(i) == '\\') { i++; continue; }
            if (s.charAt(i) == '"')  return i;
        }
        throw new IllegalArgumentException("Unterminated string in JSON: " + s);
    }

    private static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static String unescape(String s) {
        return s.replace("\\\"", "\"").replace("\\\\", "\\");
    }

    @Override
    public String toString() {
        return "Packet{type=" + PacketType.name(type) + ", payload=" + toJson() + "}";
    }
}
