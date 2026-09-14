package com.cancache.perf;

import java.util.Map;
import java.util.stream.Collectors;

final class Json {
    private Json() { }

    static String encode(Object value) {
        if (value == null) return "null";
        if (value instanceof Number || value instanceof Boolean) return value.toString();
        if (value instanceof Map<?, ?> map)
            return map.entrySet().stream().map(entry -> encode(entry.getKey().toString()) + ": " + encode(entry.getValue()))
                    .collect(Collectors.joining(",\n", "{\n", "\n}"));
        if (value instanceof Iterable<?> values) {
            var out = new StringBuilder("[");
            for (Object item : values) {
                if (out.length() > 1) out.append(", ");
                out.append(encode(item));
            }
            return out.append(']').toString();
        }
        var out = new StringBuilder("\"");
        for (char c : value.toString().toCharArray()) {
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 32) out.append(String.format("\\u%04x", (int) c));
                    else out.append(c);
                }
            }
        }
        return out.append('"').toString();
    }
}
