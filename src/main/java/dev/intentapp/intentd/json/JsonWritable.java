package dev.intentapp.intentd.json;

import dev.intentapp.intentd.json.Json.Writer;

/**
 * Direct zero-map JSON serializer: types implementing this interface stream
 * their fields straight into {@link Json.Writer}'s pooled UTF-8 byte buffer.
 */
@FunctionalInterface
public interface JsonWritable {
    void writeTo(Writer out);
}
