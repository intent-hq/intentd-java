package dev.intentapp.intentd.rpc;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Typed access to named JSON-RPC params with protocol-shaped -32602 errors. */
public record Params(Map<String, Object> raw) {
    public boolean has(String name) {
        return raw.containsKey(name) && raw.get(name) != null;
    }

    public String requireString(String name) {
        Object value = raw.get(name);
        if (value == null) {
            throw RpcException.invalidParams("Missing required parameter: " + name);
        }
        if (!(value instanceof String s)) {
            throw RpcException.invalidParams(name + " must be a string");
        }
        return s;
    }

    public String optString(String name) {
        Object value = raw.get(name);
        if (value == null) {
            return null;
        }
        if (!(value instanceof String s)) {
            throw RpcException.invalidParams(name + " must be a string");
        }
        return s;
    }

    public Long optLong(String name) {
        Object value = raw.get(name);
        if (value == null) {
            return null;
        }
        if (value instanceof Long l) {
            return l;
        }
        if (value instanceof Double d && d == Math.rint(d)) {
            return d.longValue();
        }
        throw RpcException.invalidParams(name + " must be an integer");
    }

    public List<String> optStringList(String name) {
        Object value = raw.get(name);
        if (value == null) {
            return null;
        }
        if (value instanceof String s) {
            return List.of(s);
        }
        if (!(value instanceof List<?> list)) {
            throw RpcException.invalidParams(name + " must be a string array");
        }
        var out = new ArrayList<String>(list.size());
        for (Object item : list) {
            if (!(item instanceof String s)) {
                throw RpcException.invalidParams(name + " must be a string array");
            }
            out.add(s);
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> optObject(String name) {
        Object value = raw.get(name);
        if (value == null) {
            return null;
        }
        if (!(value instanceof Map<?, ?> map)) {
            throw RpcException.invalidParams(name + " must be an object");
        }
        return (Map<String, Object>) map;
    }
}
