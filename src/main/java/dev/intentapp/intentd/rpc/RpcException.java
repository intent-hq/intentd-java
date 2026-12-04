package dev.intentapp.intentd.rpc;

import java.util.LinkedHashMap;
import java.util.Map;

/** A JSON-RPC error with the codes from protocol §9. */
public final class RpcException extends RuntimeException {
    public static final int INVALID_REQUEST = -32600;
    public static final int METHOD_NOT_FOUND = -32601;
    public static final int INVALID_PARAMS = -32602;
    public static final int INTERNAL = -32603;
    public static final int UNAUTHORIZED = -32001;
    public static final int CONFLICT = -32005;

    private final int code;
    private final Object data;

    public RpcException(int code, String message, Map<String, Object> data) {
        super(message);
        this.code = code;
        this.data = data;
    }

    private RpcException(int code, String message, Object data,
                         boolean raw) {
        super(message);
        this.code = code;
        this.data = data;
    }

    /**
     * intentd's {@code Error::Internal}: {@code domain_to_rpc} sends the bare
     * message "Internal error" and the detail as a string {@code data}.
     */
    public static RpcException internal(String detail) {
        return new RpcException(INTERNAL, "Internal error", detail, true);
    }

    /** The detail of an {@link #internal} error, or the message otherwise. */
    public String detail() {
        return data instanceof String s ? s : getMessage();
    }

    public static RpcException invalidParams(String message) {
        return new RpcException(INVALID_PARAMS, message, Map.of("code", "invalid-params"));
    }

    /** intentd's {@code Error::Unsupported}: "unsupported: …" with no data. */
    public static RpcException unsupported(String detail) {
        return new RpcException(INTERNAL, "unsupported: " + detail, null);
    }

    /**
     * intentd's {@code Error::Forbidden}: -32003 "Forbidden" with {@code data
     * {code, detail}}.
     */
    public static RpcException forbidden(String detail) {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "forbidden");
        data.put("detail", detail);
        return new RpcException(-32003, "Forbidden", data);
    }

    public static RpcException notFound(String message) {
        return new RpcException(INVALID_PARAMS, message, Map.of("code", "not-found"));
    }

    public static RpcException conflict(Map<String, Object> current) {
        var data = new LinkedHashMap<String, Object>();
        data.put("code", "conflict");
        data.put("current", current);
        // intentd's domain_to_rpc sends the bare message "Conflict".
        return new RpcException(CONFLICT, "Conflict", data);
    }

    public int code() {
        return code;
    }

    /** The error's {@code data} (null when none). */
    public Object data() {
        return data;
    }

    public Map<String, Object> toError() {
        var error = new LinkedHashMap<String, Object>();
        error.put("code", code);
        error.put("message", getMessage());
        if (data != null) {
            error.put("data", data);
        }
        return error;
    }
}
