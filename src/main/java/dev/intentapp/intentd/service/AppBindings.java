package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;

import dev.intentapp.intentd.js.JsEngine.HostError;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.RpcException;

/**
 * The {@code ws.app.*} bindings (intentd {@code bindings/app}). Every
 * namespace but {@code question} runs only in the Assistant workspace.
 */
final class AppBindings {
    static final String ASSISTANT_ONLY = "ws.app.* is only available in the Assistant workspace";
    static final long MAX_HIGHLIGHT_DURATION_MS = 30_000;
    private static final List<String> ASSISTANT_NAMESPACES = List.of("workspaces", "agents", "chats", "proposal", "settings", "mcp",
            "specialists", "ui");

    /** A daemon call as the binding sees it: the result, or the raised error. */
    interface Rpc {
        Object call(String method, Map<String, Object> params);
    }

    private final AgentRuntime runtime;
    private final String workspaceId;
    private final String agentId;
    private final Rpc rpc;

    AppBindings(AgentRuntime runtime, String workspaceId, String agentId,
                Rpc rpc) {
        this.runtime = runtime;
        this.workspaceId = workspaceId;
        this.agentId = agentId;
        this.rpc = rpc;
    }

    @SuppressWarnings("unchecked")
    Object dispatch(String method, Object raw) {
        Map<?, ?> a = raw instanceof Map<?, ?> m ? m : Map.of();
        int dot = method.indexOf('.');
        String ns = dot < 0 ? method : method.substring(0, dot);
        String rest = dot < 0 ? "" : method.substring(dot + 1);
        var args = (Map<String, Object>) a;
        if (ns.equals("question")) {
            return switch (rest) {
                case "ask" -> runtime.pending.ask(agentId, args);
                default -> throw new HostError("host: unknown method `app.question." + rest + "`");
            };
        }
        if (!ASSISTANT_NAMESPACES.contains(ns)) {
            throw new HostError("host: unknown method `app." + method + "`");
        }
        if (!WorkspaceService.CHIEF_ID.equals(workspaceId)) {
            throw new HostError(ASSISTANT_ONLY);
        }
        return switch (ns) {
            case "proposal" -> switch (rest) {
                        case "show" -> show(args);
                        default -> unknown(method);
                    };
            case "ui" -> switch (rest) {
                        case "navigate" -> navigate(args);
                        case "highlight" -> highlight(args);
                        case "targets" -> uiTargets();
                        default -> unknown(method);
                    };
            case "specialists" -> switch (rest) {
                        case "list" -> specialistsList();
                        case "get" -> specialistsGet(args);
                        case "propose" -> specialistsPropose(args);
                        default -> unknown(method);
                    };
            case "settings" -> switch (rest) {
                        case "list" -> settingsList(args);
                        case "get" -> settingsGet(args);
                        case "propose" -> settingsPropose(raw);
                        default -> unknown(method);
                    };
            default -> throw new HostError("unsupported: ws.app." + ns + " is not available in this daemon yet");
        };
    }

    private static Object unknown(String method) {
        throw new HostError("host: unknown method `app." + method + "`");
    }

    /** The daemon error as intentd's {@code Error} renders it ({@code Display}). */
    static String domainText(RpcException e) {
        String text = AgentBindings.errorText(e);
        if (e.code() == RpcException.INVALID_PARAMS && !text.startsWith("invalid params: ") && !text.startsWith("not found: ")) {
            return "invalid params: " + text;
        }
        return text;
    }

    static boolean isNotFound(RpcException e) {
        return e.toError().get("data") instanceof Map<?, ?> d && "not-found".equals(d.get("code"));
    }

    private Object call(String method, Map<String, Object> params, Function<RpcException, String> onError) {
        try {
            return rpc.call(method, params);
        } catch (RpcException e) {
            throw new HostError(onError.apply(e));
        }
    }

    // ---- proposal ------------------------------------------------------------------------------

    /** {@code proposal_result}: the card as text and as a proposal resource item. */
    static Map<String, Object> proposalResult(Map<String, Object> proposal) {
        String name = proposal.get("preview") instanceof Map<?, ?> p && p.get("title") instanceof String t
                ? t
                : "Proposal";
        var wrapped = new LinkedHashMap<String, Object>();
        wrapped.put("ok", true);
        wrapped.put("proposal", proposal);
        var text = new LinkedHashMap<String, Object>();
        text.put("type", "text");
        text.put("text", Json.writePretty(wrapped));
        var resource = new LinkedHashMap<String, Object>();
        resource.put("uri", ToolBlocks.proposalResourceUri(proposal));
        resource.put("name", name);
        resource.put("mimeType", ToolBlocks.PROPOSAL_MIME);
        resource.put("text", Json.write(proposal));
        var item = new LinkedHashMap<String, Object>();
        item.put("type", "resource");
        item.put("resource", resource);
        var out = new LinkedHashMap<String, Object>();
        out.put("ok", true);
        out.put("proposal", proposal);
        out.put("__mcpContentItems", new ArrayList<Object>(List.of(text, item)));
        return out;
    }

    @SuppressWarnings("unchecked")
    private Object show(Map<String, Object> args) {
        if (!args.containsKey("proposal")) {
            throw new HostError("`proposal` is required");
        }
        Object proposal = args.get("proposal");
        if (proposal instanceof Map<?, ?> m && "rpc-call".equals(m.get("kind"))) {
            throw new HostError("Invalid proposal: `rpc-call` cards come only from ws.rpc.call / ws.rpc.batch");
        }
        if (!ToolBlocks.isValidProposal(proposal)) {
            throw new HostError("Invalid proposal: must have `kind` (one of workspace-create, workspace-transfer, settings-change, specialist-edit, bulk-op), `preview.title`, and `payload`");
        }
        return proposalResult((Map<String, Object>) proposal);
    }

    // ---- ui ------------------------------------------------------------------------------------

    private static String requiredTrimmed(Map<String, Object> args, String field) {
        if (!(args.get(field) instanceof String v)) {
            throw new HostError(field + " is required and must be a string");
        }
        if (v.strip().isEmpty()) {
            throw new HostError(field + " cannot be empty");
        }
        return v.strip();
    }

    /** {@code opt_i64}: an integer, or a string that parses as one. */
    static Long optLong(Map<String, Object> args, String key) {
        Object v = args.get(key);
        if (v instanceof Long l) {
            return l;
        }
        if (v instanceof Integer i) {
            return (long) i;
        }
        if (v instanceof Double d
                && d == Math.rint(d)
                && !Double.isInfinite(d)
                && Math.abs(d) < 9.2e18) {
            return d.longValue();
        }
        if (v instanceof String s) {
            try {
                return Long.parseLong(s);
            } catch (NumberFormatException e) {
                return null;
            }
        }
        return null;
    }

    private static Long duration(Map<String, Object> args) {
        Long d = optLong(args, "durationMs");
        if (d != null && (d <= 0 || d > MAX_HIGHLIGHT_DURATION_MS)) {
            throw new HostError("durationMs must be between 1 and " + MAX_HIGHLIGHT_DURATION_MS);
        }
        return d;
    }

    private Object navigate(Map<String, Object> args) {
        String route = requiredTrimmed(args, "route");
        String highlightId = args.get("highlightId") instanceof String s ? s : null;
        Long duration = duration(args);
        if (highlightId == null) {
            int hash = route.indexOf('#');
            if (hash >= 0) {
                String h = route.substring(hash + 1);
                while (h.startsWith("#")) {
                    h = h.substring(1);
                }
                highlightId = h.strip();
            }
        }
        var payload = new LinkedHashMap<String, Object>();
        payload.put("route", route);
        payload.put("workspaceId", workspaceId);
        if (highlightId != null && !highlightId.isEmpty()) {
            payload.put("highlightId", highlightId);
        }
        if (duration != null) {
            payload.put("durationMs", duration);
        }
        if (agentId != null) {
            payload.put("agentId", agentId);
        }
        runtime.events.publish("app:ui-navigate", workspaceId, new LinkedHashMap<>(payload));
        payload.put("ok", true);
        return payload;
    }

    private Object highlight(Map<String, Object> args) {
        String id = requiredTrimmed(args, "id");
        Long duration = duration(args);
        var payload = new LinkedHashMap<String, Object>();
        payload.put("id", id);
        payload.put("workspaceId", workspaceId);
        if (duration != null) {
            payload.put("durationMs", duration);
        }
        runtime.events.publish("app:ui-highlight", workspaceId, new LinkedHashMap<>(payload));
        payload.put("ok", true);
        return payload;
    }

    private static Object uiTargets() {
        try (InputStream in = AppBindings.class.getResourceAsStream("/dev/intentapp/intentd/app/ui-targets.json")) {
            if (in == null) {
                throw new HostError("internal error: bundled app UI targets are missing");
            }
            return Json.parse(new String(in.readAllBytes(), StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new HostError("internal error: " + e.getMessage());
        }
    }

    // ---- specialists ---------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private static Object withoutBundled(Object specialist) {
        if (specialist instanceof Map<?, ?> m) {
            var copy = new LinkedHashMap<>((Map<String, Object>) m);
            copy.remove("bundled");
            return copy;
        }
        return specialist;
    }

    private Object specialistsList() {
        var r = call("specialist.list", new LinkedHashMap<>(),
                e -> "specialist.list failed: " + domainText(e));
        if (!(r instanceof Map<?, ?> m) || !(m.get("specialists") instanceof List<?> list)) {
            throw new HostError("specialists.list returned invalid shape");
        }
        var out = new ArrayList<Object>();
        list.forEach(s -> out.add(withoutBundled(s)));
        return out;
    }

    private Map<?, ?> specialistGet(String id, boolean byText) {
        var p = new LinkedHashMap<String, Object>();
        p.put("id", id);
        var r = call("specialist.get", p,
                e -> (byText ? domainText(e).contains("not found") : isNotFound(e))
                        ? "Specialist not found: " + id
                        : "specialist.get failed: " + domainText(e));
        if (!(r instanceof Map<?, ?> m) || !m.containsKey("specialist")) {
            throw new HostError("specialists.get returned invalid shape");
        }
        return m;
    }

    private Object specialistsGet(Map<String, Object> args) {
        if (!(args.get("id") instanceof String id)) {
            throw new HostError("Specialist id is required");
        }
        return withoutBundled(specialistGet(id, false).get("specialist"));
    }

    private static String nonEmpty(Object v) {
        return v instanceof String s && !s.strip().isEmpty()
                ? s.strip()
                : null;
    }

    @SuppressWarnings("unchecked")
    private Object specialistsPropose(Map<String, Object> args) {
        Object opValue = args.containsKey("action") ? args.get("action") : args.get("operation");
        String operation = opValue instanceof String s
                ? s
                : args.containsKey("create")
                        ? "create"
                        : args.containsKey("edit")
                                ? "edit"
                                : args.containsKey("delete") ? "delete" : null;
        if (operation == null) {
            throw new HostError("propose() requires action/operation to be create, edit, or delete");
        }
        var payload = new LinkedHashMap<>(args);
        if (args.get(operation) instanceof Map<?, ?> op) {
            ((Map<String, Object>) op).forEach(payload::put);
        }
        String id = nonEmpty(payload.get("id"));
        String name = nonEmpty(payload.get("name"));
        Object promptRaw = payload.containsKey("prompt") ? payload.get("prompt") : payload.get("behaviorPrompt");
        String prompt = promptRaw instanceof String s ? s : null;
        Map<String, Object> current = new LinkedHashMap<>();
        if (operation.equals("edit") || operation.equals("delete")) {
            if (id == null) {
                throw new HostError("Specialist not found: (missing id)");
            }
            Object sp = specialistGet(id, true).get("specialist");
            current = sp instanceof Map<?, ?> m ? (Map<String, Object>) m : new LinkedHashMap<>();
        }
        String draftId = id != null ? id : nonEmpty(current.get("id"));
        if (draftId == null) {
            throw new HostError("Specialist id is required");
        }
        String draftName = name != null
                ? name
                : nonEmpty(current.get("name")) != null ? nonEmpty(current.get("name")) : "";
        String draftPrompt = prompt != null
                ? prompt
                : current.get("behaviorPrompt") instanceof String s ? s : "";
        if (!operation.equals("delete")) {
            if (draftName.isEmpty()) {
                throw new HostError("Specialist name is required");
            }
            if (draftPrompt.strip().isEmpty()) {
                throw new HostError("Specialist prompt is required");
            }
        }
        String description = nonEmpty(payload.get("description")) != null
                ? nonEmpty(payload.get("description"))
                : nonEmpty(current.get("description")) != null ? nonEmpty(current.get("description")) : "Custom specialist";
        String model = nonEmpty(payload.get("model")) != null
                ? nonEmpty(payload.get("model"))
                : nonEmpty(current.get("model")) != null ? nonEmpty(current.get("model")) : "";
        boolean editable = !operation.equals("delete");
        var fields = new ArrayList<Object>();
        fields.add(field("name", "Name", draftName, current.get("name"), editable,
                false));
        fields.add(field("description", "Description", description, current.get("description"), editable,
                true));
        fields.add(field("model", "Model", model, current.get("model"), editable,
                false));
        fields.add(field("prompt", "Prompt", draftPrompt, current.get("behaviorPrompt"), editable,
                true));
        String verb = switch (operation) {
            case "create" -> "Create";
            case "edit" -> "Edit";
            case "delete" -> "Delete";
            default -> "Modify";
        };
        var pl = new LinkedHashMap<String, Object>();
        pl.put("operation", operation);
        pl.put("id", draftId);
        pl.put("name", draftName);
        pl.put("description", description);
        pl.put("model", model);
        pl.put("prompt", draftPrompt);
        pl.put("behaviorPrompt", draftPrompt);
        var preview = new LinkedHashMap<String, Object>();
        preview.put("title", verb + " specialist: " + (draftName.isEmpty() ? draftId : draftName));
        preview.put("summary", operation.equals("delete") ? "Deletes the file-based specialist or removes a user override for a built-in specialist." : "Review and edit the specialist fields before applying.");
        preview.put("fields", fields);
        preview.put("warnings", operation.equals("delete") ? new ArrayList<Object>(List.of("Applying this proposal dispatches the same delete action used by the specialist editor.")) : null);
        var proposal = new LinkedHashMap<String, Object>();
        proposal.put("kind", "specialist-edit");
        proposal.put("applyToolCallId", "specialist-edit-" + UUID.randomUUID());
        proposal.put("payload", pl);
        proposal.put("preview", preview);
        return proposalResult(proposal);
    }

    private static Map<String, Object> field(String key, String label, String value,
            Object before, boolean editable, boolean multiline) {
        var f = new LinkedHashMap<String, Object>();
        f.put("key", key);
        f.put("label", label);
        if (before instanceof String) {
            f.put("before", before);
            f.put("after", value);
        } else {
            f.put("value", value);
        }
        f.put("editable", editable);
        if (multiline) {
            f.put("multiline", true);
        }
        return f;
    }

    // ---- settings ------------------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private Object settingsList(Map<String, Object> args) {
        boolean includeValues = !(args.get("includeValues") instanceof Boolean b) || b;
        String category = args.get("category") instanceof String s ? s : null;
        var r = call("settings.list", new LinkedHashMap<>(),
                e -> "settings.list failed: " + domainText(e));
        if (!(r instanceof Map<?, ?> m) || !(m.get("settings") instanceof List<?> all)) {
            throw new HostError("settings.list returned invalid shape");
        }
        var out = new ArrayList<Object>();
        for (Object setting : all) {
            if (category != null && !(setting instanceof Map<?, ?> sm && category.equals(sm.get("category")))) {
                continue;
            }
            if (!includeValues && setting instanceof Map<?, ?> sm) {
                var copy = new LinkedHashMap<>((Map<String, Object>) sm);
                copy.remove("value");
                out.add(copy);
            } else {
                out.add(setting);
            }
        }
        return out;
    }

    private Map<?, ?> settingGet(String path, Function<RpcException, String> onError) {
        var p = new LinkedHashMap<String, Object>();
        p.put("path", path);
        var r = call("settings.get", p, onError);
        if (!(r instanceof Map<?, ?> m) || !m.containsKey("definition")) {
            throw new HostError("settings.get returned invalid shape");
        }
        return m;
    }

    @SuppressWarnings("unchecked")
    private Object settingsGet(Map<String, Object> args) {
        if (!(args.get("path") instanceof String path)) {
            throw new HostError("get(path) requires a setting path");
        }
        var r = settingGet(path, e -> "settings.get failed: " + domainText(e));
        Object def = r.get("definition");
        if (!(def instanceof Map<?, ?> d)) {
            return def;
        }
        var merged = new LinkedHashMap<>((Map<String, Object>) d);
        merged.put("value", r.get("value"));
        merged.put("valueRedacted", Boolean.TRUE.equals(merged.get("sensitive")));
        return merged;
    }

    /** Rust's {@code f64} Display: integral values without a fraction. */
    static String f64(double d) {
        if (d == Math.rint(d) && !Double.isInfinite(d) && Math.abs(d) < 1e15) {
            return Long.toString((long) d);
        }
        return Double.toString(d);
    }

    private static void validateValue(String path, Map<?, ?> def,
            Object value) {
        Function<String, HostError> invalid = reason -> new HostError("Invalid app setting change: " + path + ": " + reason);
        if (value == null) {
            if (def.containsKey("defaultValue")) {
                throw invalid.apply("this setting cannot be cleared; propose a value");
            }
            return;
        }
        String type = def.get("type") instanceof String t ? t : "";
        switch (type) {
            case "boolean" -> {
                if (!(value instanceof Boolean)) {
                    throw invalid.apply("expected true or false");
                }
            }
            case "string" -> {
                if (!(value instanceof String)) {
                    throw invalid.apply("expected a string");
                }
            }
            case "object" -> {
                if (!(value instanceof Map<?, ?> || value instanceof List<?>)) {
                    throw invalid.apply("expected an object or array");
                }
            }
            case "enum" -> {
                var allowed = new ArrayList<String>();
                if (def.get("enumValues") instanceof List<?> l) {
                    l.forEach(v -> {
                        if (v instanceof String s) {
                            allowed.add(s);
                        }
                    });
                }
                if (!(value instanceof String s && allowed.contains(s))) {
                    throw invalid.apply("must be one of [" + String.join(", ", allowed) + "]");
                }
            }
            case "number" -> {
                if (!(value instanceof Number n)) {
                    throw invalid.apply("expected a number");
                }
                double x = n.doubleValue();
                if (def.get("min") instanceof Number min && x < min.doubleValue()) {
                    throw invalid.apply("must be >= " + f64(min.doubleValue()));
                }
                if (def.get("max") instanceof Number max && x > max.doubleValue()) {
                    throw invalid.apply("must be <= " + f64(max.doubleValue()));
                }
            }
            default -> {
                // any value
            }
        }
    }

    private record Validated(Map<?, ?> change,
            Map<?, ?> definition, boolean hasValue, Object current) {}

    private Object settingsPropose(Object args) {
        List<?> changes;
        if (args instanceof List<?> l) {
            changes = l;
        } else if (args instanceof Map<?, ?> m && m.get("changes") instanceof List<?> l) {
            changes = l;
        } else {
            throw new HostError("propose() requires an array of changes or { changes: [...] }");
        }
        if (changes.isEmpty()) {
            throw new HostError("propose() requires at least one change");
        }
        var validated = new ArrayList<Validated>();
        for (Object c : changes) {
            Map<?, ?> change = c instanceof Map<?, ?> m ? m : Map.of();
            if (!(change.get("path") instanceof String path)) {
                throw new HostError("Each change must have a 'path' field");
            }
            if (!change.containsKey("value")) {
                throw new HostError("Change for '" + path + "' must have a 'value' field");
            }
            var r = settingGet(path, e -> isNotFound(e) ? "Unknown app setting path: " + path : "settings.get failed: " + domainText(e));
            if (!(r.get("definition") instanceof Map<?, ?> def)) {
                throw new HostError("settings.get returned invalid shape");
            }
            if (Boolean.TRUE.equals(def.get("sensitive"))) {
                throw new HostError("Invalid app setting change: " + path + " setting is sensitive and cannot be changed via MCP proposals");
            }
            if (!Boolean.TRUE.equals(def.get("proposable"))) {
                throw new HostError("Invalid app setting change: " + path + " cannot be changed from a chat card (read-only or security-relevant); point the user to Settings instead");
            }
            validateValue(path, def, change.get("value"));
            validated.add(new Validated(change, def, r.containsKey("value"), r.get("value")));
        }
        var payloadChanges = new ArrayList<Object>();
        var fields = new ArrayList<Object>();
        for (var v : validated) {
            var pc = new LinkedHashMap<String, Object>();
            pc.put("path", v.change().get("path"));
            pc.put("value", v.change().get("value"));
            pc.put("reason", v.change().get("reason"));
            pc.put("apply", v.definition().get("apply"));
            payloadChanges.add(pc);
            String label = v.definition().get("label") instanceof String s ? s : "Setting";
            Object nv = v.change().get("value");
            String after = nv instanceof String s ? s : Json.write(nv);
            String before = !v.hasValue()
                    ? "null"
                    : v.current() instanceof String s ? s : Json.write(v.current());
            String type = v.definition().get("type") instanceof String t ? t : "";
            var f = new LinkedHashMap<String, Object>();
            f.put("key", v.change().get("path"));
            f.put("label", label);
            f.put("before", before);
            f.put("after", after);
            f.put("editable", true);
            f.put("multiline", type.equals("object") || type.equals("array"));
            fields.add(f);
        }
        String title;
        String summary;
        if (validated.size() == 1) {
            var only = validated.getFirst();
            String label = only.definition().get("label") instanceof String s ? s : "Setting";
            String valueStr = Json.write(only.change().get("value"));
            title = label + ": " + valueStr;
            summary = "Switch the " + label.toLowerCase(Locale.ROOT) + " to " + valueStr + ".";
        } else {
            var labels = new ArrayList<String>();
            validated.forEach(v -> {
                if (v.definition().get("label") instanceof String s) {
                    labels.add(s);
                }
            });
            title = "Update " + validated.size() + " settings";
            summary = String.join(", ", labels);
        }
        var payload = new LinkedHashMap<String, Object>();
        payload.put("changes", payloadChanges);
        var preview = new LinkedHashMap<String, Object>();
        preview.put("title", title);
        preview.put("summary", summary);
        preview.put("applyLabel", "Apply");
        preview.put("fields", fields);
        var proposal = new LinkedHashMap<String, Object>();
        proposal.put("kind", "settings-change");
        proposal.put("applyToolCallId", "settings-change-" + UUID.randomUUID());
        proposal.put("payload", payload);
        proposal.put("preview", preview);
        return proposalResult(proposal);
    }
}
