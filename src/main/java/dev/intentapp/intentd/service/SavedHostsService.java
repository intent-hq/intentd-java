package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;

import dev.intentapp.intentd.config.SecretStore;
import dev.intentapp.intentd.event.EventBus;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.store.Store;

/**
 * Owner-only saved hosts registry ({@code savedHosts.*}, intentd
 * {@code saved_host_ops.rs}): metadata lives in {@code settings} under
 * {@code savedHosts.records} and each host's bearer token lives exclusively
 * in {@link SecretStore} under {@code savedHosts.<id>.token}.
 */
public final class SavedHostsService {
    static final String STATE_KEY = "savedHosts.records";
    static final String CHANGED_EVENT = "savedHosts:changed";
    private static final int MAX_SAVED_HOSTS = 256;
    private static final int MAX_LABEL_BYTES = 128;
    private static final int MAX_HOST_BYTES = 256;
    private static final int MAX_HOSTS_LEN = 32;
    private static final int MAX_TOKEN_BYTES = 4096;

    private final Store store;
    private final EventBus events;
    private final SecretStore secrets;
    private final Supplier<String> ownFingerprint;
    private final Object lock = new Object();

    public SavedHostsService(Store store, EventBus events, SecretStore secrets,
            Supplier<String> ownFingerprint) {
        this.store = store;
        this.events = events;
        this.secrets = secrets;
        this.ownFingerprint = ownFingerprint;
    }

    public void register(Router router) {
        router.register("savedHosts.list",
                (p, c) -> {
                    Executor.requireOwner(c, "savedHosts.list");
                    return list();
                });
        router.register("savedHosts.upsert",
                (p, c) -> {
                    Executor.requireOwner(c, "savedHosts.upsert");
                    return upsert(p.raw());
                });
        router.register("savedHosts.remove",
                (p, c) -> {
                    Executor.requireOwner(c, "savedHosts.remove");
                    return remove(p.raw());
                });
        router.register("savedHosts.exportSecrets",
                (p, c) -> {
                    Executor.requireOwner(c, "savedHosts.exportSecrets");
                    return exportSecrets();
                });
    }

    static String tokenAccount(String id) {
        return "savedHosts." + id + ".token";
    }

    static String normalizedFpHex(String fp) {
        if (fp == null || fp.isEmpty()) {
            return null;
        }
        StringBuilder sb = new StringBuilder(fp.length());
        for (int i = 0; i < fp.length(); i++) {
            char ch = fp.charAt(i);
            if ((ch >= '0' && ch <= '9')
                    || (ch >= 'a' && ch <= 'f')
                    || (ch >= 'A' && ch <= 'F')) {
                sb.append(Character.toUpperCase(ch));
            }
        }
        return sb.isEmpty() ? null : sb.toString();
    }

    static String identity(String fingerprint, String host, int port,
                           String tcAddress) {
        String fp = normalizedFpHex(fingerprint);
        if (fp != null) {
            return "fp:" + fp;
        }
        String hostKey = host == null ? "" : host.trim().toLowerCase(Locale.ROOT);
        if (!hostKey.isEmpty()) {
            return "addr:" + hostKey + ":" + port;
        }
        return "tc:" + (tcAddress == null ? "" : tcAddress.trim());
    }

    private Map<String, Object> list() {
        synchronized (lock) {
            return Map.of("hosts", toJsonList(loadRecords()));
        }
    }

    private Map<String, Object> exportSecrets() {
        synchronized (lock) {
            List<SavedHostRecord> records = loadRecords();
            List<Map<String, Object>> out = new ArrayList<>(records.size());
            for (SavedHostRecord r : records) {
                Map<String, Object> m = r.toMap();
                String token = secrets.load(tokenAccount(r.id));
                m.put("token", token == null ? "" : token);
                out.add(m);
            }
            return Map.of("hosts", out);
        }
    }

    public Map<String, Object> upsert(Map<String, Object> params) {
        Object rawHostsObj = params.get("hosts");
        if (!(rawHostsObj instanceof List<?> rawHosts)) {
            throw RpcException.invalidParams("hosts must be an array");
        }
        if (rawHosts.size() > MAX_SAVED_HOSTS) {
            throw RpcException.invalidParams("hosts may contain at most " + MAX_SAVED_HOSTS + " entries");
        }
        String mode;
        Object rawMode = params.get("mode");
        if (rawMode == null) {
            mode = "sync";
        } else if (rawMode instanceof String s && ("import".equals(s) || "sync".equals(s))) {
            mode = s;
        } else {
            throw RpcException.invalidParams("mode must be \"import\" or \"sync\"");
        }
        boolean replaceAll = Boolean.TRUE.equals(params.get("replaceAll"));
        String ownFp = ownFingerprint == null ? null : normalizedFpHex(ownFingerprint.get());

        synchronized (lock) {
            List<SavedHostRecord> stored = new ArrayList<>(loadRecords());
            List<Map<String, Object>> items = new ArrayList<>(rawHosts.size());
            Set<String> keptIds = new HashSet<>();
            int addedCount = 0;
            boolean anyFailed = false;

            for (Object raw : rawHosts) {
                ParsedInput input;
                try {
                    input = parseInput(raw);
                } catch (RpcException e) {
                    anyFailed = true;
                    String label = raw instanceof Map<?, ?> m && m.get("label") instanceof String s
                            ? s
                            : "";
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("identity", "");
                    item.put("label", label);
                    item.put("status", "failed");
                    item.put("code", "invalid-host");
                    item.put("error", e.getMessage());
                    items.add(item);
                    continue;
                }

                String idKey = identity(input.fingerprint, input.host, input.port, input.tcAddress);
                String incomingFp = normalizedFpHex(input.fingerprint);
                if (ownFp != null && ownFp.equals(incomingFp)) {
                    Map<String, Object> item = new LinkedHashMap<>();
                    item.put("identity", idKey);
                    item.put("label", input.label);
                    item.put("status", "skipped-self");
                    items.add(item);
                    continue;
                }

                int existingIdx = -1;
                for (int i = 0; i < stored.size(); i++) {
                    SavedHostRecord r = stored.get(i);
                    if ((input.id != null && input.id.equals(r.id)) || r.identity().equals(idKey)) {
                        existingIdx = i;
                        break;
                    }
                }

                if ("import".equals(mode)) {
                    if (existingIdx >= 0) {
                        String id = stored.get(existingIdx).id;
                        keptIds.add(id);
                        Map<String, Object> item = new LinkedHashMap<>();
                        item.put("id", id);
                        item.put("identity", idKey);
                        item.put("label", input.label);
                        item.put("status", "already-present");
                        items.add(item);
                        continue;
                    }
                    if (input.token == null) {
                        items.add(failedItem(idKey, input.label, "missing-token", "missing bearer token"));
                        continue;
                    }
                    if (stored.size() >= MAX_SAVED_HOSTS) {
                        items.add(failedItem(idKey, input.label, "limit-reached", "saved hosts limit (" + MAX_SAVED_HOSTS + ") reached"));
                        continue;
                    }
                    String id = allocateId(input.id, stored);
                    storeToken(id, input.token);
                    stored.add(input.toRecord(id));
                    keptIds.add(id);
                    addedCount++;
                    items.add(statusItem(id, idKey, input.label, "copied"));
                } else {
                    if (existingIdx >= 0) {
                        String id = stored.get(existingIdx).id;
                        if (input.token != null) {
                            storeToken(id, input.token);
                        }
                        stored.set(existingIdx, input.toRecord(id));
                        keptIds.add(id);
                        items.add(statusItem(id, idKey, input.label, "updated"));
                    } else {
                        if (input.token == null) {
                            anyFailed = true;
                            items.add(failedItem(idKey, input.label, "missing-token", "missing bearer token"));
                            continue;
                        }
                        if (stored.size() >= MAX_SAVED_HOSTS) {
                            anyFailed = true;
                            items.add(failedItem(idKey, input.label, "limit-reached", "saved hosts limit (" + MAX_SAVED_HOSTS + ") reached"));
                            continue;
                        }
                        String id = allocateId(input.id, stored);
                        storeToken(id, input.token);
                        stored.add(input.toRecord(id));
                        keptIds.add(id);
                        addedCount++;
                        items.add(statusItem(id, idKey, input.label, "copied"));
                    }
                }
            }

            if ("sync".equals(mode) && replaceAll && !anyFailed) {
                List<String> removed = new ArrayList<>();
                stored.removeIf(r -> {
                    boolean drop = !keptIds.contains(r.id);
                    if (drop) {
                        removed.add(r.id);
                    }
                    return drop;
                });
                for (String id : removed) {
                    deleteTokenQuietly(id);
                }
            }

            saveRecords(stored);
            List<Map<String, Object>> hostsJson = toJsonList(stored);
            if ("import".equals(mode)) {
                if (addedCount > 0) {
                    publishChanged("imported", addedCount, hostsJson);
                }
            } else {
                publishChanged("updated", stored.size(), hostsJson);
            }
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("items", items);
            result.put("hosts", hostsJson);
            return result;
        }
    }

    private Map<String, Object> remove(Map<String, Object> params) {
        String id = params.get("id") instanceof String s ? s.trim() : "";
        if (id.isEmpty()) {
            throw RpcException.invalidParams("id is required");
        }
        synchronized (lock) {
            List<SavedHostRecord> stored = new ArrayList<>(loadRecords());
            int before = stored.size();
            stored.removeIf(r -> r.id.equals(id));
            if (stored.size() != before) {
                saveRecords(stored);
                deleteTokenQuietly(id);
                publishChanged("removed", stored.size(), toJsonList(stored));
            }
            return Map.of("ok", true);
        }
    }

    private void publishChanged(String action, int count, List<Map<String, Object>> hosts) {
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("action", action);
        data.put("count", count);
        data.put("hosts", hosts);
        events.publish(CHANGED_EVENT, "", data);
    }

    private void storeToken(String id, String token) {
        try {
            secrets.store(tokenAccount(id), token);
        } catch (IOException e) {
            throw new RpcException(RpcException.INTERNAL, "failed to store saved host token: " + e.getMessage(), null);
        }
    }

    private void deleteTokenQuietly(String id) {
        try {
            secrets.delete(tokenAccount(id));
        } catch (IOException ignored) {
            // Best-effort cleanup of deleted saved host token.
        }
    }

    private static String allocateId(String candidate, List<SavedHostRecord> stored) {
        if (candidate != null && stored.stream().noneMatch(r -> r.id.equals(candidate))) {
            return candidate;
        }
        return "sh-" + UUID.randomUUID();
    }

    private static Map<String, Object> statusItem(String id, String idKey, String label,
            String status) {
        Map<String, Object> item = new LinkedHashMap<>();
        item.put("id", id);
        item.put("identity", idKey);
        item.put("label", label);
        item.put("status", status);
        return item;
    }

    private static Map<String, Object> failedItem(String idKey, String label, String code,
            String error) {
        Map<String, Object> item = new LinkedHashMap<>();
        item.put("identity", idKey);
        item.put("label", label);
        item.put("status", "failed");
        item.put("code", code);
        item.put("error", error);
        return item;
    }

    private List<SavedHostRecord> loadRecords() {
        String raw = store.tx(db -> store.getSetting(db, STATE_KEY)).orElse(null);
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        try {
            if (!(Json.parse(raw) instanceof List<?> list)) {
                return List.of();
            }
            List<SavedHostRecord> out = new ArrayList<>(list.size());
            for (Object entry : list) {
                if (entry instanceof Map<?, ?> m) {
                    SavedHostRecord r = SavedHostRecord.fromMap(m);
                    if (r != null) {
                        out.add(r);
                    }
                }
            }
            return out;
        } catch (RuntimeException ignored) {
            return List.of();
        }
    }

    private void saveRecords(List<SavedHostRecord> records) {
        String encoded = Json.write(toJsonList(records));
        store.tx(db -> {
            store.setSetting(db, STATE_KEY, encoded);
            return null;
        });
    }

    private static List<Map<String, Object>> toJsonList(List<SavedHostRecord> records) {
        List<Map<String, Object>> out = new ArrayList<>(records.size());
        for (SavedHostRecord r : records) {
            out.add(r.toMap());
        }
        return out;
    }

    private static String optionalStr(Map<?, ?> obj, String key,
            int maxBytes) {
        Object val = obj.get(key);
        if (val == null) {
            return null;
        }
        if (!(val instanceof String s)) {
            throw RpcException.invalidParams(key + " must be a string");
        }
        String trimmed = s.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        if (trimmed.getBytes(StandardCharsets.UTF_8).length > maxBytes || hasControlChar(trimmed)) {
            throw RpcException.invalidParams(key + " must be at most " + maxBytes + " bytes with no control characters");
        }
        return trimmed;
    }

    private static boolean hasControlChar(String s) {
        for (int i = 0; i < s.length(); i++) {
            if (Character.isISOControl(s.charAt(i))) {
                return true;
            }
        }
        return false;
    }

    private static ParsedInput parseInput(Object raw) {
        if (!(raw instanceof Map<?, ?> obj)) {
            throw RpcException.invalidParams("each host entry must be an object");
        }
        String id = optionalStr(obj, "id", MAX_LABEL_BYTES);
        String label = optionalStr(obj, "label", MAX_LABEL_BYTES);
        if (label == null) {
            throw RpcException.invalidParams("host label is required");
        }
        String host = optionalStr(obj, "host", MAX_HOST_BYTES);
        if (host == null) {
            host = "";
        }
        String tcAddress = optionalStr(obj, "tcAddress", MAX_HOST_BYTES);
        if (host.isEmpty() && tcAddress == null) {
            throw RpcException.invalidParams("host entry requires a non-empty host or tcAddress");
        }
        Object rawPort = obj.get("port");
        if (!(rawPort instanceof Number n) || n.doubleValue() != n.longValue()) {
            throw RpcException.invalidParams("port must be an integer 1..=65535");
        }
        long portLong = n.longValue();
        if (portLong < 1 || portLong > 65535) {
            throw RpcException.invalidParams("port must be an integer 1..=65535");
        }
        int port = (int) portLong;

        String fingerprint = optionalStr(obj, "fingerprint", MAX_HOST_BYTES);
        if (fingerprint == null) {
            fingerprint = "";
        }

        List<String> hosts = new ArrayList<>();
        Object rawHosts = obj.get("hosts");
        if (rawHosts == null) {
            if (!host.isEmpty()) {
                hosts.add(host);
            }
        } else if (rawHosts instanceof List<?> items) {
            if (items.size() > MAX_HOSTS_LEN) {
                throw RpcException.invalidParams("hosts may contain at most " + MAX_HOSTS_LEN + " entries");
            }
            for (Object item : items) {
                if (!(item instanceof String s)) {
                    throw RpcException.invalidParams("each entry in hosts must be a non-empty string");
                }
                String trimmed = s.trim();
                if (trimmed.isEmpty() || trimmed.getBytes(StandardCharsets.UTF_8).length > MAX_HOST_BYTES) {
                    throw RpcException.invalidParams("each entry in hosts must be a non-empty string");
                }
                boolean dup = false;
                for (String existing : hosts) {
                    if (existing.equalsIgnoreCase(trimmed)) {
                        dup = true;
                        break;
                    }
                }
                if (!dup) {
                    hosts.add(trimmed);
                }
            }
        } else {
            throw RpcException.invalidParams("hosts must be an array of strings");
        }

        String hostname = optionalStr(obj, "hostname", MAX_HOST_BYTES);
        boolean detectHosts = true;
        Object rawDetect = obj.get("detectHosts");
        if (rawDetect != null) {
            if (!(rawDetect instanceof Boolean b)) {
                throw RpcException.invalidParams("detectHosts must be a boolean");
            }
            detectHosts = b;
        }
        String accent = optionalStr(obj, "accent", MAX_LABEL_BYTES);
        String deviceIcon = optionalStr(obj, "deviceIcon", MAX_LABEL_BYTES);
        String detectedDeviceKind = optionalStr(obj, "detectedDeviceKind", MAX_LABEL_BYTES);
        String daemonMode = optionalStr(obj, "daemonMode", MAX_LABEL_BYTES);
        if (daemonMode != null
                && !"regular".equals(daemonMode)
                && !"node".equals(daemonMode)
                && !"orchestrator".equals(daemonMode)) {
            throw RpcException.invalidParams("daemonMode must be \"regular\", \"node\", or \"orchestrator\"");
        }
        long updatedAt = System.currentTimeMillis();
        Object rawUpdated = obj.get("updatedAt");
        if (rawUpdated != null) {
            if (!(rawUpdated instanceof Number u)) {
                throw RpcException.invalidParams("updatedAt must be a number");
            }
            updatedAt = u.longValue();
        }
        String token = null;
        Object rawToken = obj.get("token");
        if (rawToken != null) {
            if (!(rawToken instanceof String s)) {
                throw RpcException.invalidParams("token must be a string");
            }
            if (!s.isEmpty()) {
                if (s.getBytes(StandardCharsets.UTF_8).length > MAX_TOKEN_BYTES) {
                    throw RpcException.invalidParams("token must be at most " + MAX_TOKEN_BYTES + " bytes");
                }
                token = s;
            }
        }
        return new ParsedInput(
                id,
                label,
                host,
                hosts,
                port,
                fingerprint,
                tcAddress,
                hostname,
                detectHosts,
                accent,
                deviceIcon,
                detectedDeviceKind,
                daemonMode,
                updatedAt,
                token);
    }

    private record ParsedInput(
            String id,
            String label,
            String host,
            List<String> hosts,
            int port,
            String fingerprint,
            String tcAddress,
            String hostname,
            boolean detectHosts,
            String accent,
            String deviceIcon,
            String detectedDeviceKind,
            String daemonMode,
            long updatedAt,
            String token) {
        SavedHostRecord toRecord(String assignedId) {
            return new SavedHostRecord(
                    assignedId,
                    label,
                    host,
                    hosts,
                    port,
                    fingerprint,
                    tcAddress,
                    hostname,
                    detectHosts,
                    accent,
                    deviceIcon,
                    detectedDeviceKind,
                    daemonMode,
                    updatedAt);
        }
    }

    private record SavedHostRecord(
            String id,
            String label,
            String host,
            List<String> hosts,
            int port,
            String fingerprint,
            String tcAddress,
            String hostname,
            boolean detectHosts,
            String accent,
            String deviceIcon,
            String detectedDeviceKind,
            String daemonMode,
            long updatedAt) {
        String identity() {
            return SavedHostsService.identity(fingerprint, host, port, tcAddress);
        }

        Map<String, Object> toMap() {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", id);
            m.put("label", label);
            m.put("host", host);
            m.put("hosts", hosts);
            m.put("port", port);
            m.put("fingerprint", fingerprint);
            if (tcAddress != null) {
                m.put("tcAddress", tcAddress);
            }
            if (hostname != null) {
                m.put("hostname", hostname);
            }
            m.put("detectHosts", detectHosts);
            if (accent != null) {
                m.put("accent", accent);
            }
            if (deviceIcon != null) {
                m.put("deviceIcon", deviceIcon);
            }
            if (detectedDeviceKind != null) {
                m.put("detectedDeviceKind", detectedDeviceKind);
            }
            if (daemonMode != null) {
                m.put("daemonMode", daemonMode);
            }
            m.put("updatedAt", updatedAt);
            return m;
        }

        static SavedHostRecord fromMap(Map<?, ?> m) {
            String id = m.get("id") instanceof String s ? s : null;
            String label = m.get("label") instanceof String s ? s : null;
            if (id == null || label == null) {
                return null;
            }
            String host = m.get("host") instanceof String s ? s : "";
            List<String> hosts = new ArrayList<>();
            if (m.get("hosts") instanceof List<?> list) {
                for (Object item : list) {
                    if (item instanceof String s) {
                        hosts.add(s);
                    }
                }
            }
            int port = m.get("port") instanceof Number n ? n.intValue() : 0;
            String fingerprint = m.get("fingerprint") instanceof String s ? s : "";
            String tcAddress = m.get("tcAddress") instanceof String s ? s : null;
            String hostname = m.get("hostname") instanceof String s ? s : null;
            boolean detectHosts = m.get("detectHosts") instanceof Boolean b ? b : true;
            String accent = m.get("accent") instanceof String s ? s : null;
            String deviceIcon = m.get("deviceIcon") instanceof String s ? s : null;
            String detectedDeviceKind = m.get("detectedDeviceKind") instanceof String s ? s : null;
            String daemonMode = m.get("daemonMode") instanceof String s ? s : null;
            long updatedAt = m.get("updatedAt") instanceof Number n ? n.longValue() : 0L;
            return new SavedHostRecord(
                    id,
                    label,
                    host,
                    hosts,
                    port,
                    fingerprint,
                    tcAddress,
                    hostname,
                    detectHosts,
                    accent,
                    deviceIcon,
                    detectedDeviceKind,
                    daemonMode,
                    updatedAt);
        }
    }
}
