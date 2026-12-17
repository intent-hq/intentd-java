package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.service.AgentModel.Session;
import dev.intentapp.intentd.store.Store;

/**
 * Ephemeral turn-envelope hint naming the machine or mobile device the user is
 * messaging from in remote or orchestrator mode ({@code sender_machine.rs}).
 */
final class SenderMachineHint {
    static final String LAST_SENDER_MACHINE_HINT_KEY = "lastSenderMachineHint";

    private SenderMachineHint() {}

    static boolean isMobileDeviceKind(String kind) {
        if (kind == null) {
            return false;
        }
        return switch (kind.trim()) {
            case "phone", "tablet", "headset" -> true;
            default -> false;
        };
    }

    private static String cleanSingleLine(String raw) {
        if (raw == null) {
            return null;
        }
        var out = new StringBuilder(raw.length());
        boolean prevSpace = true;
        for (int i = 0; i < raw.length(); i++) {
            char ch = raw.charAt(i);
            if (Character.isISOControl(ch) || Character.isWhitespace(ch)) {
                if (!prevSpace) {
                    out.append(' ');
                    prevSpace = true;
                }
            } else {
                out.append(ch);
                prevSpace = false;
            }
        }
        String trimmed = out.toString().trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    private static String deviceKindLabel(String kind) {
        return switch (kind) {
            case "phone" -> "mobile phone";
            case "tablet" -> "tablet";
            case "headset" -> "headset";
            case "laptop" -> "laptop";
            case "macStudio" -> "Mac Studio";
            case "macMini" -> "Mac mini";
            case "desktop" -> "desktop";
            case "server" -> "server";
            case "cloudVm" -> "cloud VM";
            default -> kind;
        };
    }

    private static String mobilePlatformHint(String appName) {
        if (appName == null) {
            return null;
        }
        String lower = appName.toLowerCase(Locale.ROOT);
        if (lower.contains("android")) {
            return "Android";
        }
        if (lower.contains("ios") || lower.contains("iphone") || lower.contains("ipad")) {
            return "iOS";
        }
        return null;
    }

    private static String withIndefiniteArticle(String phrase) {
        if (phrase.isEmpty()) {
            return phrase;
        }
        char first = Character.toLowerCase(phrase.charAt(0));
        boolean vowel = first == 'a'
                || first == 'e'
                || first == 'i'
                || first == 'o'
                || first == 'u';
        return (vowel ? "an " : "a ") + phrase;
    }

    static String describeClientMachine(String name, String prettyHostname, String hostname,
            String deviceKind) {
        String pretty = cleanSingleLine(prettyHostname);
        String host = cleanSingleLine(hostname);
        String rawKind = cleanSingleLine(deviceKind);
        String appName = cleanSingleLine(name);

        if (pretty != null) {
            var qualifiers = new ArrayList<String>();
            if (rawKind != null) {
                String kindLabel = deviceKindLabel(rawKind);
                if (!pretty.toLowerCase(Locale.ROOT).contains(kindLabel.toLowerCase(Locale.ROOT))) {
                    if (isMobileDeviceKind(rawKind)) {
                        String platform = mobilePlatformHint(appName);
                        if (platform != null && !pretty.toLowerCase(Locale.ROOT).contains(platform.toLowerCase(Locale.ROOT))) {
                            qualifiers.add(platform + " " + kindLabel);
                        } else {
                            qualifiers.add(kindLabel);
                        }
                    } else {
                        qualifiers.add(kindLabel);
                    }
                }
            }
            if (host != null && !host.equalsIgnoreCase(pretty)) {
                qualifiers.add("hostname: " + host);
            }
            return qualifiers.isEmpty() ? pretty : pretty + " (" + String.join(", ", qualifiers) + ")";
        }

        if (host != null) {
            return rawKind != null ? host + " (" + deviceKindLabel(rawKind) + ")" : host;
        }

        if (rawKind != null) {
            String kindLabel = deviceKindLabel(rawKind);
            String phrase;
            if (isMobileDeviceKind(rawKind)) {
                String platform = mobilePlatformHint(appName);
                phrase = platform != null ? platform + " " + kindLabel : kindLabel;
            } else if ("desktop".equals(rawKind)) {
                phrase = "desktop computer";
            } else {
                phrase = kindLabel;
            }
            return withIndefiniteArticle(phrase);
        }

        return null;
    }

    static boolean isHumanAuthoredMetadata(Object metadata) {
        if (!(metadata instanceof Map<?, ?> m)) {
            return true;
        }
        if ("system".equals(m.get("source"))) {
            return false;
        }
        if (m.get("fromAgentId") instanceof String s && !s.isEmpty()) {
            return false;
        }
        if (m.get("type") instanceof String t && !t.isEmpty()) {
            return false;
        }
        return true;
    }

    @SuppressWarnings("unchecked")
    static String prepareAndCommit(Store store, Clients clients, boolean isRemoteAgent,
            Session s, String pendingClientId, boolean recreated) {
        if (s == null) {
            return null;
        }
        var lastUserRows = store.tx(db -> store.rows(db, "SELECT metadata FROM agent_message WHERE agent_id = ? AND role = 'user' ORDER BY id DESC LIMIT 1", s.id));
        if (!lastUserRows.isEmpty()) {
            Object rawMd = lastUserRows.getFirst().get("metadata");
            Object parsedMd = rawMd instanceof String str && !str.isEmpty()
                    ? Json.parse(str)
                    : null;
            if (!isHumanAuthoredMetadata(parsedMd)) {
                return null;
            }
        }
        String clientId = pendingClientId;
        if (clientId == null) {
            var senderRows = store.tx(db -> store.rows(db, "SELECT client_id FROM agent_browser_sender WHERE agent_id = ? ORDER BY received_order DESC LIMIT 1", s.id));
            if (!senderRows.isEmpty() && senderRows.getFirst().get("client_id") instanceof String cid) {
                clientId = cid;
            }
        }
        if (clientId == null || clientId.isEmpty()) {
            return null;
        }
        String cid = clientId;
        var clientRows = store.tx(db -> store.rows(db, "SELECT name, pretty_hostname, hostname, device_kind FROM client WHERE id = ?", cid));
        if (clientRows.isEmpty()) {
            return null;
        }
        var cr = clientRows.getFirst();
        String name = cr.get("name") instanceof String v ? v : null;
        String pretty = cr.get("pretty_hostname") instanceof String v ? v : null;
        String host = cr.get("hostname") instanceof String v ? v : null;
        String deviceKind = cr.get("device_kind") instanceof String v ? v : null;
        String label = describeClientMachine(name, pretty, host, deviceKind);
        if (label == null) {
            return null;
        }
        String prevClientId = null;
        String prevLabel = null;
        if (s.metadata instanceof Map<?, ?> md && md.get(LAST_SENDER_MACHINE_HINT_KEY) instanceof Map<?, ?> prev) {
            prevClientId = prev.get("clientId") instanceof String v ? v : null;
            prevLabel = prev.get("label") instanceof String v ? v : null;
        }
        boolean hasStoredPrevious = prevClientId != null && prevLabel != null;
        boolean isOrchestrator = DaemonMode.orchestrator();
        boolean isRemoteClient = (clients != null && clients.isRemoteTransport(cid)) || isMobileDeviceKind(deviceKind);
        if (!(isOrchestrator || isRemoteAgent || isRemoteClient || hasStoredPrevious)) {
            return null;
        }
        String effPrevClientId = recreated ? null : prevClientId;
        String effPrevLabel = recreated ? null : prevLabel;
        if (cid.equals(effPrevClientId)) {
            return null;
        }
        String hint = Harness.latest().senderMachineHint(label, effPrevLabel);
        if (hint == null) {
            return null;
        }
        var record = new LinkedHashMap<String, Object>();
        record.put("clientId", cid);
        record.put("label", label);
        String encoded = Json.write(record);
        store.tx(db -> store.exec(db, "UPDATE agent_session SET metadata = json_set(COALESCE(metadata, '{}'), '$.lastSenderMachineHint', json(?)), updated_at = ? WHERE id = ?",
                encoded, Ids.now(), s.id));
        return hint;
    }
}
