package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/**
 * Agent session wire shapes (intentd {@code intent_core::model}): {@code
 * AgentSession} (the stored row plus messages) and {@code AgentLite} (the
 * agent object of {@code agent.create} / {@code get} / {@code list}), with
 * {@code AgentLite::from_session}'s derived fields and the {@code
 * AgentMetadata} block read from the free-form metadata column. Remote
 * placement fields are absent until remote agents exist.
 */
final class AgentModel {
    private AgentModel() {}

    /** One {@code agent_session} row (column names as values' keys, camelCase). */
    static final class Session {
        String id;
        String workspaceId;
        String parentAgentId;
        String backendSessionId;
        String acpSessionId;
        String name;
        boolean nameExplicitlySet;
        String model;
        String reasoningEffort;
        List<Object> effortLevels;
        String provider;
        String systemPrompt;
        String specialist;
        String status = "pending";
        boolean isActive;
        List<Object> messages = new ArrayList<>();
        Object stats;
        String taskNoteId;
        boolean skipAutoCommit;
        String completionReport;
        String completionReportTimestamp;
        String attentionRequestKind;
        String attentionRequestReason;
        String attentionRequestTimestamp;
        Long delegationDepth;
        String initialMessage;
        Object contextReferences;
        Object imageBlocks;
        Object fileBlocks;
        boolean isBackground;
        Object metadata;
        String stopReason;
        String stopReasonTimestamp;
        String stopReasonErrorCode;
        String stopReasonProviderId;
        boolean sessionCorrupted;
        String pendingDeleteAt;
        String retiredAt;
        boolean notificationsMuted;
        boolean pinned;
        String permissionPolicy;
        boolean autoApproveProposedWorkspaces;
        String goal;
        Object goalSetBy;
        String harnessVersion = "1.0";
        Object harnessFeatures;
        String createdAt;
        String updatedAt;
    }

    private static void opt(Map<String, Object> m, String k, Object v) {
        if (v != null) {
            m.put(k, v);
        }
    }

    private static void flag(Map<String, Object> m, String k, boolean v) {
        if (v) {
            m.put(k, true);
        }
    }

    /** {@code AgentSession}'s serde shape. */
    static Map<String, Object> sessionWire(Session s) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", s.id);
        m.put("workspaceId", s.workspaceId);
        opt(m, "parentAgentId", s.parentAgentId);
        opt(m, "backendSessionId", s.backendSessionId);
        opt(m, "acpSessionId", s.acpSessionId);
        m.put("name", s.name);
        m.put("nameExplicitlySet", s.nameExplicitlySet);
        opt(m, "model", s.model);
        opt(m, "reasoningEffort", s.reasoningEffort);
        opt(m, "effortLevels", s.effortLevels);
        opt(m, "provider", s.provider);
        opt(m, "systemPrompt", s.systemPrompt);
        opt(m, "specialist", s.specialist);
        m.put("status", s.status);
        m.put("isActive", s.isActive);
        m.put("messages", s.messages);
        opt(m, "stats", s.stats);
        opt(m, "taskNoteId", s.taskNoteId);
        flag(m, "skipAutoCommit", s.skipAutoCommit);
        opt(m, "completionReport", s.completionReport);
        opt(m, "completionReportTimestamp", s.completionReportTimestamp);
        opt(m, "attentionRequestKind", s.attentionRequestKind);
        opt(m, "attentionRequestReason", s.attentionRequestReason);
        opt(m, "attentionRequestTimestamp", s.attentionRequestTimestamp);
        opt(m, "delegationDepth", s.delegationDepth);
        opt(m, "initialMessage", s.initialMessage);
        opt(m, "contextReferences", s.contextReferences);
        opt(m, "imageBlocks", s.imageBlocks);
        opt(m, "fileBlocks", s.fileBlocks);
        flag(m, "isBackground", s.isBackground);
        opt(m, "metadata", s.metadata);
        opt(m, "stopReason", s.stopReason);
        opt(m, "stopReasonTimestamp", s.stopReasonTimestamp);
        opt(m, "stopReasonErrorCode", s.stopReasonErrorCode);
        opt(m, "stopReasonProviderId", s.stopReasonProviderId);
        flag(m, "sessionCorrupted", s.sessionCorrupted);
        opt(m, "pendingDeleteAt", s.pendingDeleteAt);
        opt(m, "retiredAt", s.retiredAt);
        m.put("notificationsMuted", s.notificationsMuted);
        flag(m, "pinned", s.pinned);
        opt(m, "permissionPolicy", s.permissionPolicy);
        flag(m, "autoApproveProposedWorkspaces", s.autoApproveProposedWorkspaces);
        opt(m, "goal", s.goal);
        opt(m, "goalSetBy", s.goalSetBy);
        m.put("harnessVersion", s.harnessVersion);
        opt(m, "harnessFeatures", s.harnessFeatures);
        m.put("createdAt", s.createdAt);
        m.put("updatedAt", s.updatedAt);
        return m;
    }

    private static Object metaGet(Session s, String key) {
        return s.metadata instanceof Map<?, ?> m ? m.get(key) : null;
    }

    private static String nonEmptyString(Object v) {
        return v instanceof String str && !str.isEmpty()
                ? str
                : null;
    }

    /** {@code AgentMetadata} as {@code from_session} builds it. */
    static Map<String, Object> agentMetadata(Session s) {
        var m = new LinkedHashMap<String, Object>();
        m.put("isBackground", s.isBackground);
        opt(m, "specialist", s.specialist);
        opt(m, "createdByAgentId", s.parentAgentId);
        opt(m, "taskNoteId", s.taskNoteId);
        opt(m, "completionReport", s.completionReport);
        opt(m, "completionReportTimestamp", s.completionReportTimestamp);
        opt(m, "attentionRequestKind", s.attentionRequestKind);
        opt(m, "attentionRequestReason", s.attentionRequestReason);
        opt(m, "attentionRequestTimestamp", s.attentionRequestTimestamp);
        opt(m, "delegationDepth", s.delegationDepth);
        opt(m, "dismissedQuestionsMessageId", nonEmptyString(metaGet(s, "dismissedQuestionsMessageId")));
        if (metaGet(s, "pendingQuestionsMessageId") instanceof String pq) {
            m.put("pendingQuestionsMessageId", pq);
        }
        var resolutions = stringMap(metaGet(s, "proposalResolutions"),
                v -> v.equals("applied") || v.equals("dismissed"));
        var proposals = new ArrayList<Object>();
        if (metaGet(s, "pendingProposals") instanceof List<?> raw) {
            for (Object e : raw) {
                if (e instanceof Map<?, ?> p
                        && p.get("proposalId") instanceof String pid
                        && !pid.isEmpty()
                        && p.get("messageId") instanceof String mid
                        && !mid.isEmpty()
                        && !resolutions.containsKey(pid)) {
                    var entry = new LinkedHashMap<String, Object>();
                    entry.put("proposalId", pid);
                    entry.put("messageId", mid);
                    proposals.add(entry);
                }
            }
        }
        if (!proposals.isEmpty()) {
            m.put("pendingProposals", proposals);
        }
        if (!resolutions.isEmpty()) {
            m.put("proposalResolutions", resolutions);
        }
        var created = stringMap(metaGet(s, "proposalCreatedWorkspaces"), v -> !v.isEmpty());
        if (!created.isEmpty()) {
            m.put("proposalCreatedWorkspaces", created);
        }
        var secrets = stringMap(metaGet(s, "secretRequestResolutions"),
                v -> v.equals("provided") || v.equals("declined"));
        if (!secrets.isEmpty()) {
            m.put("secretRequestResolutions", secrets);
        }
        opt(m, "lastSeenMessageId", nonEmptyString(metaGet(s, "lastSeenMessageId")));
        if (Boolean.TRUE.equals(metaGet(s, "isInitialAgent"))) {
            m.put("isInitialAgent", true);
        }
        opt(m, "sponsorAgentId", nonEmptyString(metaGet(s, "sponsorAgentId")));
        if (metaGet(s, "chiefPromptVersion") instanceof Long v && v > 0 && v <= 0xFFFFFFFFL) {
            m.put("chiefPromptVersion", v);
        }
        return m;
    }

    private static Map<String, Object> stringMap(Object raw, Predicate<String> keep) {
        var out = new LinkedHashMap<String, Object>();
        if (raw instanceof Map<?, ?> map) {
            for (var e : map.entrySet()) {
                if (e.getKey() instanceof String k
                        && !k.isEmpty()
                        && e.getValue() instanceof String v
                        && keep.test(v)) {
                    out.put(k, v);
                }
            }
        }
        return out;
    }

    /** {@code AgentLite::from_session} serialized. */
    static Map<String, Object> lite(
            Session s,
            long messageCount,
            String lastAgentResponse,
            String lastUserMessage,
            String digest,
            String lastMessageRole,
            String lastMessageId,
            Object lastToolUse) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", s.id);
        m.put("workspaceId", s.workspaceId);
        opt(m, "parentAgentId", s.parentAgentId);
        opt(m, "backendSessionId", s.backendSessionId);
        opt(m, "acpSessionId", s.acpSessionId);
        m.put("name", s.name);
        m.put("nameExplicitlySet", s.nameExplicitlySet);
        opt(m, "model", s.model);
        opt(m, "reasoningEffort", s.reasoningEffort);
        opt(m, "effortLevels", s.effortLevels);
        opt(m, "provider", s.provider);
        m.put("status", s.status);
        m.put("isActive", s.isActive);
        m.put("isStreaming", false);
        m.put("isProcessing", false);
        m.put("isResponding", false);
        m.put("isWaitingOnTool", false);
        m.put("isWaitingForOtherAgents", false);
        m.put("waitingForAgentIds", new ArrayList<Object>());
        m.put("turnInFlight", false);
        m.put("steerable", false);
        opt(m, "stats", s.stats);
        m.put("createdAt", s.createdAt);
        m.put("updatedAt", s.updatedAt);
        m.put("lastActivity", s.updatedAt);
        m.put("messageCount", messageCount);
        opt(m, "lastAgentResponse", lastAgentResponse);
        opt(m, "lastUserMessage", lastUserMessage);
        opt(m, "lastMessageRole", lastMessageRole);
        opt(m, "lastMessageId", lastMessageId);
        opt(m, "lastToolUse", lastToolUse);
        opt(m, "digest", digest);
        opt(m, "contextReferences", s.contextReferences);
        opt(m, "fileBlocks", s.fileBlocks);
        opt(m, "stopReason", s.stopReason);
        opt(m, "stopReasonTimestamp", s.stopReasonTimestamp);
        opt(m, "stopReasonErrorCode", s.stopReasonErrorCode);
        opt(m, "stopReasonProviderId", s.stopReasonProviderId);
        flag(m, "sessionCorrupted", s.sessionCorrupted);
        opt(m, "pendingDeleteAt", s.pendingDeleteAt);
        opt(m, "retiredAt", s.retiredAt);
        m.put("notificationsMuted", s.notificationsMuted);
        m.put("pinned", s.pinned);
        m.put("permissionPolicy", s.permissionPolicy);
        m.put("autoApproveProposedWorkspaces", s.autoApproveProposedWorkspaces);
        opt(m, "goal", s.goal);
        opt(m, "goalSetBy", s.goalSetBy);
        m.put("harnessVersion", s.harnessVersion);
        opt(m, "harnessFeatures", s.harnessFeatures);
        m.put("metadata", agentMetadata(s));
        return m;
    }
}
