package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.Version;
import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.store.Store;

/**
 * A send's per-turn prompt hints (PROTOCOL §5.5; intentd agent_manager.rs
 * {@code turn_stdin_context}, {@code
 * build_stdin_context_from_context_references}, {@code note_reference_blocks};
 * assistant_context.rs {@code turn_context}): {@code stdinContext} renders as
 * the turn's {@code Context:} block, else one built from {@code
 * contextReferences}; the Assistant's ({@code __chief__}) turns always carry
 * the bundled app reference with the user context JSON-encoded after it; each
 * {@code noteIds} entry adds a by-reference notice naming the note and its
 * embedded workspace images (no content or bytes).
 */
final class TurnContext {
    private TurnContext() {}

    static final int MAX_NOTE_REFERENCE_IMAGE_URLS = 50;

    private static volatile String appReference;

    /**
     * {@code APP_REFERENCE}: the bundled app guide without HTML comments, with
     * its revision.
     */
    static String appReference() {
        String cached = appReference;
        if (cached != null) {
            return cached;
        }
        String source;
        try (InputStream in = TurnContext.class.getResourceAsStream("/dev/intentapp/intentd/assistant/assistant-app-guide.md")) {
            source = in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8).strip();
        } catch (IOException e) {
            source = "";
        }
        String revision;
        try {
            var hex = new StringBuilder();
            for (byte b : MessageDigest.getInstance("SHA-256").digest(source.getBytes(StandardCharsets.UTF_8))) {
                hex.append(String.format("%02x", b));
            }
            revision = hex.toString();
        } catch (NoSuchAlgorithmException e) {
            revision = "";
        }
        var text = new StringBuilder();
        String rest = source;
        while (true) {
            int open = rest.indexOf("<!--");
            if (open < 0) {
                break;
            }
            text.append(rest, 0, open);
            int close = rest.indexOf("-->", open + 4);
            if (close < 0) {
                rest = "";
                break;
            }
            rest = rest.substring(close + 3);
        }
        text.append(rest);
        String out = "Bundled app reference (sha256:"
                + revision
                + ", daemon package "
                + Version.DAEMON
                + "):\n"
                + text.toString().strip();
        appReference = out;
        return out;
    }

    /** {@code assistant_context::turn_context}. */
    static String assistantTurnContext(String userContext) {
        return userContext == null ? appReference() : appReference() + "\n\nUser-provided context (JSON-encoded reference data):\n" + Json.write(userContext);
    }

    /**
     * {@code turn_stdin_context}: the explicit context, else one from the
     * references; the Assistant's always.
     */
    static String stdinContext(String workspaceId, Map<String, Object> options) {
        String explicit = options != null && options.get("stdinContext") instanceof String s && !s.isEmpty()
                ? s
                : null;
        String context = explicit != null ? explicit : fromContextReferences(options == null ? null : options.get("contextReferences"));
        if (context != null && context.isEmpty()) {
            context = null;
        }
        if (WorkspaceService.CHIEF_ID.equals(workspaceId)) {
            return assistantTurnContext(context);
        }
        return context;
    }

    private static String str(Map<?, ?> o, String key) {
        return o.get(key) instanceof String s ? s : null;
    }

    /** {@code build_stdin_context_from_context_references}. */
    static String fromContextReferences(Object refs) {
        if (!(refs instanceof List<?> list) || list.isEmpty()) {
            return null;
        }
        var parts = new ArrayList<String>();
        for (Object r : list) {
            if (!(r instanceof Map<?, ?> obj)) {
                continue;
            }
            String content = null;
            for (String k : List.of("content", "selectedText", "taskText", "codeChunk")) {
                if (obj.get(k) instanceof String s) {
                    content = s;
                    break;
                }
            }
            if (content != null && content.isEmpty()) {
                content = null;
            }
            String filePath = str(obj, "path") != null ? str(obj, "path") : str(obj, "filePath");
            String type = str(obj, "type");
            if (content != null) {
                String entry = switch (type == null ? "" : type) {
                    case "selection" -> "Selected text:\n" + content;
                    case "task" -> "Task:\n" + content;
                    case "code_chunk" -> "Code:\n" + content;
                    case "file" -> filePath != null ? "File " + filePath + ":\n" + content : content;
                    case "linear-issue" -> "Linear Issue:\n" + content;
                    case "github-issue" -> "GitHub Issue:\n" + content;
                    case "sentry-issue" -> "Sentry Issue:\n" + content;
                    case "terminal" -> {
                        Map<?, ?> meta = obj.get("metadata") instanceof Map<?, ?> m ? m : Map.of();
                        String terminalId = str(meta, "terminalId") != null ? str(meta, "terminalId") : "unknown";
                        String terminalName = str(meta, "terminalName") != null
                                ? str(meta, "terminalName")
                                : str(obj, "title") != null ? str(obj, "title") : "Terminal";
                        yield "Terminal \"" + terminalName + "\" (terminal_id: " + terminalId + "):\n" + content;
                    }
                    default -> content;
                };
                parts.add(entry);
            } else if ("file".equals(type)) {
                if (filePath != null) {
                    parts.add("File: " + filePath);
                }
            } else if ("note".equals(type)) {
                String noteId = str(obj, "noteId");
                if (noteId == null && obj.get("metadata") instanceof Map<?, ?> m) {
                    noteId = str(m, "noteId");
                }
                if (noteId != null) {
                    parts.add("Note: " + noteId);
                }
            }
        }
        return parts.isEmpty() ? null : String.join("\n\n", parts);
    }

    /**
     * {@code notice_field}: control characters to spaces, quotes and brackets
     * softened.
     */
    static String noticeField(String value) {
        var b = new StringBuilder();
        value.codePoints().forEach(c -> {
            if (Character.isISOControl(c)) {
                b.append(' ');
            } else if (c == '"') {
                b.append('\'');
            } else if (c == '[') {
                b.append('(');
            } else if (c == ']') {
                b.append(')');
            } else {
                b.appendCodePoint(c);
            }
        });
        return b.toString();
    }

    /** {@code note_reference_notice}. */
    static String noteReferenceNotice(String title, String id, List<String> imageUrls,
            int omitted) {
        String t = noticeField(title);
        String i = noticeField(id);
        var notice = new StringBuilder("[Note in context: \""
                + t
                + "\" (ID: "
                + i
                + "). Its content is NOT inlined in this message; read it with ws.note.read(\""
                + i
                + "\").");
        if (!imageUrls.isEmpty()) {
            notice.append(" It embeds ")
                  .append(imageUrls.size() + omitted)
                  .append(" image(s), also NOT inlined; view one with ws.note.readAsset(\"<url>\"):");
            for (String url : imageUrls) {
                notice.append("\n- ").append(url);
            }
            if (omitted > 0) {
                notice.append("\n- …and ")
                      .append(omitted)
                      .append(" more (listed in the note content)");
            }
        }
        return notice.append(']').toString();
    }

    /**
     * {@code extract_markdown_image_urls}: the URL part of each {@code
     * ![alt](url)}, in order.
     */
    static List<String> markdownImageUrls(String content) {
        var urls = new ArrayList<String>();
        int i = 0;
        while (i + 3 < content.length()) {
            if (content.charAt(i) == '!' && content.charAt(i + 1) == '[') {
                int j = content.indexOf(']', i + 2);
                if (j < 0 || j + 1 >= content.length() || content.charAt(j + 1) != '(') {
                    i++;
                    continue;
                }
                int k = content.indexOf(')', j + 2);
                if (k < 0) {
                    break;
                }
                String url = content.substring(j + 2, k);
                if (!url.isEmpty()) {
                    urls.add(url);
                }
                i = k + 1;
            } else {
                i++;
            }
        }
        return urls;
    }

    /**
     * {@code note_asset_url}: the in-workspace asset URL a markdown image
     * target names, else null.
     */
    static String noteAssetUrl(String target, String prefix) {
        String[] tokens = target.strip().split("\\s+");
        if (tokens.length == 0 || tokens[0].isEmpty()) {
            return null;
        }
        String destination = tokens[0];
        if (destination.startsWith("<") && destination.endsWith(">") && destination.length() >= 2) {
            destination = destination.substring(1, destination.length() - 1);
        }
        if (!destination.startsWith(prefix)) {
            return null;
        }
        String assetId = destination.substring(prefix.length());
        boolean plain = !assetId.isEmpty() && assetId.chars().allMatch(c -> c < 128 && (Character.isLetterOrDigit(c) || "-_.~%".indexOf(c) >= 0));
        return plain ? destination : null;
    }

    /**
     * {@code note_reference_blocks}: one notice text block per distinct
     * existing note.
     */
    static List<Object> noteReferenceBlocks(Store store, String workspaceId, Object noteIds) {
        var out = new ArrayList<Object>();
        if (!(noteIds instanceof List<?> ids) || ids.isEmpty()) {
            return out;
        }
        String prefix = "workspace-asset://" + workspaceId + "/";
        var seenNotes = new HashSet<String>();
        for (Object o : ids) {
            if (!(o instanceof String id) || !seenNotes.add(id)) {
                continue;
            }
            var rows = store.tx(db -> store.rows(db, "SELECT id, title, content FROM note WHERE workspace_id = ? AND id = ?",
                    workspaceId, id));
            if (rows.isEmpty()) {
                continue;
            }
            var note = rows.getFirst();
            var seenUrls = new HashSet<String>();
            var urls = new ArrayList<String>();
            int omitted = 0;
            for (String target : markdownImageUrls(String.valueOf(note.get("content")))) {
                String url = noteAssetUrl(target, prefix);
                if (url == null || !seenUrls.add(url)) {
                    continue;
                }
                if (urls.size() < MAX_NOTE_REFERENCE_IMAGE_URLS) {
                    urls.add(url);
                } else {
                    omitted++;
                }
            }
            var block = new LinkedHashMap<String, Object>();
            block.put("type", "text");
            block.put("text",
                    noteReferenceNotice(String.valueOf(note.get("title")), String.valueOf(note.get("id")), urls, omitted));
            out.add(block);
        }
        return out;
    }
}
