package dev.intentapp.intentd.mcp;

import java.util.ArrayList;
import java.util.List;

import dev.intentapp.intentd.mcp.WorkspaceApiDocs.Features;
import dev.intentapp.intentd.mcp.WorkspaceApiDocs.Inputs;

/**
 * intent-acp's {@code compact_reference} (harness 3.10+): the capability map
 * (every namespace and method), the routing table rows whose methods exist,
 * the hot-method signatures, and extras (placement help, model options).
 */
final class CompactReference {
    private CompactReference() {}

    private static String s(String key) {
        return WorkspaceApiDocs.s("compact_reference." + key);
    }

    private static List<Object> l(String key) {
        return WorkspaceApiDocs.l("compact_reference." + key);
    }

    private static final class Namespace {
        String key;
        String label;
        String summary;
        boolean callable;
        final List<String> methods = new ArrayList<>();
    }

    static String withDelegateOccupancy(String line) {
        var occ = l("DELEGATE_OCCUPANCY");
        String after = (String) occ.get(0);
        int at = line.indexOf(after);
        if (at < 0) {
            return line;
        }
        at += after.length();
        String injected = String.valueOf(occ.get(1));
        if (!line.contains("isolated?") && !injected.contains("isolated?")) {
            injected = injected + ", placement?, isolated?";
        }
        return line.substring(0, at)
                + injected
                + line.substring(at)
                + occ.get(2);
    }

    static String hotLine(String path, String condensed) {
        if (path.equals("agent.delegate")) {
            return withDelegateOccupancy(condensed);
        }
        for (Object o : l("HOT_NOTES")) {
            var pair = (List<?>) o;
            if (pair.get(0).equals(path)) {
                return condensed + " " + pair.get(1);
            }
        }
        return condensed;
    }

    /** {@code help}: the delegate signature gains its occupancy rule. */
    static String help(String text) {
        String line0 = s("DELEGATE_LINE");
        if (!text.contains(line0)) {
            return text;
        }
        var out = new ArrayList<String>();
        for (String line : text.split("\n", -1)) {
            out.add(line.startsWith(line0) ? withDelegateOccupancy(line) : line);
        }
        return String.join("\n", out);
    }

    /** {@code doc_line_path}: {@code note.read} for {@code "  ws.note.read(…"}. */
    static String docLinePath(String line) {
        if (!line.startsWith("  ws.")) {
            return null;
        }
        String rest = line.substring(5);
        int paren = rest.indexOf('(');
        if (paren < 0) {
            return null;
        }
        String path = rest.substring(0, paren);
        for (int i = 0; i < path.length(); i++) {
            char c = path.charAt(i);
            if (!((c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9')
                    || c == '.')) {
                return null;
            }
        }
        return path;
    }

    private static List<String> apiLines(String desc) {
        var out = new ArrayList<String>();
        boolean started = false;
        for (String l : WorkspaceApiDocs.lines(desc)) {
            if (!started && !l.startsWith("API:")) {
                continue;
            }
            started = true;
            if (l.startsWith("Examples")) {
                break;
            }
            out.add(l);
        }
        return out;
    }

    private static List<Namespace> namespacesOf(String desc) {
        var out = new ArrayList<Namespace>();
        boolean started = false;
        boolean header = false;
        for (String l : WorkspaceApiDocs.lines(desc)) {
            if (!started && !l.startsWith("Namespaces")) {
                continue;
            }
            started = true;
            if (!header) {
                header = true;
                continue;
            }
            if (WorkspaceApiDocs.trim(l).isEmpty()) {
                break;
            }
            String t = WorkspaceApiDocs.trim(l);
            int sep = t.indexOf(" — ");
            if (sep < 0) {
                continue;
            }
            String label = t.substring(0, sep);
            String summary = t.substring(sep + 3);
            if (!label.startsWith("ws.")) {
                continue;
            }
            String rest = label.substring(3);
            var ns = new Namespace();
            ns.label = label;
            ns.summary = summary;
            if (rest.endsWith(".*")) {
                ns.key = rest.substring(0, rest.length() - 2);
                ns.callable = false;
            } else {
                int paren = rest.indexOf('(');
                if (paren < 0) {
                    continue;
                }
                ns.key = rest.substring(0, paren);
                ns.callable = true;
            }
            out.add(ns);
        }
        for (String line : apiLines(desc)) {
            String path = docLinePath(line);
            if (path == null) {
                continue;
            }
            Namespace owner = null;
            for (Namespace ns : out) {
                boolean match = ns.callable
                        ? path.equals(ns.key)
                        : path.startsWith(ns.key) && path.substring(ns.key.length()).startsWith(".");
                if (match && (owner == null || ns.key.length() >= owner.key.length())) {
                    owner = ns;
                }
            }
            if (owner != null && !owner.callable) {
                String name = path.substring(owner.key.length() + 1);
                if (!owner.methods.contains(name)) {
                    owner.methods.add(name);
                }
            }
        }
        out.removeIf(ns -> !ns.callable && ns.methods.isEmpty());
        return out;
    }

    /** {@code map_paths}: every {@code ns.method} the map lists. */
    static List<String> mapPaths(String map) {
        var out = new ArrayList<String>();
        for (String line : WorkspaceApiDocs.lines(map)) {
            String t = WorkspaceApiDocs.trim(line);
            if (!t.startsWith("ws.")) {
                continue;
            }
            String rest = t.substring(3);
            int sep = rest.indexOf(" — ");
            String head = sep < 0 ? rest : rest.substring(0, sep);
            int brace = head.indexOf(".{");
            if (brace >= 0) {
                String ns = head.substring(0, brace);
                String methods = head.substring(brace + 2);
                while (methods.endsWith("}")) {
                    methods = methods.substring(0, methods.length() - 1);
                }
                for (String m : methods.split(", ", -1)) {
                    out.add(ns + "." + m);
                }
            } else {
                int paren = head.indexOf('(');
                if (paren >= 0) {
                    out.add(head.substring(0, paren));
                }
            }
        }
        return out;
    }

    /** {@code CompactReference::build(...).body()}. */
    static String body(Inputs in) {
        var descs = new ArrayList<String>();
        descs.add(bridgeDesc(in, in.isChief(), in.features()));
        if (in.isChief()) {
            descs.add(bridgeDesc(in, false,
                    in.features().withSecretRequests(false)));
        }
        var namespaces = namespacesOf(descs.get(0));
        var omitted = l("CHIEF_OMITTED_NAMESPACES");
        for (int i = 1; i < descs.size(); i++) {
            for (Namespace extra : namespacesOf(descs.get(i))) {
                if (omitted.contains(extra.key) || (!in.isSubAgent() && extra.key.equals("crossWorkspace"))) {
                    continue;
                }
                Namespace found = null;
                for (Namespace ns : namespaces) {
                    if (ns.key.equals(extra.key)) {
                        found = ns;
                        break;
                    }
                }
                if (found != null) {
                    for (String name : extra.methods) {
                        if (!found.methods.contains(name)) {
                            found.methods.add(name);
                        }
                    }
                } else {
                    namespaces.add(extra);
                }
            }
        }
        for (String path : in.capabilityMethods()) {
            int dot = path.lastIndexOf('.');
            if (dot < 0) {
                continue;
            }
            String key = path.substring(0, dot);
            String name = path.substring(dot + 1);
            for (Namespace ns : namespaces) {
                if (!ns.callable && ns.key.equals(key)) {
                    if (!ns.methods.contains(name)) {
                        ns.methods.add(name);
                    }
                    break;
                }
            }
        }
        var map = new StringBuilder(s("MAP_HEADER")).append('\n');
        for (Namespace ns : namespaces) {
            if (ns.callable) {
                map.append("  ")
                   .append(ns.label)
                   .append(" — ")
                   .append(ns.summary)
                   .append('\n');
            } else {
                String summary = ns.summary;
                for (Object o : l("MAP_SUMMARIES")) {
                    var pair = (List<?>) o;
                    if (pair.get(0).equals(ns.key)) {
                        summary = (String) pair.get(1);
                        break;
                    }
                }
                map.append("  ws.")
                   .append(ns.key)
                   .append(".{")
                   .append(String.join(", ", ns.methods))
                   .append("} — ")
                   .append(summary)
                   .append('\n');
            }
        }
        var present = mapPaths(map.toString());
        var routing = new StringBuilder(s("ROUTING_HEADER")).append('\n');
        for (Object o : l("ROUTES")) {
            var row = (List<?>) o;
            boolean all = true;
            for (Object need : (List<?>) row.get(1)) {
                if (!present.contains(need)) {
                    all = false;
                    break;
                }
            }
            if (all) {
                routing.append("  - ")
                       .append(row.get(0))
                       .append('\n');
            }
        }
        var hot = new StringBuilder(s("HOT_HEADER")).append('\n');
        var seen = new ArrayList<String>();
        var hotSet = l("HOT_SET");
        for (String desc : descs) {
            for (String line : apiLines(desc)) {
                String path = docLinePath(line);
                if (path == null || !hotSet.contains(path) || seen.contains(path)) {
                    continue;
                }
                seen.add(path);
                String condensed = WorkspaceApiDocs.condensedMethodLine(line);
                if (condensed != null) {
                    hot.append(hotLine(path, condensed)).append('\n');
                }
            }
        }
        String out = map + "\n" + routing + "\n" + hot;
        String extras = extras(in);
        if (!extras.isEmpty()) {
            out = out + "\n" + extras;
        }
        return out;
    }

    private static String bridgeDesc(Inputs in, boolean isChief, Features f) {
        String desc = WorkspaceApiDocs.descriptionForBridge(isChief, f, in.isSubAgent());
        return in.plainFolder() ? WorkspaceApiDocs.plainFolderDescription(desc) : desc;
    }

    private static String extras(Inputs in) {
        var out = new StringBuilder();
        if (in.remotePlacementHelp() != null && !in.plainFolder()) {
            String h = in.remotePlacementHelp();
            int end = h.length();
            while (end > 0 && WorkspaceApiDocs.rustWs(h.codePointBefore(end))) {
                end -= Character.charCount(h.codePointBefore(end));
            }
            out.append(h, 0, end).append('\n');
        }
        if (!in.modelOptions().isEmpty()) {
            out.append(WorkspaceApiDocs.modelOptionsBlock(in.modelOptions()));
        }
        return out.toString();
    }

    static String toolDescription(Inputs in) {
        if (in.truncatingProvider()) {
            return s("PREAMBLE") + s("PROMPT_POINTER");
        }
        return s("PREAMBLE") + "\n" + body(in);
    }

    static String promptReference(Inputs in) {
        return in.truncatingProvider() ? body(in) : null;
    }
}
