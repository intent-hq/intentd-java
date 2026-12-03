package dev.intentapp.intentd.mcp;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.Function;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.mcp.WorkspaceApiDocs.Features;
import dev.intentapp.intentd.mcp.WorkspaceApiDocs.HelpError;

/**
 * intent-acp's {@code bindings::suggest}: the {@code ws} guard prelude (an
 * undocumented {@code ws.x.y} becomes a {@code help.suggest} call), the
 * "is not a function" message with the closest documented method, and the
 * usage line appended to argument errors.
 */
public final class Suggest {
    private Suggest() {}

    private static volatile String guardPrelude;

    private static final Features ALL_ON = new Features(
            true,
            true,
            true,
            true,
            true,
            true,
            true,
            true,
            true,
            true,
            true,
            true,
            true,
            true,
            true);

    static String docLinePath(String line) {
        if (!line.startsWith("  ws.")) {
            return null;
        }
        String rest = line.substring(5);
        int end = rest.indexOf('(');
        if (end < 0) {
            return null;
        }
        String path = rest.substring(0, end);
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

    private static TreeSet<String> documentedPaths() {
        var out = new TreeSet<String>();
        for (boolean chief : new boolean[] {false, true}) {
            boolean api = false;
            for (String l : WorkspaceApiDocs.lines(WorkspaceApiDocs.description(chief, ALL_ON))) {
                if (!api && !l.startsWith("API:")) {
                    continue;
                }
                api = true;
                String path = docLinePath(l);
                if (path == null) {
                    continue;
                }
                for (int i = 0; i < path.length(); i++) {
                    if (path.charAt(i) == '.') {
                        out.add(path.substring(0, i));
                    }
                }
                out.add(path);
            }
        }
        return out;
    }

    /** {@code guard_prelude}. */
    public static String guardPrelude() {
        String p = guardPrelude;
        if (p == null) {
            String list = Json.write(new ArrayList<>(documentedPaths()));
            p = WorkspaceApiDocs.s("bindings/suggest.GUARD_PRELUDE_TEMPLATE").replace("__WS_DOCUMENTED__", list);
            guardPrelude = p;
        }
        return p;
    }

    private record DocEntry(String name, String path, String line) {}

    private static List<DocEntry> namespaceEntries(boolean isChief, Features f, boolean isSub,
            String namespace) {
        String docsNs = namespace.equals("mr") ? "pr" : namespace;
        String docs;
        try {
            docs = WorkspaceApiDocs.helpNamespace(isChief, f, isSub, docsNs);
        } catch (HelpError e) {
            return List.of();
        }
        String prefix = docsNs + ".";
        var out = new ArrayList<DocEntry>();
        for (String line : WorkspaceApiDocs.lines(docs)) {
            String path = docLinePath(line);
            if (path == null || !path.startsWith(prefix)) {
                continue;
            }
            String name = path.substring(prefix.length());
            if (name.contains(".")) {
                continue;
            }
            out.add(new DocEntry(name, namespace + "." + name, shortDocLine(WorkspaceApiDocs.trimStart(line), docsNs, namespace)));
        }
        return out;
    }

    private static String shortDocLine(String line, String docsNs, String namespace) {
        int sep = line.indexOf("  // ");
        String l = sep < 0 ? line : line.substring(0, sep) + "  // " + firstSentence(line.substring(sep + 5));
        return docsNs.equals(namespace) ? l : WorkspaceApiDocs.replacen(l, "ws." + docsNs + ".", "ws." + namespace + ".");
    }

    private static String firstSentence(String text) {
        int from = 0;
        while (true) {
            int idx = text.indexOf(". ", from);
            if (idx < 0) {
                return text;
            }
            from = idx + 1;
            String before = text.substring(0, idx);
            int cut = Math.max(before.lastIndexOf(' '), before.lastIndexOf('('));
            String word = before.substring(cut + 1);
            boolean abbrev = false;
            for (String a : List.of("e.g", "i.e", "etc", "vs", "cf")) {
                if (ModelAscii.eqIgnoreCase(word, a)) {
                    abbrev = true;
                }
            }
            if (abbrev || before.endsWith(".")) {
                continue;
            }
            return text.substring(0, idx + 1);
        }
    }

    /**
     * ASCII-only case folding (Rust's {@code eq_ignore_ascii_case} / {@code
     * to_ascii_lowercase}).
     */
    static final class ModelAscii {
        static String lower(String s) {
            var sb = new StringBuilder(s.length());
            for (int i = 0; i < s.length(); i++) {
                char c = s.charAt(i);
                sb.append(c >= 'A' && c <= 'Z'
                        ? (char) (c + 32)
                        : c);
            }
            return sb.toString();
        }

        static boolean eqIgnoreCase(String a, String b) {
            return a.length() == b.length() && lower(a).equals(lower(b));
        }
    }

    private static final String[][][] ALIASES = {
        {
            {"get", "fetch", "load", "show", "open", "view",
                    "getcontent"},
            {"read", "get", "details", "info", "snapshot", "status"}
        },
        {{"sendmessage", "message", "postmessage", "post", "notify", "tell"}, {"send"}},
        {{"append", "addcontent", "insert"}, {"add"}},
        {{"remove", "del", "rm"}, {"delete"}},
        {{"run", "execute", "exec", "shell"}, {"exec", "run"}},
        {{"spawn", "new", "start"}, {"create", "start"}},
        {{"find", "lookup"}, {"search", "query"}},
        {{"ls", "all", "getall"}, {"list", "listPage"}},
    };
    private static final List<String> GENERIC = List.of(
            "get",
            "list",
            "create",
            "status",
            "delete",
            "update",
            "add",
            "set",
            "read",
            "start",
            "stop",
            "run",
            "send",
            "info");
    private static final List<String> VERBS = List.of("get", "fetch", "read", "list", "show", "load",
            "find", "query");

    private static String stripVerb(String name) {
        for (String v : VERBS) {
            if (name.startsWith(v) && name.length() > v.length()) {
                return name.substring(v.length());
            }
        }
        return name;
    }

    static int levenshtein(String a, String b) {
        int[] bc = b.codePoints().toArray();
        int[] row = new int[bc.length + 1];
        for (int j = 0; j <= bc.length; j++) {
            row[j] = j;
        }
        int i = 0;
        for (int ca : a.codePoints().toArray()) {
            int prev = row[0];
            row[0] = i + 1;
            for (int j = 0; j < bc.length; j++) {
                int cur = row[j + 1];
                row[j + 1] = Math.min(Math.min(prev + (ca != bc[j] ? 1 : 0), row[j] + 1),
                        cur + 1);
                prev = cur;
            }
            i++;
        }
        return row[bc.length];
    }

    private static String stem(String s) {
        String t = stripVerb(s);
        int end = t.length();
        while (end > 0 && t.charAt(end - 1) == 's') {
            end--;
        }
        return t.substring(0, end);
    }

    static String closest(String guess, List<String> candidates) {
        String g = ModelAscii.lower(guess);
        var lower = new ArrayList<String[]>();
        for (String c : candidates) {
            lower.add(new String[] {ModelAscii.lower(c), c});
        }
        Function<String, String> find = want -> {
            for (String[] l : lower) {
                if (l[0].equals(want)) {
                    return l[1];
                }
            }
            return null;
        };
        String hit = find.apply(g);
        if (hit != null) {
            return hit;
        }
        for (String[][] alias : ALIASES) {
            if (List.of(alias[0]).contains(g)) {
                for (String t : alias[1]) {
                    String c = find.apply(ModelAscii.lower(t));
                    if (c != null) {
                        return c;
                    }
                }
            }
        }
        String gStem = stem(g);
        for (String[] l : lower) {
            if (!gStem.isEmpty() && stem(l[0]).equals(gStem)) {
                return l[1];
            }
        }
        String best = null;
        int bestD = Integer.MAX_VALUE;
        for (String[] l : lower) {
            int d = levenshtein(g, l[0]);
            if (d < bestD) {
                bestD = d;
                best = l[1];
            }
        }
        int glen = g.getBytes(StandardCharsets.UTF_8).length;
        if (best != null && bestD <= Math.max(glen / 3, 1)) {
            return best;
        }
        String pick = null;
        long pickD = Long.MAX_VALUE;
        for (String[] l : lower) {
            int llen = l[0].getBytes(StandardCharsets.UTF_8).length;
            if (llen >= 4 && g.contains(l[0])) {
                long d = Math.abs((long) llen - glen);
                if (d < pickD) {
                    pickD = d;
                    pick = l[1];
                }
            }
        }
        return pick;
    }

    static List<String> namespaces(boolean isChief, Features f) {
        var set = new TreeSet<String>();
        boolean api = false;
        for (String l : WorkspaceApiDocs.lines(WorkspaceApiDocs.description(isChief, f))) {
            if (!api && !l.startsWith("API:")) {
                continue;
            }
            api = true;
            String p = docLinePath(l);
            if (p != null && p.indexOf('.') >= 0) {
                set.add(p.substring(0, p.indexOf('.')));
            }
        }
        var out = new ArrayList<>(set);
        if (out.contains("pr") && !out.contains("mr")) {
            out.add("mr");
        }
        return out;
    }

    private static DocEntry elsewhere(boolean isChief, Features f, boolean isSub,
            String method) {
        for (String ns : namespaces(isChief, f)) {
            if (ns.equals("mr")) {
                continue;
            }
            for (DocEntry e : namespaceEntries(isChief, f, isSub, ns)) {
                if (ModelAscii.eqIgnoreCase(e.name(), method)) {
                    return e;
                }
            }
        }
        return null;
    }

    /** {@code unknown_method_message} for {@code help.suggest}. */
    public static String unknownMethodMessage(boolean isChief, Features f, boolean isSub,
            Object args) {
        Map<?, ?> a = args instanceof Map<?, ?> m ? m : Map.of();
        String path = a.get("path") instanceof String s ? s : "";
        while (path.startsWith("ws.")) {
            path = path.substring(3);
        }
        var known = new ArrayList<String>();
        if (a.get("known") instanceof List<?> l) {
            for (Object o : l) {
                if (o instanceof String s) {
                    known.add(s);
                }
            }
        }
        if (path.equals("agent.machineModels")) {
            return "ws." + path + " is unavailable: " + "this daemon does not serve remote machine model lookups. " + "Check with `'machineModels' in ws.agent` before calling it.";
        }
        int dot = path.lastIndexOf('.');
        String parent = dot < 0 ? "" : path.substring(0, dot);
        String leaf = dot < 0 ? path : path.substring(dot + 1);
        var out = new StringBuilder("ws." + path + " is not a function");
        String helpAll = "Call ws.help() for the namespace index.";
        String top = path.contains(".") ? path.substring(0, path.indexOf('.')) : path;
        String namespace;
        String method;
        if (parent.isEmpty() || !namespaces(isChief, f).contains(top)) {
            String wrongNs = top;
            List<String> present = parent.isEmpty() ? known : namespaces(isChief, f);
            String ns = closest(wrongNs, present);
            if (ns == null) {
                out.append(": `ws.")
                   .append(wrongNs)
                   .append("` does not exist. Namespaces: ")
                   .append(String.join(", ", present))
                   .append(". ")
                   .append(helpAll);
                return out.toString();
            }
            out.append(": `ws.")
               .append(wrongNs)
               .append("` does not exist; did you mean `ws.")
               .append(ns)
               .append("`?");
            String rest = path.startsWith(wrongNs) ? path.substring(wrongNs.length()) : "";
            while (rest.startsWith(".")) {
                rest = rest.substring(1);
            }
            if (rest.isEmpty()) {
                out.append(" Call ws.help(\"")
                   .append(ns)
                   .append("\") for its methods.");
                return out.toString();
            }
            namespace = ns;
            method = rest;
        } else {
            out.append(": `ws.")
               .append(parent)
               .append("` has no method `")
               .append(leaf)
               .append("`.");
            namespace = parent;
            method = leaf;
        }
        var entries = namespaceEntries(isChief, f, isSub, namespace);
        var names = new ArrayList<String>();
        for (DocEntry e : entries) {
            names.add(e.name());
        }
        if (namespace.equals(parent)) {
            for (String k : known) {
                if (!names.contains(k)) {
                    names.add(k);
                }
            }
        }
        String helpNs = "Call ws.help(\"" + namespace + "\") for every " + namespace + " method.";
        String hit = closest(method, names);
        if (hit != null) {
            DocEntry e = entries.stream()
                                .filter(x -> x.name().equals(hit))
                                .findFirst()
                                .orElse(null);
            if (e != null) {
                out.append(" Did you mean:\n  ")
                   .append(e.line())
                   .append('\n')
                   .append(helpNs);
            } else {
                out.append(" Did you mean `ws.")
                   .append(namespace)
                   .append('.')
                   .append(hit)
                   .append("`? ")
                   .append(helpNs);
            }
            return out.toString();
        }
        if (GENERIC.contains(ModelAscii.lower(method))) {
            out.append(" Methods: ")
               .append(String.join(", ", names))
               .append(". ")
               .append(helpNs);
            return out.toString();
        }
        DocEntry e = elsewhere(isChief, f, isSub, method);
        if (e != null) {
            int d = e.path().lastIndexOf('.');
            out.append(" Did you mean:\n  ")
               .append(e.line())
               .append("\nSee ws.help(\"")
               .append(d < 0 ? "" : e.path().substring(0, d))
               .append("\").");
            return out.toString();
        }
        out.append(" Methods: ")
           .append(String.join(", ", names))
           .append(". ")
           .append(helpNs);
        return out.toString();
    }

    static boolean isArgumentError(String err) {
        String lower = ModelAscii.lower(err);
        if (lower.contains("agent context") || lower.contains("only available")) {
            return false;
        }
        for (String p : List.of(
                "is required",
                "must be a ",
                "must be an ",
                "must be one of",
                "must be between",
                "must be non",
                "must be positive",
                "must be greater",
                "must be provided",
                "must be '",
                "must be \"",
                "invalid params",
                "expected a",
                "missing field",
                "invalid type",
                "unknown variant")) {
            if (lower.contains(p)) {
                return true;
            }
        }
        return false;
    }

    /** {@code with_signature}: an argument error gains the method's usage line. */
    public static String withSignature(boolean isChief, Features f, boolean isSub,
            String method, String err) {
        if (!isArgumentError(err)) {
            return err;
        }
        int dot = method.lastIndexOf('.');
        if (dot < 0) {
            return err;
        }
        String ns = method.substring(0, dot);
        String name = method.substring(dot + 1);
        for (DocEntry e : namespaceEntries(isChief, f, isSub, ns)) {
            if (e.name().equals(name)) {
                return err + "\nUsage: " + e.line();
            }
        }
        return err;
    }

    static String lowerRoot(String s) {
        return s.toLowerCase(Locale.ROOT);
    }
}
