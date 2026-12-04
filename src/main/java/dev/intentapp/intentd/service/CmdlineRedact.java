package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import dev.intentapp.intentd.json.Json;

/**
 * {@code cmdline_redact.rs}: an agent process's argv with secret values
 * hidden (secret-named flags and assignments, JSON env and headers, URL
 * credentials and secret query values, secret headers, Bearer and Basic
 * credentials).
 */
final class CmdlineRedact {
    static final String REDACTED = "[redacted]";

    private CmdlineRedact() {}

    static String redactArgs(List<String> args) {
        return String.join(" ", redactList(args));
    }

    static List<String> redactList(List<String> args) {
        var out = new ArrayList<String>(args.size());
        boolean hideNext = false;
        for (String arg : args) {
            if (hideNext) {
                hideNext = false;
                out.add(REDACTED);
                continue;
            }
            String name = flagName(arg);
            if (name != null && !arg.contains("=") && isSecretName(name)) {
                hideNext = true;
                out.add(arg);
                continue;
            }
            out.add(redactArg(arg));
        }
        return out;
    }

    static String flagName(String arg) {
        if (!arg.startsWith("-")) {
            return null;
        }
        String name = arg.substring(1);
        if (name.startsWith("-")) {
            name = name.substring(1);
        }
        int eq = name.indexOf('=');
        if (eq >= 0) {
            name = name.substring(0, eq);
        }
        return name.isEmpty() ? null : name;
    }

    static String redactArg(String arg) {
        String json = redactJsonText(arg);
        if (json != null) {
            return json;
        }
        int eq = arg.indexOf('=');
        if (eq >= 0) {
            String name = arg.substring(0, eq);
            String value = arg.substring(eq + 1);
            String bare = name.replaceFirst("^-+", "");
            if (!bare.isEmpty()
                    && !bare.contains(" ")
                    && !bare.contains("/")
                    && !bare.contains(":")) {
                if (isSecretName(bare)) {
                    return name + "=" + REDACTED;
                }
                return name + "=" + redactArg(value);
            }
        }
        return redactInline(arg);
    }

    static String redactJsonText(String text) {
        String t = text.stripLeading();
        if (!t.startsWith("{") && !t.startsWith("[")) {
            return null;
        }
        Object value;
        try {
            value = Json.parse(text);
        } catch (RuntimeException e) {
            return null;
        }
        return Json.write(redactJson(value));
    }

    @SuppressWarnings("unchecked")
    static Object redactJson(Object value) {
        if (value instanceof Map<?, ?> map) {
            var m = (Map<String, Object>) map;
            for (var e : m.entrySet()) {
                String lower = e.getKey().toLowerCase(Locale.ROOT);
                if (lower.equals("env") || lower.equals("headers") || isSecretName(e.getKey())) {
                    e.setValue(hideValues(e.getValue()));
                } else {
                    e.setValue(redactJson(e.getValue()));
                }
            }
            return m;
        }
        if (value instanceof List<?> list) {
            var items = (List<Object>) list;
            boolean hideNext = false;
            for (int i = 0; i < items.size(); i++) {
                Object item = items.get(i);
                if (hideNext && item != null) {
                    hideNext = false;
                    items.set(i, REDACTED);
                    continue;
                }
                hideNext = false;
                if (item instanceof String arg) {
                    String name = flagName(arg);
                    if (name != null && !arg.contains("=") && isSecretName(name)) {
                        hideNext = true;
                        continue;
                    }
                    items.set(i, redactArg(arg));
                } else {
                    items.set(i, redactJson(item));
                }
            }
            return items;
        }
        if (value instanceof String text) {
            return redactInline(text);
        }
        return value;
    }

    @SuppressWarnings("unchecked")
    static Object hideValues(Object value) {
        if (value instanceof Map<?, ?> map) {
            ((Map<String, Object>) map).replaceAll((k, v) -> hideValues(v));
            return map;
        }
        if (value instanceof List<?> list) {
            ((List<Object>) list).replaceAll(CmdlineRedact::hideValues);
            return list;
        }
        return value == null ? null : REDACTED;
    }

    static String redactInline(String text) {
        String header = redactHeader(text);
        if (header != null) {
            return header;
        }
        String t = text.contains("://") ? redactUrls(text) : text;
        return redactAuthSchemes(t);
    }

    static String redactHeader(String text) {
        int colon = text.indexOf(':');
        if (colon < 0) {
            return null;
        }
        String name = text.substring(0, colon);
        String rest = text.substring(colon + 1);
        boolean valid = !name.isEmpty() && name.chars().allMatch(c ->
                c < 0x80
                        && (Character.isLetterOrDigit(c) || c == '-' || c == '_'));
        String value = rest.stripLeading();
        if (!valid
                || rest.startsWith("//")
                || value.isEmpty()
                || !isSecretName(name)) {
            return null;
        }
        return text.substring(0, text.length() - value.length()) + REDACTED;
    }

    private static int findAny(String s, String chars) {
        for (int i = 0; i < s.length(); i++) {
            if (chars.indexOf(s.charAt(i)) >= 0) {
                return i;
            }
        }
        return s.length();
    }

    static String redactUrls(String text) {
        var out = new StringBuilder();
        String rest = text;
        int scheme;
        while ((scheme = rest.indexOf("://")) >= 0) {
            out.append(rest, 0, scheme + 3);
            rest = rest.substring(scheme + 3);
            int end = findAny(rest, "/ \t\n\"'?#");
            int at = rest.substring(0, end).lastIndexOf('@');
            if (at >= 0) {
                out.append(REDACTED).append(rest, at, end);
            } else {
                out.append(rest, 0, end);
            }
            rest = rest.substring(end);
            int urlEnd = findAny(rest, " \t\n\"'");
            out.append(redactQuery(rest.substring(0, urlEnd)));
            rest = rest.substring(urlEnd);
        }
        out.append(rest);
        return out.toString();
    }

    static String redactQuery(String tail) {
        int q = tail.indexOf('?');
        if (q < 0) {
            return tail;
        }
        String path = tail.substring(0, q);
        String query = tail.substring(q + 1);
        String fragment = null;
        int h = query.indexOf('#');
        if (h >= 0) {
            fragment = query.substring(h + 1);
            query = query.substring(0, h);
        }
        var params = new ArrayList<String>();
        for (String param : query.split("&", -1)) {
            int eq = param.indexOf('=');
            if (eq >= 0 && isSecretName(param.substring(0, eq))) {
                params.add(param.substring(0, eq) + "=" + REDACTED);
            } else {
                params.add(param);
            }
        }
        String out = path + "?" + String.join("&", params);
        return fragment == null ? out : out + "#" + fragment;
    }

    static String redactAuthSchemes(String text) {
        String[] words = text.split(" ", -1);
        var out = new ArrayList<String>(words.length);
        boolean hideNext = false;
        for (String word : words) {
            if (hideNext && !word.isEmpty()) {
                hideNext = false;
                out.add(REDACTED);
                continue;
            }
            int i = 0;
            while (i < word.length() && !(word.charAt(i) < 0x80 && Character.isLetterOrDigit(word.charAt(i)))) {
                i++;
            }
            String scheme = word.substring(i);
            hideNext = scheme.equalsIgnoreCase("bearer") || scheme.equalsIgnoreCase("basic");
            out.add(word);
        }
        return String.join(" ", out);
    }

    static boolean isSecretName(String name) {
        String n = ModelNames.asciiLower(name).replace('-', '_');
        if (n.equals("key")
                || n.equals("auth")
                || n.endsWith("_key")
                || n.endsWith("_auth")) {
            return true;
        }
        for (String part : List.of("token", "secret", "passw", "apikey", "api_key", "authorization",
                "credential", "private_key", "access_key", "cookie")) {
            if (n.contains(part)) {
                return true;
            }
        }
        return false;
    }
}
