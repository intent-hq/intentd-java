package dev.intentapp.intentd.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.intentapp.intentd.service.SkillCatalog.HiddenSkill;

/**
 * What Intent put into an agent's context at spawn, by section: the {@code
 * promptBreakdown} of {@code agent.getSession} (intentd {@code
 * prompt_breakdown.rs} and {@code prompt_sections.rs}). Recorded for the
 * harness versions that admit it, next to the stored system prompt.
 */
final class PromptBreakdown {
    private PromptBreakdown() {}

    /** {@code harness_records_prompt_breakdown}. */
    static boolean records(String harnessVersion) {
        return List.of(
                "3.10",
                "3.12",
                "3.13",
                "3.14",
                "3.15",
                "3.16",
                "3.17",
                "3.18",
                "3.19",
                "3.20",
                "3.21",
                "3.22",
                "3.23",
                "3.24")
                .contains(harnessVersion);
    }

    /** {@code LayerTag}: a section's id, label, owner and control hint. */
    record Tag(String id, String label, String owner,
               String hintKind, String hintText) {
        static Tag intent(String id, String label) {
            return new Tag(id, label, "intent", null, null);
        }

        static Tag user(String id, String label) {
            return new Tag(id, label, "user", null, null);
        }

        Tag hint(String kind, String text) {
            return new Tag(id, label, owner, kind, text);
        }
    }

    /** {@code utf16_len}: the JavaScript string length. */
    static long chars(String text) {
        return text == null ? 0 : text.length();
    }

    static long estTokens(long chars) {
        return (chars + 3) / 4;
    }

    private static Map<String, Object> section(Tag tag, String location, long chars) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", tag.id());
        m.put("label", tag.label());
        m.put("owner", tag.owner());
        m.put("location", location);
        m.put("chars", chars);
        m.put("estTokens", estTokens(chars));
        if (tag.hintKind() != null) {
            var h = new LinkedHashMap<String, Object>();
            h.put("kind", tag.hintKind());
            h.put("text", tag.hintText());
            m.put("controlHint", h);
        }
        return m;
    }

    private static void setChars(Map<String, Object> s, long chars) {
        s.put("chars", chars);
        s.put("estTokens", estTokens(chars));
    }

    /** {@code push_section}: a repeated id adds to its existing section. */
    static void push(List<Map<String, Object>> sections, Tag tag, String location,
                     long chars) {
        for (var s : sections) {
            if (tag.id().equals(s.get("id")) && location.equals(s.get("location"))) {
                setChars(s, (long) s.get("chars") + chars);
                return;
            }
        }
        sections.add(section(tag, location, chars));
    }

    /**
     * The system-prompt sections of an assembled prompt ({@code
     * AssembledPrompt}).
     */
    static final class Assembled {
        String prompt;
        final List<Map<String, Object>> sections = new ArrayList<>();
        final List<Map<String, Object>> providerSections = new ArrayList<>();
        final List<HiddenSkill> hidden = new ArrayList<>();

        /**
         * {@code from_layers}: each layer's length plus its share of the
         * separators, then reconciled with the joined length.
         */
        static Assembled fromLayers(List<Tag> tags, List<String> texts, String joined) {
            var a = new Assembled();
            a.prompt = joined;
            long sum = 0;
            for (String t : texts) {
                sum += chars(t);
            }
            long extra = Math.max(0, chars(joined) - sum);
            long gaps = Math.max(0, texts.size() - 1);
            long separator = gaps == 0 ? 0 : extra / gaps;
            for (int i = 0; i < texts.size(); i++) {
                long c = chars(texts.get(i)) + (i < gaps ? separator : 0);
                push(a.sections, tags.get(i), "systemPrompt", c);
            }
            a.reconcile();
            return a;
        }

        /** {@code append}: a change to the prompt's end is its own section. */
        void appendTo(Tag tag, String after) {
            long before = chars(prompt);
            prompt = after;
            long now = chars(prompt);
            if (now > before) {
                push(sections, tag, "systemPrompt", now - before);
            }
            reconcile();
        }

        private void reconcile() {
            long total = chars(prompt);
            long sum = 0;
            for (var s : sections) {
                sum += (long) s.get("chars");
            }
            if (sum == total) {
                return;
            }
            if (sum < total) {
                if (!sections.isEmpty()) {
                    var last = sections.getLast();
                    setChars(last, (long) last.get("chars") + (total - sum));
                }
                return;
            }
            long excess = sum - total;
            for (int i = sections.size() - 1;
                 i >= 0 && excess > 0;
                 i--) {
                var s = sections.get(i);
                long take = Math.min(excess, (long) s.get("chars"));
                setChars(s, (long) s.get("chars") - take);
                excess -= take;
            }
            sections.removeIf(s -> (long) s.get("chars") == 0);
        }

        /** {@code breakdown}: the wire value (without {@code available}). */
        Map<String, Object> breakdown(String harnessVersion, String recordedAt, String toolDescription,
                boolean referenceInPrompt) {
            var all = new ArrayList<Map<String, Object>>(sections);
            if (toolDescription != null && chars(toolDescription) > 0) {
                Tag reference = referenceInPrompt ? Tag.intent("ws-tool-header", "Workspace API tool header") : Tag.intent("ws-reference", "Workspace API reference");
                push(all, reference, "toolDescription", chars(toolDescription));
            }
            all.addAll(providerSections);
            long systemPrompt = 0;
            long tool = 0;
            for (var s : all) {
                if ("systemPrompt".equals(s.get("location"))) {
                    systemPrompt += (long) s.get("chars");
                } else if ("toolDescription".equals(s.get("location"))) {
                    tool += (long) s.get("chars");
                }
            }
            var hiddenRows = new ArrayList<Map<String, Object>>();
            hidden.stream()
                  .sorted((x, y) -> x.name().compareTo(y.name()))
                  .forEach(
                          h -> {
                              var m = new LinkedHashMap<String, Object>();
                              m.put("name", h.name());
                              m.put("reason", h.reason());
                              m.put("detail", h.detail());
                              m.put("fix", h.fix());
                              hiddenRows.add(m);
                          });
            var out = new LinkedHashMap<String, Object>();
            out.put("harnessVersion", harnessVersion);
            out.put("recordedAt", recordedAt);
            out.put("systemPromptChars", systemPrompt);
            out.put("toolDescriptionChars", tool);
            out.put("totalChars", systemPrompt + tool);
            out.put("estTokens", estTokens(systemPrompt + tool));
            out.put("sections", all);
            out.put("hiddenSkills", hiddenRows);
            return out;
        }
    }

    /**
     * {@code provider_section}: a section the provider loads itself (counted in
     * neither sum).
     */
    static Map<String, Object> providerSection(Tag tag, long chars) {
        return section(tag, "provider", chars);
    }
}
