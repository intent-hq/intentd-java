package dev.intentapp.intentd.service;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Friendly workspace slugs, ported from intentd's {@code intent_core::slug}:
 * a random {@code adjective-animal} pair, or a {@code word-word} slug from the
 * initial prompt, with a {@code -N} suffix on collision. The word lists are
 * intentd's ({@code slug/words.rs}), copied verbatim.
 */
final class Slugs {
    private Slugs() {}

    static final List<String> STOP_WORDS = List.of(
            "a",
            "an",
            "the",
            "and",
            "or",
            "but",
            "in",
            "on",
            "at",
            "to",
            "for",
            "of",
            "with",
            "by",
            "from",
            "as",
            "is",
            "was",
            "are",
            "were",
            "been",
            "be",
            "have",
            "has",
            "had",
            "do",
            "does",
            "did",
            "will",
            "would",
            "could",
            "should",
            "may",
            "might",
            "must",
            "shall",
            "can",
            "need",
            "dare",
            "optimistic",
            "ought",
            "used",
            "that",
            "this",
            "these",
            "those",
            "i",
            "me",
            "my",
            "we",
            "our",
            "you",
            "your",
            "he",
            "him",
            "his",
            "she",
            "her",
            "it",
            "its",
            "they",
            "them",
            "their",
            "what",
            "which",
            "who",
            "whom",
            "whose",
            "where",
            "when",
            "why",
            "how",
            "all",
            "each",
            "every",
            "both",
            "few",
            "more",
            "most",
            "other",
            "some",
            "such",
            "no",
            "nor",
            "not",
            "only",
            "own",
            "same",
            "so",
            "than",
            "too",
            "very",
            "just",
            "also",
            "now",
            "here",
            "there",
            "then",
            "please",
            "help",
            "want",
            "like",
            "make",
            "get",
            "let",
            "put",
            "take",
            "give",
            "go",
            "come",
            "see",
            "look",
            "find",
            "use",
            "new",
            "way",
            "thing",
            "things");

    static final List<String> ACTION_WORDS = List.of(
            "add",
            "fix",
            "update",
            "create",
            "remove",
            "delete",
            "refactor",
            "improve",
            "implement",
            "build",
            "design",
            "test",
            "debug",
            "optimize",
            "migrate",
            "upgrade",
            "setup",
            "config",
            "deploy",
            "integrate",
            "connect",
            "sync",
            "validate",
            "check",
            "verify",
            "review",
            "clean",
            "format",
            "lint",
            "type");

    static final List<String> ADJECTIVES = List.of(
            "amber",
            "ancient",
            "autumn",
            "billowing",
            "bitter",
            "black",
            "blue",
            "bold",
            "brave",
            "bright",
            "broken",
            "calm",
            "cobalt",
            "cold",
            "cool",
            "crimson",
            "curly",
            "damp",
            "dark",
            "dawn",
            "delicate",
            "divine",
            "dry",
            "empty",
            "falling",
            "fancy",
            "flat",
            "floral",
            "fragrant",
            "frosty",
            "gentle",
            "golden",
            "green",
            "hidden",
            "holy",
            "icy",
            "jolly",
            "late",
            "lingering",
            "little",
            "lively",
            "long",
            "lucky",
            "misty",
            "morning",
            "muddy",
            "mute",
            "nameless",
            "noisy",
            "odd",
            "old",
            "orange",
            "patient",
            "plain",
            "polished",
            "proud",
            "purple",
            "quiet",
            "rapid",
            "raspy",
            "red",
            "restless",
            "rough",
            "round",
            "royal",
            "shiny",
            "shrill",
            "shy",
            "silent",
            "silver",
            "small",
            "snowy",
            "soft",
            "solitary",
            "sparkling",
            "spring",
            "square",
            "steep",
            "still",
            "summer",
            "sweet",
            "throbbing",
            "tight",
            "tiny",
            "twilight",
            "wandering",
            "weathered",
            "white",
            "wild",
            "winter",
            "wispy",
            "withered",
            "yellow",
            "young");

    static final List<String> ANIMALS = List.of(
            "badger",
            "bat",
            "bear",
            "beaver",
            "bee",
            "bison",
            "boar",
            "buffalo",
            "camel",
            "cat",
            "cheetah",
            "cobra",
            "condor",
            "cougar",
            "coyote",
            "crab",
            "crane",
            "crow",
            "deer",
            "dingo",
            "dolphin",
            "donkey",
            "dove",
            "dragon",
            "duck",
            "eagle",
            "elephant",
            "elk",
            "falcon",
            "ferret",
            "finch",
            "fox",
            "frog",
            "gazelle",
            "gecko",
            "gibbon",
            "giraffe",
            "goat",
            "goose",
            "gopher",
            "gorilla",
            "hare",
            "hawk",
            "hedgehog",
            "heron",
            "horse",
            "hound",
            "ibis",
            "iguana",
            "jackal",
            "jaguar",
            "kangaroo",
            "koala",
            "lark",
            "lemur",
            "leopard",
            "lion",
            "lizard",
            "llama",
            "lobster",
            "lynx",
            "magpie",
            "marmot",
            "meerkat",
            "mole",
            "moose",
            "mouse",
            "mule",
            "newt",
            "ocelot",
            "octopus",
            "orca",
            "osprey",
            "otter",
            "owl",
            "panda",
            "panther",
            "parrot",
            "pelican",
            "penguin",
            "pheasant",
            "pigeon",
            "pony",
            "puffin",
            "puma",
            "python",
            "quail",
            "rabbit",
            "raccoon",
            "ram",
            "raven",
            "robin",
            "salmon",
            "seal",
            "shark",
            "sheep",
            "sloth",
            "snail",
            "sparrow",
            "squid",
            "squirrel",
            "stork",
            "swan",
            "tiger",
            "toad",
            "trout",
            "turtle",
            "viper",
            "walrus",
            "weasel",
            "whale",
            "wolf",
            "wombat",
            "wren",
            "yak",
            "zebra");

    /** 2–15 lowercase ASCII letters. */
    static boolean isValidWord(String w) {
        return w.length() >= 2 && w.length() <= 15 && w.chars().allMatch(c -> c >= 'a' && c <= 'z');
    }

    /** {@code extract_base_slug}: {@code word-word-N} gives {@code word-word}. */
    static String extractBase(String slug) {
        int dash = slug.lastIndexOf('-');
        if (dash < 0) {
            return slug;
        }
        String base = slug.substring(0, dash);
        String tail = slug.substring(dash + 1);
        if (!tail.isEmpty() && tail.chars().allMatch(c -> c >= '0' && c <= '9')) {
            String[] parts = base.split("-", -1);
            if (parts.length == 2 && isValidWord(parts[0]) && isValidWord(parts[1])) {
                return base;
            }
        }
        return slug;
    }

    /**
     * {@code is_workspace_slug}: an {@code adjective-animal} (optionally {@code
     * -N}) from the dictionaries.
     */
    static boolean isWorkspaceSlug(String s) {
        String base = extractBase(s);
        int dash = base.indexOf('-');
        if (dash < 0) {
            return false;
        }
        String adj = base.substring(0, dash);
        String animal = base.substring(dash + 1);
        if (animal.contains("-") || !isValidWord(adj) || !isValidWord(animal)) {
            return false;
        }
        return ADJECTIVES.contains(adj) && ANIMALS.contains(animal);
    }

    /**
     * {@code generate_workspace_slug}: indexes from a fresh UUIDv4's first
     * bytes (little-endian u16s).
     */
    static String generate() {
        UUID u = UUID.randomUUID();
        byte[] b = ByteBuffer.allocate(16)
                .putLong(u.getMostSignificantBits())
                .putLong(u.getLeastSignificantBits())
                .array();
        int adj = (Short.toUnsignedInt(ByteBuffer.wrap(b, 0, 2)
                .order(ByteOrder.LITTLE_ENDIAN)
                .getShort()))
                % ADJECTIVES.size();
        int animal = (Short.toUnsignedInt(ByteBuffer.wrap(b, 2, 2)
                .order(ByteOrder.LITTLE_ENDIAN)
                .getShort()))
                % ANIMALS.size();
        return ADJECTIVES.get(adj) + "-" + ANIMALS.get(animal);
    }

    static String withSuffix(String base, int n) {
        return base + "-" + n;
    }

    private static final List<String> MENTION_KINDS = List.of("context", "file", "folder", "symbol", "url", "image",
            "linear", "sentry", "github");

    /** {@code strip_context_mentions}: drop {@code @kind[...]} mentions. */
    static String stripMentions(String prompt) {
        var out = new StringBuilder();
        String rest = prompt;
        outer:
        while (true) {
            int at = rest.indexOf('@');
            if (at < 0) {
                break;
            }
            out.append(rest, 0, at);
            String tail = rest.substring(at + 1);
            for (String kind : MENTION_KINDS) {
                if (tail.length() >= kind.length() && tail.substring(0, kind.length()).equalsIgnoreCase(kind) && tail.startsWith("[", kind.length())) {
                    int close = tail.indexOf(']', kind.length() + 1);
                    if (close >= 0) {
                        rest = tail.substring(close + 1);
                        continue outer;
                    }
                }
            }
            out.append('@');
            rest = tail;
        }
        return out.append(rest).toString();
    }

    /**
     * {@code extract_local_slug}: a {@code word-word} slug from a prompt, or
     * null.
     */
    static String fromPrompt(String prompt) {
        if (prompt.strip().getBytes(StandardCharsets.UTF_8).length < 3) {
            return null;
        }
        String cleaned = stripMentions(prompt);
        if (SetContentRules.trimUnicode(cleaned).getBytes(StandardCharsets.UTF_8).length < 3) {
            return null;
        }
        String lowered = SearchService.lower(cleaned);
        var words = new ArrayList<String>();
        for (String raw : lowered.split("[^a-z0-9-]", -1)) {
            String w = raw.replaceAll("^-+|-+$", "");
            if (isValidWord(w) && !STOP_WORDS.contains(w)) {
                words.add(w);
            }
        }
        if (words.isEmpty()) {
            return null;
        }
        for (int i = 0; i + 1 < words.size(); i++) {
            if (ACTION_WORDS.contains(words.get(i)) && !ACTION_WORDS.contains(words.get(i + 1))) {
                return words.get(i + 1) + "-" + words.get(i);
            }
        }
        for (int i = 0; i + 1 < words.size(); i++) {
            if (!ACTION_WORDS.contains(words.get(i)) && ACTION_WORDS.contains(words.get(i + 1))) {
                return words.get(i) + "-" + words.get(i + 1);
            }
        }
        if (words.size() >= 2) {
            return words.get(0) + "-" + words.get(1);
        }
        return words.get(0) + "-task";
    }
}
