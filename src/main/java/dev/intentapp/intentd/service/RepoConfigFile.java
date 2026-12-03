package dev.intentapp.intentd.service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import dev.intentapp.intentd.json.Json;
import dev.intentapp.intentd.json.Json.ParseException;

/**
 * A repository's {@code .intent/config.json} (intentd {@code repo_config}),
 * read tolerantly: a missing, unreadable or non-object file reads as empty.
 * Only the fields other services need so far; {@code repoConfig.*} brings the
 * full schema.
 */
final class RepoConfigFile {
    private RepoConfigFile() {}

    static Map<?, ?> read(Path repo) {
        Path file = repo.resolve(".intent").resolve("config.json");
        try {
            return Json.parse(Files.readString(file)) instanceof Map<?, ?> m ? m : Map.of();
        } catch (IOException | ParseException e) {
            return Map.of();
        }
    }

    /** The repository's {@code branchPrefix}, or null. */
    static String branchPrefix(Path repo) {
        return read(repo).get("branchPrefix") instanceof String s ? s : null;
    }
}
