package dev.intentapp.intentd.service;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import dev.intentapp.intentd.config.Toml;

/**
 * intent-core's {@code cli_env} and the credential half of the login-shell
 * capture: which environment variables an installed Codex / Claude CLI may
 * read, the custom credential names a Codex config references, and the
 * allow-listed credential variables taken from the user's login shell.
 */
final class CliEnv {
    private CliEnv() {}

    static final List<String> CLI_NETWORK_ENV = List.of(
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "NO_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
            "no_proxy",
            "SSL_CERT_FILE",
            "SSL_CERT_DIR",
            "NODE_EXTRA_CA_CERTS");

    static final List<String> CLI_RUNTIME_ENV = List.of("VOLTA_HOME");

    static final List<String> CODEX_CLI_ENV = List.of("CODEX_HOME", "CODEX_CA_CERTIFICATE", "OPENAI_API_KEY", "OPENAI_BASE_URL");

    static final Set<String> CLAUDE_CLI_ENV = Set.of(
            "CLAUDE_CONFIG_DIR",
            "CLAUDE_CODE_OAUTH_TOKEN",
            "CLAUDE_CODE_API_KEY_HELPER_TTL_MS",
            "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC",
            "DISABLE_TELEMETRY",
            "DISABLE_ERROR_REPORTING",
            "DO_NOT_TRACK",
            "DISABLE_AUTOUPDATER",
            "CLAUDE_CODE_DISABLE_FEEDBACK_SURVEY",
            "CLAUDE_CODE_AWS_CHAIN_RESOLVE_TIMEOUT_MS",
            "CLAUDE_CODE_CERT_STORE",
            "CLAUDE_CODE_DISABLE_1M_CONTEXT",
            "CLAUDE_CODE_DISABLE_EXPERIMENTAL_BETAS",
            "CLAUDE_CODE_OAUTH_REFRESH_TOKEN",
            "CLAUDE_CODE_OAUTH_SCOPES",
            "ANTHROPIC_VERTEX_BASE_URL",
            "API_TIMEOUT_MS",
            "ANTHROPIC_API_KEY",
            "ANTHROPIC_AUTH_TOKEN",
            "ANTHROPIC_BASE_URL",
            "ANTHROPIC_CUSTOM_HEADERS",
            "ANTHROPIC_MODEL",
            "ANTHROPIC_SMALL_FAST_MODEL",
            "ANTHROPIC_DEFAULT_OPUS_MODEL",
            "ANTHROPIC_DEFAULT_SONNET_MODEL",
            "ANTHROPIC_DEFAULT_HAIKU_MODEL",
            "ANTHROPIC_CUSTOM_MODEL_OPTION",
            "ANTHROPIC_CUSTOM_MODEL_OPTION_NAME",
            "ANTHROPIC_CUSTOM_MODEL_OPTION_DESCRIPTION",
            "CLAUDE_CODE_USE_BEDROCK",
            "CLAUDE_CODE_SKIP_BEDROCK_AUTH",
            "ANTHROPIC_BEDROCK_BASE_URL",
            "CLAUDE_CODE_USE_VERTEX",
            "CLAUDE_CODE_SKIP_VERTEX_AUTH",
            "ANTHROPIC_VERTEX_PROJECT_ID",
            "CLOUD_ML_REGION",
            "GOOGLE_APPLICATION_CREDENTIALS",
            "GOOGLE_CLOUD_PROJECT",
            "GCLOUD_PROJECT",
            "GOOGLE_CLOUD_QUOTA_PROJECT",
            "CLAUDE_CODE_USE_FOUNDRY",
            "CLAUDE_CODE_SKIP_FOUNDRY_AUTH",
            "ANTHROPIC_FOUNDRY_API_KEY",
            "ANTHROPIC_FOUNDRY_AUTH_TOKEN",
            "ANTHROPIC_FOUNDRY_BASE_URL",
            "ANTHROPIC_FOUNDRY_RESOURCE",
            "AZURE_CLIENT_ID",
            "AZURE_CLIENT_SECRET",
            "AZURE_TENANT_ID",
            "AZURE_CLIENT_CERTIFICATE_PATH",
            "AZURE_CLIENT_CERTIFICATE_PASSWORD",
            "AZURE_FEDERATED_TOKEN_FILE",
            "AZURE_AUTHORITY_HOST",
            "AWS_PROFILE",
            "AWS_REGION",
            "AWS_DEFAULT_REGION",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_CONFIG_FILE",
            "AWS_SHARED_CREDENTIALS_FILE",
            "AWS_SDK_LOAD_CONFIG",
            "AWS_BEARER_TOKEN_BEDROCK",
            "AWS_WEB_IDENTITY_TOKEN_FILE",
            "AWS_ROLE_ARN",
            "AWS_ROLE_SESSION_NAME",
            "CLAUDE_CODE_CLIENT_CERT",
            "CLAUDE_CODE_CLIENT_KEY",
            "CLAUDE_CODE_CLIENT_KEY_PASSPHRASE");

    static boolean isCodexCliEnv(String name) {
        return CODEX_CLI_ENV.contains(name)
                || (name.startsWith("CODEX_") && !ModelNames.asciiEqIgnoreCase(name, "CODEX_PATH") && !ModelNames.asciiEqIgnoreCase(name, "CODEX_CONFIG"));
    }

    static boolean isClaudeCliEnv(String name) {
        return CLAUDE_CLI_ENV.contains(name) || (name.startsWith("CLAUDE_") && !ModelNames.asciiEqIgnoreCase(name, "CLAUDE_CODE_EXECUTABLE"));
    }

    static boolean isInstalledCliEnv(String name) {
        return isCodexCliEnv(name)
                || isClaudeCliEnv(name)
                || CLI_NETWORK_ENV.contains(name)
                || CLI_RUNTIME_ENV.contains(name);
    }

    // ---- Codex credential names ----------------------------------------------------------------

    /** {@code CodexEnvNames}: env names a Codex config references for auth. */
    static final class CodexEnvNames {
        final TreeSet<String> names = new TreeSet<>();

        boolean contains(String name) {
            return names.contains(name);
        }

        void extendFrom(CodexEnvNames other) {
            names.addAll(other.names);
        }

        CodexEnvNames copy() {
            var c = new CodexEnvNames();
            c.names.addAll(names);
            return c;
        }

        static CodexEnvNames fromConfig(String config) throws IOException {
            Map<String, Object> parsed;
            try {
                parsed = new Toml(config).values();
            } catch (RuntimeException e) {
                throw new IOException("invalid Codex configuration");
            }
            var out = new CodexEnvNames();
            out.extendProviders(parsed);
            if (parsed.get("profiles") instanceof Map<?, ?> profiles) {
                for (Object p : profiles.values()) {
                    if (p instanceof Map<?, ?> m) {
                        out.extendProviders(m);
                    }
                }
            }
            return out;
        }

        static CodexEnvNames fromHome(Path home) throws IOException {
            long limit = 1024 * 1024;
            Path path = home.resolve("config.toml");
            if (!Files.exists(path)) {
                return new CodexEnvNames();
            }
            if (!Files.isRegularFile(path) || Files.size(path) > limit) {
                throw new IOException("Codex configuration must be a regular file of at most 1 MiB");
            }
            byte[] bytes;
            try (InputStream in = Files.newInputStream(path)) {
                bytes = in.readNBytes((int) limit + 1);
            } catch (NoSuchFileException e) {
                return new CodexEnvNames();
            }
            if (bytes.length > limit) {
                throw new IOException("Codex configuration exceeds 1 MiB");
            }
            return fromConfig(new String(bytes, StandardCharsets.UTF_8));
        }

        private void extendProviders(Map<?, ?> config) {
            if (!(config.get("model_providers") instanceof Map<?, ?> providers)) {
                return;
            }
            for (Object p : providers.values()) {
                if (!(p instanceof Map<?, ?> provider)) {
                    continue;
                }
                if (provider.get("env_key") instanceof String name) {
                    insert(name);
                }
                if (provider.get("env_http_headers") instanceof Map<?, ?> headers) {
                    for (Object v : headers.values()) {
                        if (v instanceof String name) {
                            insert(name);
                        }
                    }
                }
            }
        }

        private void insert(String name) {
            for (String r : List.of("CODEX_PATH", "CODEX_CONFIG", "CODEX_HOME", "INITIAL_AGENT_MODE", "PATH", "HOME",
                    "USERPROFILE", "SHELL", "ENV", "BASH_ENV")) {
                if (ModelNames.asciiEqIgnoreCase(name, r)) {
                    return;
                }
            }
            for (String prefix : List.of("INTENT_", "INTENTD_", "CLAUDE_", "NODE_", "LD_", "DYLD_",
                    "npm_")) {
                if (name.length() >= prefix.length() && ModelNames.asciiEqIgnoreCase(name.substring(0, prefix.length()), prefix)) {
                    return;
                }
            }
            if (name.isEmpty()) {
                return;
            }
            char first = name.charAt(0);
            if (!((first >= 'a' && first <= 'z')
                    || (first >= 'A' && first <= 'Z')
                    || first == '_')) {
                return;
            }
            for (int i = 0; i < name.length(); i++) {
                char c = name.charAt(i);
                if (!((c >= 'a' && c <= 'z')
                        || (c >= 'A' && c <= 'Z')
                        || (c >= '0' && c <= '9')
                        || c == '_')) {
                    return;
                }
            }
            names.add(name);
        }
    }

    // ---- login-shell credentials ---------------------------------------------------------------

    static final List<String> CREDENTIAL_ENV_EXACT = List.of(
            "ANTHROPIC_API_KEY",
            "OPENAI_API_KEY",
            "XAI_API_KEY",
            "CURSOR_API_KEY",
            "DEEPSEEK_API_KEY",
            "AWS_PROFILE",
            "AWS_REGION",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "HF_TOKEN",
            "HUGGING_FACE_HUB_TOKEN");

    static final List<String> CREDENTIAL_ENV_PREFIXES = List.of("AUGGIE_", "OPENCODE_", "DROID_", "CORTEX_", "GROK_", "PI_",
            "DSH_");

    static boolean isCredentialAllowListed(String name) {
        if (isInstalledCliEnv(name) || CREDENTIAL_ENV_EXACT.contains(name)) {
            return true;
        }
        for (String p : CREDENTIAL_ENV_PREFIXES) {
            if (name.startsWith(p)) {
                return true;
            }
        }
        return false;
    }

    /** The capture's credential half: allow-listed values plus Codex names. */
    record Credentials(TreeMap<String, String> env, CodexEnvNames codexNames) {}

    /** {@code capture_credential_env}: parse an {@code env -0} payload. */
    static Credentials captureCredentials(String payload) {
        String shellHome = null;
        for (String entry : payload.split("\u0000", -1)) {
            int eq = entry.indexOf('=');
            if (eq >= 0 && entry.substring(0, eq).equals("CODEX_HOME")) {
                shellHome = entry.substring(eq + 1);
                break;
            }
        }
        String inherited = System.getenv("CODEX_HOME");
        String chosen = inherited != null ? inherited : shellHome;
        Path home = chosen != null && !chosen.isEmpty()
                ? Path.of(chosen)
                : PathUtils.homeDir() == null ? null : PathUtils.homeDir().resolve(".codex");
        CodexEnvNames names = new CodexEnvNames();
        if (home != null) {
            try {
                names = CodexEnvNames.fromHome(home);
            } catch (IOException e) {
                names = new CodexEnvNames();
            }
        }
        var env = new TreeMap<String, String>();
        for (String entry : payload.split("\u0000", -1)) {
            int eq = entry.indexOf('=');
            if (eq < 0) {
                continue;
            }
            String name = entry.substring(0, eq);
            if (isCredentialAllowListed(name) || names.contains(name)) {
                env.put(name, entry.substring(eq + 1));
            }
        }
        return new Credentials(env, names);
    }
}
