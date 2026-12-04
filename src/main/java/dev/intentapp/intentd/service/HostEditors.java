package dev.intentapp.intentd.service;

import java.io.File;
import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import dev.intentapp.intentd.rpc.Router;
import dev.intentapp.intentd.rpc.Router.Connection;
import dev.intentapp.intentd.rpc.RpcException;
import dev.intentapp.intentd.service.Clients.ReverseError;

/**
 * {@code host.findApp}, {@code host.listInstalledEditors} and {@code
 * host.openInEditor} ({@code host_ops.rs}, {@code host.rs}): the editor,
 * terminal and file-manager catalog the FE shows, detected per platform
 * (macOS app bundles; Linux binaries, then flatpaks; Windows binaries), and
 * the local launch of a detected editor. On a remote connection {@code
 * host.openInEditor} goes to the client as a reverse request, so the editor
 * opens on the user's machine.
 */
final class HostEditors {
    record Editor(
            String id,
            String appName,
            List<String> linuxBinaries,
            List<String> flatpakIds,
            List<String> winBinaries,
            boolean macosOnly,
            boolean win32Only) {}

    static final List<Editor> KNOWN_EDITORS = List.of(
            new Editor("finder", "Finder", List.of("nautilus", "dolphin", "thunar", "nemo", "pcmanfm"), List.of(),
                    List.of("explorer"), false, false),
            new Editor("vscode", "Visual Studio Code", List.of("code", "code-oss"), List.of("com.visualstudio.code", "com.visualstudio.code.oss"),
                    List.of("code", "code.cmd"), false, false),
            new Editor("cursor", "Cursor", List.of("cursor"), List.of("com.cursor.Cursor"),
                    List.of("cursor", "cursor.cmd"), false, false),
            new Editor("zed", "Zed", List.of("zed", "zeditor"), List.of("dev.zed.Zed"),
                    List.of("zed", "zed.exe"), false, false),
            new Editor("xcode", "Xcode", List.of(), List.of(),
                    List.of(), true, false),
            new Editor("intellij", "IntelliJ IDEA", List.of("idea", "intellij-idea-ultimate"), List.of("com.jetbrains.IntelliJ-IDEA-Ultimate"),
                    List.of("idea64.exe", "idea.cmd"), false, false),
            new Editor("intellij-ce", "IntelliJ IDEA CE", List.of("idea-ce", "intellij-idea-community"), List.of("com.jetbrains.IntelliJ-IDEA-Community"),
                    List.of("idea64.exe", "idea.cmd"), false, false),
            new Editor("webstorm", "WebStorm", List.of("webstorm"), List.of("com.jetbrains.WebStorm"),
                    List.of("webstorm64.exe", "webstorm.cmd"), false, false),
            new Editor("pycharm", "PyCharm", List.of("pycharm", "pycharm-professional"), List.of("com.jetbrains.PyCharm-Professional"),
                    List.of("pycharm64.exe", "pycharm.cmd"), false, false),
            new Editor("pycharm-ce", "PyCharm CE", List.of("pycharm-community"), List.of("com.jetbrains.PyCharm-Community"),
                    List.of("pycharm64.exe", "pycharm.cmd"), false, false),
            new Editor("goland", "GoLand", List.of("goland"), List.of("com.jetbrains.GoLand"),
                    List.of("goland64.exe", "goland.cmd"), false, false),
            new Editor("phpstorm", "PhpStorm", List.of("phpstorm"), List.of("com.jetbrains.PhpStorm"),
                    List.of("phpstorm64.exe", "phpstorm.cmd"), false, false),
            new Editor("rubymine", "RubyMine", List.of("rubymine"), List.of("com.jetbrains.RubyMine"),
                    List.of("rubymine64.exe", "rubymine.cmd"), false, false),
            new Editor("clion", "CLion", List.of("clion"), List.of("com.jetbrains.CLion"),
                    List.of("clion64.exe", "clion.cmd"), false, false),
            new Editor("rider", "Rider", List.of("rider"), List.of("com.jetbrains.Rider"),
                    List.of("rider64.exe", "rider.cmd"), false, false),
            new Editor("datagrip", "DataGrip", List.of("datagrip"), List.of("com.jetbrains.DataGrip"),
                    List.of("datagrip64.exe", "datagrip.cmd"), false, false),
            new Editor("android-studio", "Android Studio", List.of("android-studio", "studio"), List.of("com.google.AndroidStudio"),
                    List.of("studio64.exe", "studio.cmd"), false, false),
            new Editor("sublime", "Sublime Text", List.of("subl", "sublime_text"), List.of("com.sublimetext.three"),
                    List.of("subl", "subl.exe"), false, false),
            new Editor("nova", "Nova", List.of(), List.of(),
                    List.of(), true, false),
            new Editor("textmate", "TextMate", List.of(), List.of(),
                    List.of(), true, false),
            new Editor("warp", "Warp", List.of("warp-terminal", "warp"), List.of(),
                    List.of("warp", "warp.exe"), false, false),
            new Editor("ghostty", "Ghostty", List.of("ghostty"), List.of("com.mitchellh.ghostty"),
                    List.of(), false, false),
            new Editor("iterm", "iTerm", List.of(), List.of(),
                    List.of(), true, false),
            new Editor("kitty", "kitty", List.of("kitty"), List.of("net.kovidgoyal.kitty"),
                    List.of(), false, false),
            new Editor("alacritty", "Alacritty", List.of("alacritty"), List.of("org.alacritty.Alacritty"),
                    List.of("alacritty", "alacritty.exe"), false, false),
            new Editor("hyper", "Hyper", List.of("hyper"), List.of("co.zeit.Hyper"),
                    List.of("hyper", "hyper.exe"), false, false),
            new Editor("terminal", "Terminal", List.of("gnome-terminal", "konsole", "xfce4-terminal", "xterm"), List.of(),
                    List.of("cmd"), false, false),
            new Editor("powershell", "PowerShell", List.of(), List.of(),
                    List.of("pwsh", "powershell"), false, true),
            new Editor("windows-terminal", "Windows Terminal", List.of(), List.of(),
                    List.of("wt"), false, true));

    private HostEditors() {}

    static boolean isMac() {
        return System.getProperty("os.name", "")
                .toLowerCase()
                .contains("mac");
    }

    static boolean isWindows() {
        return System.getProperty("os.name", "")
                .toLowerCase()
                .contains("win");
    }

    static Path home() {
        String h = System.getenv("HOME");
        return Path.of(h == null || h.isEmpty()
                ? "/"
                : h);
    }

    /** {@code is_safe_app_name}. */
    static boolean safeAppName(String name) {
        return !name.isEmpty()
                && !name.contains("/")
                && !name.contains("\\")
                && !name.contains("..")
                && !name.startsWith(".")
                && !name.contains("\0");
    }

    static List<Path> macAppDirs(Path home) {
        return List.of(Path.of("/Applications"), home.resolve("Applications"));
    }

    static Path findAppBundle(String name, List<Path> dirs) {
        if (!safeAppName(name)) {
            return null;
        }
        for (Path d : dirs) {
            Path c = d.resolve(name + ".app");
            if (Files.exists(c)) {
                return c;
            }
        }
        return null;
    }

    /** {@code find_app_op}: macOS only. */
    static Map<String, Object> findApp(String name) {
        var out = new LinkedHashMap<String, Object>();
        Path p = isMac() ? findAppBundle(name, macAppDirs(home())) : null;
        if (p == null) {
            out.put("installed", false);
            return out;
        }
        out.put("installed", true);
        out.put("path", p.toString());
        out.put("source", "macAppBundle");
        return out;
    }

    /** {@code run_flatpak_list}: null when flatpak is missing or fails. */
    static Set<String> flatpakApps() {
        try {
            var pb = new ProcessBuilder("flatpak", "list", "--app", "--columns=application");
            pb.redirectInput(Redirect.from(new File("/dev/null")));
            pb.redirectError(Redirect.DISCARD);
            Process p = pb.start();
            if (!p.waitFor(5, TimeUnit.SECONDS)) {
                p.destroyForcibly();
                return null;
            }
            if (p.exitValue() != 0) {
                return null;
            }
            var out = new HashSet<String>();
            for (String line : new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                String t = line.trim();
                if (!t.isEmpty()) {
                    out.add(t);
                }
            }
            return out;
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    private static Map<String, Object> entry(String id, boolean installed) {
        var m = new LinkedHashMap<String, Object>();
        m.put("id", id);
        m.put("installed", installed);
        return m;
    }

    /** {@code list_installed_editors_op}. */
    static Map<String, Object> listInstalledEditors() {
        boolean mac = isMac();
        boolean win = !mac && isWindows();
        Set<String> flatpak = !mac && !win
                ? flatpakApps()
                : null;
        if (flatpak == null) {
            flatpak = Set.of();
        }
        var editors = new ArrayList<Object>();
        for (Editor e : KNOWN_EDITORS) {
            boolean applies = mac
                    ? !e.win32Only()
                    : win
                            ? !e.macosOnly()
                            : !e.macosOnly() && !e.win32Only();
            if (!applies) {
                continue;
            }
            Map<String, Object> m = null;
            if (mac) {
                Path p = findAppBundle(e.appName(), macAppDirs(home()));
                if (p != null) {
                    m = entry(e.id(), true);
                    m.put("path", p.toString());
                    m.put("source", "macAppBundle");
                } else if (e.id().equals("finder")) {
                    m = entry(e.id(), true);
                    m.put("path", "/System/Library/CoreServices/Finder.app");
                    m.put("source", "macAppBundle");
                }
            } else if (win) {
                for (String b : e.winBinaries()) {
                    Path p = HostService.resolveBinaryPath(b, List.of());
                    if (p != null) {
                        m = entry(e.id(), true);
                        m.put("path", p.toString());
                        m.put("source", "binary");
                        break;
                    }
                }
                if (m == null && e.id().equals("finder")) {
                    m = entry(e.id(), true);
                    m.put("path", "explorer");
                    m.put("source", "binary");
                }
            } else {
                for (String b : e.linuxBinaries()) {
                    Path p = HostService.resolveBinaryPath(b, List.of());
                    if (p != null) {
                        m = entry(e.id(), true);
                        m.put("path", p.toString());
                        m.put("source", "binary");
                        break;
                    }
                }
                if (m == null) {
                    for (String f : e.flatpakIds()) {
                        if (flatpak.contains(f)) {
                            m = entry(e.id(), true);
                            m.put("flatpakId", f);
                            m.put("source", "flatpak");
                            break;
                        }
                    }
                }
            }
            editors.add(m != null ? m : entry(e.id(), false));
        }
        var out = new LinkedHashMap<String, Object>();
        out.put("editors", editors);
        return out;
    }

    /**
     * {@code events::error_frame}: a fast-path {@code -32602} carries {@code
     * data.code: "invalid-params"}.
     */
    static RpcException error(int code, String message) {
        return new RpcException(code, message,
                code == -32602 ? Map.of("code", "invalid-params") : null);
    }

    /** {@code open_in_editor}. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> openInEditor(Map<String, Object> params, Connection c) {
        boolean local = c == null || c.isLocal();
        String editorId = params.get("editorId") instanceof String s ? s : "";
        String path = params.get("path") instanceof String s ? s : "";
        Long line = params.get("line") instanceof Long l && l >= 0 && l <= 0xFFFFFFFFL
                ? l
                : null;
        Long column = params.get("column") instanceof Long l && l >= 0 && l <= 0xFFFFFFFFL
                ? l
                : null;
        if (editorId.isEmpty()) {
            throw error(-32602, "Missing required parameter: editorId");
        }
        if (path.isEmpty()) {
            throw error(-32602, "Missing required parameter: path");
        }
        if (!local) {
            var forward = new LinkedHashMap<String, Object>();
            forward.put("editorId", editorId);
            forward.put("path", path);
            if (line != null) {
                forward.put("line", line);
            }
            if (column != null) {
                forward.put("column", column);
            }
            Clients registry = clients;
            if (registry == null) {
                throw error(-32603, "client connection closed");
            }
            try {
                registry.channel(c).request("host.openInEditor", forward, Clients.DEFAULT_TIMEOUT_MS);
            } catch (ReverseError e) {
                throw error(-32603, e.getMessage());
            }
            return Map.of("ok", true);
        }
        if (!HostService.hasDisplay()) {
            throw error(-32603, "host is headless (hasDisplay=false); cannot launch '" + editorId + "' on the daemon host — connect a client with a display");
        }
        Map<String, Object> resolved = null;
        for (Object o : (List<Object>) listInstalledEditors().get("editors")) {
            if (o instanceof Map<?, ?> m && editorId.equals(m.get("id"))) {
                resolved = (Map<String, Object>) m;
            }
        }
        if (resolved == null) {
            throw error(-32602, "unknown editorId: " + editorId);
        }
        if (!Boolean.TRUE.equals(resolved.get("installed"))) {
            throw error(-32603, "editor '" + editorId + "' is not installed on the daemon host");
        }
        boolean gotoId = editorId.equals("vscode") || editorId.equals("cursor");
        var argv = new ArrayList<String>();
        if (resolved.get("flatpakId") instanceof String f) {
            argv.addAll(List.of("flatpak", "run", f));
            argv.addAll(editorArgs(gotoId, path, line, column));
        } else if ("macAppBundle".equals(resolved.get("source"))) {
            if (!(resolved.get("path") instanceof String app)) {
                throw error(-32603, "editor '" + editorId + "' is missing an app bundle path");
            }
            argv.addAll(List.of("open", "-a", app, path));
        } else {
            if (!(resolved.get("path") instanceof String bin)) {
                throw error(-32603, "editor '" + editorId + "' is missing a launch path");
            }
            argv.add(bin);
            argv.addAll(editorArgs(gotoId, path, line, column));
        }
        try {
            new ProcessBuilder(argv)
                    .redirectInput(Redirect.from(new File("/dev/null")))
                    .redirectOutput(Redirect.DISCARD)
                    .redirectError(Redirect.DISCARD)
                    .start();
        } catch (IOException e) {
            throw error(-32603, "open in editor failed: " + FileService.ioText(e));
        }
        return Map.of("ok", true);
    }

    static List<String> editorArgs(boolean gotoId, String path, Long line,
            Long column) {
        if (gotoId && line != null) {
            String spec = path
                    + ":"
                    + line
                    + (column != null ? ":" + column : "");
            return List.of("--goto", spec);
        }
        return List.of(path);
    }

    /** The reverse registry for the remote path; set when it registers. */
    static volatile Clients clients;

    static void register(Router router) {
        router.register("host.findApp", (p, c) -> {
            if (!(p.raw().get("name") instanceof String name) || name.isEmpty()) {
                throw error(-32602, "Missing required parameter: name");
            }
            return findApp(name);
        });
        router.register("host.listInstalledEditors", (p, c) -> listInstalledEditors());
        router.register("host.openInEditor", (p, c) -> openInEditor(p.raw(), c));
    }
}
