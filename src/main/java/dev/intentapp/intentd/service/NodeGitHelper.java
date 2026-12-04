package dev.intentapp.intentd.service;

/** The public entry of the machine's {@code git-remote-intent} connect helper. */
public final class NodeGitHelper {
    private NodeGitHelper() {}

    public static int run(String[] args) {
        return NodeGit.runRemoteHelper(args);
    }
}
