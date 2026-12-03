package dev.intentapp.intentd.transport;

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;

/**
 * Address enumeration for SANs and pairing host sets (protocol §5 {@code
 * pairing.getInfo}).
 */
public final class HostAddresses {
    private static final List<String> VIRTUAL_PREFIXES = List.of("docker", "veth", "br-", "bridge", "vboxnet", "vmnet");

    private HostAddresses() {}

    /** Every non-loopback IPv4 address on a non-virtual interface that is up. */
    public static List<InetAddress> availableIpv4() {
        var out = new LinkedHashSet<InetAddress>();
        try {
            for (NetworkInterface nic : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                if (!nic.isUp() || nic.isLoopback() || isVirtual(nic.getName())) {
                    continue;
                }
                for (InetAddress a : Collections.list(nic.getInetAddresses())) {
                    if (a instanceof Inet4Address && !a.isLoopbackAddress()) {
                        out.add(a);
                    }
                }
            }
        } catch (SocketException e) {
            return List.of();
        }
        return new ArrayList<>(out);
    }

    /** The dialable pairing host set for a bind set: never loopback. */
    public static List<String> pairingHosts(List<String> bindAddresses) {
        var out = new LinkedHashSet<String>();
        for (String bind : bindAddresses) {
            InetAddress a = parse(bind);
            if (a == null) {
                continue;
            }
            if (a.isAnyLocalAddress()) {
                availableIpv4().forEach(ip -> out.add(ip.getHostAddress()));
            } else if (!a.isLoopbackAddress()) {
                out.add(a instanceof Inet6Address ? stripScope(a.getHostAddress()) : a.getHostAddress());
            }
        }
        return new ArrayList<>(out);
    }

    /**
     * The effective bind set: the configured set plus IPv4 loopback unless
     * already covered.
     */
    public static List<String> effectiveBinds(List<String> configured) {
        var out = new ArrayList<>(new LinkedHashSet<>(configured));
        boolean covered = out.stream().anyMatch(b -> b.equals("127.0.0.1") || b.equals("0.0.0.0") || b.equals("::"));
        if (!covered) {
            out.add("127.0.0.1");
        }
        return out;
    }

    public static InetAddress parse(String literal) {
        try {
            return InetAddress.ofLiteral(literal);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    public static String hostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "localhost";
        }
    }

    private static boolean isVirtual(String name) {
        return VIRTUAL_PREFIXES.stream().anyMatch(name::startsWith);
    }

    private static String stripScope(String address) {
        int pct = address.indexOf('%');
        return pct < 0 ? address : address.substring(0, pct);
    }
}
