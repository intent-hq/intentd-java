package dev.intentapp.intentd.tls;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;

/**
 * The daemon's self-signed EC P-256 certificate (protocol §1.2), persisted as
 * {@code ws-cert.pem} / {@code ws-key.pem} and reused across restarts. Built
 * with a small DER encoder because the JDK has no public certificate-building
 * API.
 */
public record SelfSignedCert(X509Certificate certificate, PrivateKey privateKey) {
    private static final int VALIDITY_YEARS = 10;

    public static SelfSignedCert loadOrCreate(Path dataDir, List<InetAddress> extraAddresses) throws IOException, GeneralSecurityException {
        Path certFile = dataDir.resolve("ws-cert.pem");
        Path keyFile = dataDir.resolve("ws-key.pem");
        if (Files.exists(certFile) && Files.exists(keyFile)) {
            var cert = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(new ByteArrayInputStream(pem(Files.readString(certFile), "CERTIFICATE")));
            PrivateKey key = KeyFactory.getInstance("EC").generatePrivate(new PKCS8EncodedKeySpec(pem(Files.readString(keyFile), "PRIVATE KEY")));
            return new SelfSignedCert(cert, key);
        }
        SelfSignedCert created = generate(extraAddresses);
        Files.createDirectories(dataDir);
        writePrivate(keyFile, toPem("PRIVATE KEY", created.privateKey.getEncoded()));
        Files.writeString(certFile, toPem("CERTIFICATE", created.certificate.getEncoded()));
        return created;
    }

    /** SHA-256 over the DER body, colon-separated uppercase hex. */
    public String fingerprint() {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(certificate.getEncoded());
            return HexFormat.ofDelimiter(":")
                    .withUpperCase()
                    .formatHex(digest);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    static SelfSignedCert generate(List<InetAddress> extraAddresses) throws GeneralSecurityException, IOException {
        var generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair pair = generator.generateKeyPair();

        byte[] ecdsaWithSha256 = Der.seq(Der.oid("1.2.840.10045.4.3.2"));
        byte[] name = Der.seq(Der.set(Der.seq(Der.oid("2.5.4.3"), Der.utf8("intentd"))));
        var now = ZonedDateTime.now(ZoneOffset.UTC).withNano(0);
        byte[] serial = new byte[16];
        new SecureRandom().nextBytes(serial);
        serial[0] &= 0x7f;

        var san = new ByteArrayOutputStream();
        san.write(Der.tlv(0x82, "localhost".getBytes(StandardCharsets.US_ASCII)));
        san.write(Der.tlv(0x87, InetAddress.getByName("127.0.0.1").getAddress()));
        san.write(Der.tlv(0x87, InetAddress.getByName("::1").getAddress()));
        for (InetAddress address : extraAddresses) {
            san.write(Der.tlv(0x87, address.getAddress()));
        }

        byte[] extensions = Der.seq(
                Der.seq(Der.oid("2.5.29.17"), Der.octets(Der.tlv(0x30, san.toByteArray()))),
                Der.seq(Der.oid("2.5.29.19"), Der.bool(true), Der.octets(Der.seq())),
                Der.seq(Der.oid("2.5.29.15"), Der.bool(true),
                        Der.octets(new byte[] {0x03, 0x02, 0x07, (byte) 0x80})),
                Der.seq(Der.oid("2.5.29.37"), Der.octets(Der.seq(Der.oid("1.3.6.1.5.5.7.3.1")))));

        byte[] tbs = Der.seq(
                Der.tlv(0xA0, Der.integer(BigInteger.TWO)),
                Der.integer(new BigInteger(1, serial)),
                ecdsaWithSha256,
                name,
                Der.seq(Der.time(now.minusMinutes(5)), Der.time(now.plusYears(VALIDITY_YEARS))),
                name,
                pair.getPublic().getEncoded(),
                Der.tlv(0xA3, extensions));

        Signature signer = Signature.getInstance("SHA256withECDSA");
        signer.initSign(pair.getPrivate());
        signer.update(tbs);
        byte[] der = Der.seq(tbs, ecdsaWithSha256, Der.bitString(signer.sign()));

        var cert = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(new ByteArrayInputStream(der));
        cert.verify(pair.getPublic());
        return new SelfSignedCert(cert, pair.getPrivate());
    }

    private static void writePrivate(Path file, String content) throws IOException {
        Files.deleteIfExists(file);
        Files.createFile(file);
        try {
            Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
        } catch (UnsupportedOperationException ignored) {
            // Non-POSIX filesystem.
        }
        Files.writeString(file, content);
    }

    private static String toPem(String label, byte[] der) {
        String body = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII)).encodeToString(der);
        return "-----BEGIN "
                + label
                + "-----\n"
                + body
                + "\n-----END "
                + label
                + "-----\n";
    }

    private static byte[] pem(String text, String label) throws IOException {
        String begin = "-----BEGIN " + label + "-----";
        String end = "-----END " + label + "-----";
        int from = text.indexOf(begin);
        int to = text.indexOf(end);
        if (from < 0 || to < from) {
            throw new IOException("missing PEM block " + label);
        }
        return Base64.getMimeDecoder().decode(text.substring(from + begin.length(), to));
    }

    /** Minimal DER encoder for the certificate structures above. */
    static final class Der {
        private static final DateTimeFormatter UTC_TIME = DateTimeFormatter.ofPattern("yyMMddHHmmss'Z'", Locale.ROOT);
        private static final DateTimeFormatter GENERALIZED_TIME = DateTimeFormatter.ofPattern("yyyyMMddHHmmss'Z'", Locale.ROOT);

        private Der() {}

        static byte[] tlv(int tag, byte[] value) {
            var out = new ByteArrayOutputStream();
            out.write(tag);
            int len = value.length;
            if (len < 0x80) {
                out.write(len);
            } else {
                byte[] lenBytes = BigInteger.valueOf(len).toByteArray();
                int skip = lenBytes[0] == 0 ? 1 : 0;
                out.write(0x80 | (lenBytes.length - skip));
                out.write(lenBytes, skip, lenBytes.length - skip);
            }
            out.writeBytes(value);
            return out.toByteArray();
        }

        static byte[] seq(byte[]... parts) {
            return tlv(0x30, concat(parts));
        }

        static byte[] set(byte[]... parts) {
            return tlv(0x31, concat(parts));
        }

        static byte[] integer(BigInteger value) {
            return tlv(0x02, value.toByteArray());
        }

        static byte[] bool(boolean value) {
            return tlv(0x01, new byte[] {(byte) (value ? 0xFF : 0x00)});
        }

        static byte[] octets(byte[] value) {
            return tlv(0x04, value);
        }

        static byte[] bitString(byte[] value) {
            return tlv(0x03, concat(new byte[] {0}, value));
        }

        static byte[] utf8(String value) {
            return tlv(0x0C, value.getBytes(StandardCharsets.UTF_8));
        }

        static byte[] time(ZonedDateTime t) {
            boolean utc = t.getYear() >= 1950 && t.getYear() < 2050;
            String s = (utc ? UTC_TIME : GENERALIZED_TIME).format(t);
            return tlv(utc ? 0x17 : 0x18, s.getBytes(StandardCharsets.US_ASCII));
        }

        static byte[] oid(String dotted) {
            String[] parts = dotted.split("\\.");
            var out = new ByteArrayOutputStream();
            out.write(Integer.parseInt(parts[0]) * 40 + Integer.parseInt(parts[1]));
            for (int i = 2; i < parts.length; i++) {
                long v = Long.parseLong(parts[i]);
                int groups = Math.max(1, (64 - Long.numberOfLeadingZeros(v) + 6) / 7);
                for (int g = groups - 1; g >= 0; g--) {
                    int b = (int) ((v >>> (7 * g)) & 0x7f);
                    out.write(g == 0 ? b : b | 0x80);
                }
            }
            return tlv(0x06, out.toByteArray());
        }

        private static byte[] concat(byte[]... parts) {
            var out = new ByteArrayOutputStream();
            for (byte[] p : parts) {
                out.writeBytes(p);
            }
            return out.toByteArray();
        }
    }
}
