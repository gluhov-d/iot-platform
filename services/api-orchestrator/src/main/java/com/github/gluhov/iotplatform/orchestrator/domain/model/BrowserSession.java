package com.github.gluhov.iotplatform.orchestrator.domain.model;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Optional;
import java.util.regex.Pattern;

import static java.nio.charset.StandardCharsets.UTF_8;

public record BrowserSession(String subject, String sid, String access, String refresh, long generation,
                             String csrf, Instant expiresAt, Instant deadline) {
    private static final Pattern BROWSER = Pattern.compile("(edg(?:a|ios)?|opr|firefox|fxios|chrome|crios|safari)/[0-9]+");

    public static Optional<String> fingerprint(String userAgent) {
        if (userAgent == null) return Optional.empty();
        String ua = userAgent.toLowerCase(Locale.ROOT);
        String os = ua.contains("android") ? "android" : ua.contains("iphone") || ua.contains("ipad") ? "ios"
                : ua.contains("windows nt") ? "windows" : ua.contains("mac os x") ? "macos"
                : ua.contains("linux") ? "linux" : null;
        if (os == null) return Optional.empty();
        var matcher = BROWSER.matcher(ua);
        String browser = null;
        while (matcher.find()) {
            String family = matcher.group(1);
            if (family.startsWith("edg")) { browser = "edge"; break; }
            if (family.equals("opr")) { browser = "opera"; break; }
            if (browser == null) browser = switch (family) {
                case "crios" -> "chrome";
                case "fxios" -> "firefox";
                default -> family;
            };
        }
        return browser == null ? Optional.empty() : Optional.of(hash(browser + ":" + os));
    }

    public static String hash(String input) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(input.getBytes(UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override public String toString() { return "BrowserSession[скрыто]"; }
}
