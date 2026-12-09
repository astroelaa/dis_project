
package coordinator.service;

import java.security.MessageDigest;
import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.Locale;

public class ResultVerifier {

    private final String targetHash;

    public ResultVerifier(String targetHash) {

        if (targetHash == null || targetHash.trim().isEmpty()) {
            throw new IllegalArgumentException(
                    "Target hash cannot be empty"
            );
        }

        this.targetHash = targetHash.trim().toLowerCase(Locale.ROOT);
    }


    public boolean verify(String password) {

        if (password == null) {
            return false;
        }

        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(password.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest).equals(targetHash);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    public String getTargetHash() {
        return targetHash;
    }
}
