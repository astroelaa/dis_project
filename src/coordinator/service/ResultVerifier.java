
package coordinator.service;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

public class ResultVerifier {

    private final String targetHash;

    public ResultVerifier(String targetHash) {

        if (targetHash == null || targetHash.trim().isEmpty()) {
            throw new IllegalArgumentException(
                    "Target hash cannot be empty"
            );
        }

        this.targetHash = targetHash.trim();
    }


    public boolean verify(String password) {

        if (password == null) {
            return false;
        }

        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");


            byte[] hashBytes = md.digest(password.getBytes());

            StringBuilder result = new StringBuilder();

            for (byte b : hashBytes) {
                result.append(String.format("%02x", b));
            }

            return result.toString().equals(targetHash);

        } catch (NoSuchAlgorithmException e) {

            throw new IllegalStateException(
                    "SHA-256 algorithm is not available",
                    e
            );
        }
    }

    public String getTargetHash() {
        return targetHash;
    }
}
