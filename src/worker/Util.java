package worker;

import java.security.MessageDigest;

public class Util {
    static String indexToString(long index, int length, String alphabet) {
        int n = alphabet.length();
        char[] out = new char[length];
        for (int i = length - 1; i >= 0; i--) {
            out[i] = alphabet.charAt((int) (index % n));
            index /= n;
        }
        return new String(out);
    }

    static String sha256Hex(MessageDigest md, String s) {
        md.reset();
        byte[] digest = md.digest(s.getBytes());
        StringBuilder sb = new StringBuilder();
        for (byte b : digest) sb.append(String.format("%02x", b));
        return sb.toString();
    }
}
