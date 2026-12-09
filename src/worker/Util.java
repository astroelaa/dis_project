package worker;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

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
        return HexFormat.of().formatHex(md.digest(s.getBytes(StandardCharsets.UTF_8)));
    }
}
