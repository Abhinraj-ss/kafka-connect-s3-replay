package dcdr.s3replay.core;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.GZIPInputStream;

/**
 * Splits a (optionally gzipped) sink file into records on a separator. Each record is returned
 * as raw bytes, exactly as stored in the file; {@link RecordFormat} decides what they mean.
 */
public final class LineDecoder {

    private final byte[] separator;

    public LineDecoder(byte[] separator) {
        if (separator == null || separator.length == 0) {
            throw new IllegalArgumentException("separator must not be empty");
        }
        this.separator = separator.clone();
    }

    public List<byte[]> decode(byte[] blob, boolean gzipped) throws IOException {
        byte[] data = gzipped ? gunzip(blob) : blob;
        List<byte[]> out = new ArrayList<>();
        int start = 0;
        int i = 0;
        while (i <= data.length - separator.length) {
            if (matches(data, i)) {
                out.add(slice(data, start, i));
                i += separator.length;
                start = i;
            } else {
                i++;
            }
        }
        if (start < data.length) {
            out.add(slice(data, start, data.length));   // last record without trailing separator
        }
        return out;
    }

    private boolean matches(byte[] data, int at) {
        for (int k = 0; k < separator.length; k++) {
            if (data[at + k] != separator[k]) {
                return false;
            }
        }
        return true;
    }

    private static byte[] slice(byte[] data, int from, int to) {
        byte[] b = new byte[to - from];
        System.arraycopy(data, from, b, 0, b.length);
        return b;
    }

    private static byte[] gunzip(byte[] blob) throws IOException {
        try (InputStream in = new GZIPInputStream(new ByteArrayInputStream(blob));
             ByteArrayOutputStream out = new ByteArrayOutputStream(blob.length * 4)) {
            in.transferTo(out);
            return out.toByteArray();
        }
    }

    /** Parses Java-style escapes in a configured separator, e.g. "\\n" -> newline. */
    public static byte[] parseSeparator(String configured) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < configured.length(); i++) {
            char c = configured.charAt(i);
            if (c == '\\' && i + 1 < configured.length()) {
                char n = configured.charAt(++i);
                switch (n) {
                    case 'n': sb.append('\n'); break;
                    case 'r': sb.append('\r'); break;
                    case 't': sb.append('\t'); break;
                    case '\\': sb.append('\\'); break;
                    default: sb.append('\\').append(n);
                }
            } else {
                sb.append(c);
            }
        }
        return sb.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }
}
