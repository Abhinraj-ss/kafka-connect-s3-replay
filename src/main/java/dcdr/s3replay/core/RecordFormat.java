package dcdr.s3replay.core;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/**
 * One file format of the Confluent S3 Sink, as seen by the replay.
 *
 * <h2>ByteArrayFormat ({@code .bin})</h2>
 * The raw value bytes, followed by {@code format.bytearray.separator}. Byte-exact, but a value
 * that itself contains the separator cannot be told apart from two records.
 *
 * <h2>JsonFormat ({@code .json})</h2>
 * One JSON document per line. What that document is depends on the sink's {@code value.converter}:
 * <table>
 *   <tr><th>sink value.converter</th><th>line in the file</th><th>{@code format.json.decode}</th></tr>
 *   <tr><td>JsonConverter (schemas.enable=false)</td><td>{@code {"a":1}}</td><td>{@code raw} or {@code auto}</td></tr>
 *   <tr><td>StringConverter</td><td>{@code "{\"a\":1}"} (a JSON string)</td><td>{@code string} or {@code auto}</td></tr>
 *   <tr><td>ByteArrayConverter</td><td>{@code "eyJhIjoxfQ=="} (base64 in a JSON string)</td><td>{@code base64}</td></tr>
 * </table>
 * A line {@code null} is replayed as a null value (tombstone) in every mode.
 * {@code base64} gives back the original bytes exactly, including values with newlines in them.
 */
public final class RecordFormat {

    public enum Kind { BYTEARRAY, JSON }

    /** How a JSON line becomes the record's bytes. */
    public enum JsonDecode {
        /** JSON string → its text; anything else → the line as-is. */
        AUTO,
        /** The line as-is (objects, arrays, numbers). */
        RAW,
        /** The line must be a JSON string; its text (UTF-8) is the value. */
        STRING,
        /** The line must be a JSON string holding base64; the decoded bytes are the value. */
        BASE64
    }

    private static final byte[] NULL = "null".getBytes(StandardCharsets.US_ASCII);

    private final Kind kind;
    private final String extension;   // with the dot: ".bin", ".json"
    private final LineDecoder lines;
    private final JsonDecode jsonDecode;

    private RecordFormat(Kind kind, String extension, LineDecoder lines, JsonDecode jsonDecode) {
        this.kind = kind;
        this.extension = extension.startsWith(".") ? extension : "." + extension;
        this.lines = lines;
        this.jsonDecode = jsonDecode;
    }

    /** Sink ByteArrayFormat with its {@code format.bytearray.extension} and separator. */
    public static RecordFormat bytearray(String extension, byte[] separator) {
        return new RecordFormat(Kind.BYTEARRAY, extension, new LineDecoder(separator), null);
    }

    /** Sink JsonFormat: always '\n'-separated (a trailing '\r' is dropped). */
    public static RecordFormat json(JsonDecode decode) {
        return new RecordFormat(Kind.JSON, ".json", new LineDecoder(new byte[] {'\n'}), decode);
    }

    public Kind kind() {
        return kind;
    }

    /** Extension the sink gives these files, without compression: ".bin", ".json". */
    public String extension() {
        return extension;
    }

    /** True if a file extension (without the leading dot, e.g. "json.gz") belongs to this format. */
    public boolean accepts(String fileExtension) {
        String e = "." + fileExtension;
        return e.equals(extension) || e.equals(extension + ".gz");
    }

    /** Record values in file order; an element is null for a JSON {@code null} line. */
    public List<byte[]> decode(byte[] blob, boolean gzipped) throws IOException {
        List<byte[]> raw = lines.decode(blob, gzipped);
        if (kind == Kind.BYTEARRAY) {
            return raw;
        }
        List<byte[]> out = new ArrayList<>(raw.size());
        for (int i = 0; i < raw.size(); i++) {
            out.add(decodeJsonLine(stripCr(raw.get(i)), i));
        }
        return out;
    }

    private byte[] decodeJsonLine(byte[] line, int index) {
        int first = firstNonSpace(line);
        if (first < 0) {
            throw new ReplayException("JSON line " + index + " is empty");
        }
        if (isNull(line, first)) {
            return null;
        }
        boolean isString = line[first] == '"';
        switch (jsonDecode) {
            case RAW:
                return line;
            case AUTO:
                return isString ? utf8(unquote(line, index)) : line;
            case STRING:
                requireString(isString, index, "string");
                return utf8(unquote(line, index));
            case BASE64:
                requireString(isString, index, "base64");
                try {
                    return Base64.getDecoder().decode(unquote(line, index));
                } catch (IllegalArgumentException e) {
                    throw new ReplayException("JSON line " + index + " is not valid base64: " + e.getMessage());
                }
            default:
                throw new IllegalStateException(String.valueOf(jsonDecode));
        }
    }

    private static void requireString(boolean isString, int index, String mode) {
        if (!isString) {
            throw new ReplayException("JSON line " + index + " is not a JSON string, but format.json.decode="
                + mode + " expects one. Check the sink's value.converter.");
        }
    }

    // ------------------------------------------------------------------ small JSON helpers
    private static byte[] stripCr(byte[] line) {
        if (line.length > 0 && line[line.length - 1] == '\r') {
            byte[] b = new byte[line.length - 1];
            System.arraycopy(line, 0, b, 0, b.length);
            return b;
        }
        return line;
    }

    private static int firstNonSpace(byte[] b) {
        for (int i = 0; i < b.length; i++) {
            if (b[i] != ' ' && b[i] != '\t') {
                return i;
            }
        }
        return -1;
    }

    private static boolean isNull(byte[] line, int first) {
        int end = line.length;
        while (end > first && (line[end - 1] == ' ' || line[end - 1] == '\t')) {
            end--;
        }
        if (end - first != NULL.length) {
            return false;
        }
        for (int k = 0; k < NULL.length; k++) {
            if (line[first + k] != NULL[k]) {
                return false;
            }
        }
        return true;
    }

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /** Parses one JSON string literal that makes up the whole line. */
    static String unquote(byte[] line, int index) {
        String s = new String(line, StandardCharsets.UTF_8).trim();
        if (s.length() < 2 || s.charAt(0) != '"' || s.charAt(s.length() - 1) != '"') {
            throw new ReplayException("JSON line " + index + " is not a complete JSON string");
        }
        StringBuilder out = new StringBuilder(s.length());
        for (int i = 1; i < s.length() - 1; i++) {
            char c = s.charAt(i);
            if (c == '"') {
                throw new ReplayException("JSON line " + index + " has an unescaped quote at " + i);
            }
            if (c != '\\') {
                out.append(c);
                continue;
            }
            if (++i >= s.length() - 1) {
                throw new ReplayException("JSON line " + index + " ends inside an escape");
            }
            char e = s.charAt(i);
            switch (e) {
                case '"': out.append('"'); break;
                case '\\': out.append('\\'); break;
                case '/': out.append('/'); break;
                case 'b': out.append('\b'); break;
                case 'f': out.append('\f'); break;
                case 'n': out.append('\n'); break;
                case 'r': out.append('\r'); break;
                case 't': out.append('\t'); break;
                case 'u':
                    if (i + 4 >= s.length()) {
                        throw new ReplayException("JSON line " + index + " has a short \\u escape");
                    }
                    try {
                        out.append((char) Integer.parseInt(s.substring(i + 1, i + 5), 16));
                    } catch (NumberFormatException ex) {
                        throw new ReplayException("JSON line " + index + " has a bad \\u escape");
                    }
                    i += 4;     // surrogate pairs come as two \\u escapes and join up in the String
                    break;
                default:
                    throw new ReplayException("JSON line " + index + " has an unknown escape \\" + e);
            }
        }
        return out.toString();
    }

    @Override
    public String toString() {
        return kind == Kind.JSON ? "json(" + jsonDecode.name().toLowerCase(java.util.Locale.ROOT) + ")" : "bytearray(" + extension + ")";
    }
}
