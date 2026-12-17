package dcdr.s3replay.core;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Random;
import java.util.zip.GZIPOutputStream;

import org.junit.jupiter.api.Test;

import dcdr.s3replay.core.RecordFormat.JsonDecode;

/** JsonFormat and ByteArrayFormat files as the Confluent S3 Sink writes them. */
class RecordFormatTest {

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String s(byte[] b) {
        return new String(b, StandardCharsets.UTF_8);
    }

    private static byte[] gzip(byte[] data) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (GZIPOutputStream gz = new GZIPOutputStream(bos)) {
            gz.write(data);
        }
        return bos.toByteArray();
    }

    @Test
    void extensionsMatchTheSinkFormat() {
        RecordFormat bin = RecordFormat.bytearray(".bin", b("\n"));
        RecordFormat json = RecordFormat.json(JsonDecode.AUTO);
        assertTrue(bin.accepts("bin"));
        assertTrue(bin.accepts("bin.gz"));
        assertFalse(bin.accepts("json"));
        assertTrue(json.accepts("json.gz"));
        assertFalse(json.accepts("bin"));
        assertTrue(RecordFormat.bytearray("dat", b("\n")).accepts("dat.gz"));
    }

    @Test
    void jsonConverterObjectsComeBackAsIs() throws IOException {
        // sink value.converter=JsonConverter (schemas.enable=false): one object per line
        byte[] file = b("{\"id\":1,\"tags\":[\"a\",\"b\"]}\n{\"id\":2,\"note\":\"x\\ny\"}\n");
        for (JsonDecode mode : new JsonDecode[] {JsonDecode.RAW, JsonDecode.AUTO}) {
            List<byte[]> v = RecordFormat.json(mode).decode(file, false);
            assertEquals(2, v.size());
            assertEquals("{\"id\":1,\"tags\":[\"a\",\"b\"]}", s(v.get(0)));
            assertEquals("{\"id\":2,\"note\":\"x\\ny\"}", s(v.get(1)));
        }
    }

    @Test
    void stringConverterValuesAreUnquoted() throws IOException {
        // sink value.converter=StringConverter: each value is written as a JSON string literal
        String original = "{\"msg\":\"two\nlines\", \"q\":\"\\\"\"} é 😀";
        String line = "\"{\\\"msg\\\":\\\"two\\nlines\\\", \\\"q\\\":\\\"\\\\\\\"\\\"} é 😀\"";
        String escapedUnicode = "\"\\u00e9\\ud83d\\ude00\\/\\t\"";
        byte[] file = b(line + "\n" + escapedUnicode + "\n");
        for (JsonDecode mode : new JsonDecode[] {JsonDecode.STRING, JsonDecode.AUTO}) {
            List<byte[]> v = RecordFormat.json(mode).decode(file, false);
            assertEquals(original, s(v.get(0)));
            assertEquals("é😀/\t", s(v.get(1)));
        }
    }

    @Test
    void byteArrayConverterValuesAreByteExactViaBase64() throws IOException {
        // sink value.converter=ByteArrayConverter with JsonFormat: bytes are written as base64 strings.
        // Values may contain newlines and any byte; base64 brings them back exactly.
        Random rnd = new Random(7);
        List<byte[]> originals = new ArrayList<>();
        StringBuilder file = new StringBuilder();
        for (int i = 0; i < 50; i++) {
            byte[] o = new byte[rnd.nextInt(300)];
            rnd.nextBytes(o);
            if (o.length > 2) {
                o[1] = '\n';
                o[2] = '\r';
            }
            originals.add(o);
            file.append('"').append(Base64.getEncoder().encodeToString(o)).append('"').append(i % 2 == 0 ? "\n" : "\r\n");
        }
        List<byte[]> v = RecordFormat.json(JsonDecode.BASE64).decode(gzip(b(file.toString())), true);
        assertEquals(originals.size(), v.size());
        for (int i = 0; i < v.size(); i++) {
            assertArrayEquals(originals.get(i), v.get(i), "record " + i);
        }
    }

    @Test
    void nullLinesBecomeNullValues() throws IOException {
        for (JsonDecode mode : JsonDecode.values()) {
            List<byte[]> v = RecordFormat.json(mode).decode(b("null\n"), false);
            assertEquals(1, v.size());
            assertNull(v.get(0), mode.name());
        }
    }

    @Test
    void wrongDecodeModeFailsLoudly() {
        RecordFormat strict = RecordFormat.json(JsonDecode.STRING);
        assertThrows(ReplayException.class, () -> strict.decode(b("{\"a\":1}\n"), false));
        RecordFormat b64 = RecordFormat.json(JsonDecode.BASE64);
        assertThrows(ReplayException.class, () -> b64.decode(b("\"not base64!\"\n"), false));
        assertThrows(ReplayException.class, () -> RecordFormat.json(JsonDecode.AUTO).decode(b("\"open\n"), false));
    }

    @Test
    void bytearrayFilesAreUnchanged() throws IOException {
        List<byte[]> v = RecordFormat.bytearray(".bin", b("\n")).decode(b("{\"a\":1}\n\"q\"\nnull\n"), false);
        assertEquals(List.of("{\"a\":1}", "\"q\"", "null"), List.of(s(v.get(0)), s(v.get(1)), s(v.get(2))));
    }

    // ------------------------------------------------------------------ through the cursor
    private static PartitionCursor cursor(CoreTest.Store store, RecordFormat values, RecordFormat keys) {
        PartitionCursor.Settings set = new PartitionCursor.Settings("topics", values, keys, true, 300_000, 100,
            PartitionCursor.StartFrom.EARLIEST);
        return new PartitionCursor(store, "orders", 0, set, () -> 0L);
    }

    @Test
    void cursorReadsJsonFilesWithJsonKeySidecars() throws IOException {
        CoreTest.Store store = new CoreTest.Store();
        String stem = "topics/orders/partition=0/orders+0+";
        byte[] v0 = {0, '\n', (byte) 0xFF};
        byte[] v1 = b("plain");
        store.objects.put(stem + "0000000000.json.gz", gzip(b(
            "\"" + Base64.getEncoder().encodeToString(v0) + "\"\n\"" + Base64.getEncoder().encodeToString(v1) + "\"\n")));
        store.objects.put(stem + "0000000000.keys.json.gz", gzip(b("\"k0\"\nnull\n")));
        store.objects.put(stem + "0000000002.json.gz", gzip(b("null\n")));
        store.objects.put(stem + "0000000002.keys.json.gz", gzip(b("\"k2\"\n")));

        PartitionCursor c = cursor(store, RecordFormat.json(JsonDecode.BASE64), RecordFormat.json(JsonDecode.AUTO));
        c.resume(null);
        List<ReplayRecord> r = new ArrayList<>(c.poll(10));
        r.addAll(c.poll(10));
        assertEquals(3, r.size());
        assertArrayEquals(v0, r.get(0).value());
        assertEquals("k0", s(r.get(0).key()));
        assertArrayEquals(v1, r.get(1).value());
        assertNull(r.get(1).key());
        assertNull(r.get(2).value());                 // tombstone
        assertEquals("k2", s(r.get(2).key()));
        assertEquals(2L, r.get(2).sourceOffset());
    }

    @Test
    void cursorReadsBinValuesWithJsonKeys() throws IOException {
        CoreTest.Store store = new CoreTest.Store();
        String stem = "topics/orders/partition=0/orders+0+0000000000";
        store.objects.put(stem + ".bin", b("a\nb\n"));
        store.objects.put(stem + ".keys.json", b("\"ka\"\n\"kb\"\n"));
        PartitionCursor c = cursor(store, RecordFormat.bytearray(".bin", b("\n")), RecordFormat.json(JsonDecode.AUTO));
        c.resume(null);
        List<ReplayRecord> r = c.poll(10);
        assertEquals("kb", s(r.get(1).key()));
        assertEquals("b", s(r.get(1).value()));
    }

    @Test
    void cursorRefusesFilesOfAnotherFormat() throws IOException {
        CoreTest.Store store = new CoreTest.Store();
        store.objects.put("topics/orders/partition=0/orders+0+0000000000.bin", b("a\n"));
        PartitionCursor c = cursor(store, RecordFormat.json(JsonDecode.AUTO), null);
        c.resume(null);
        ReplayException e = assertThrows(ReplayException.class, () -> c.poll(10));
        assertTrue(e.getMessage().contains("format"), e.getMessage());
    }
}
