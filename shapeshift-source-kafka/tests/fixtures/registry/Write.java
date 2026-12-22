// The registry fixtures: records framed as a registry-aware serializer frames them (a zero byte,
// the schema's id in four bytes, big-endian, then the payload), each Avro datum written by Apache
// Avro's own Java writer, the one Confluent's serializer calls. The tests read them back with the
// schemas beside them, by id:
//
//   1 order-v1.avsc   2 order-v2.avsc   3 key.avsc   4 order.schema.json (a JSON Schema)
//
// Run from this directory, with Avro 1.12 and its Jackson on the class path (a Spark
// distribution's `jars/` holds both):
//
//   java -cp '<spark>/jars/*' Write.java
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.avro.Conversions;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;

public class Write {
    static byte[] framed(int id, Schema schema, Object datum) throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(0);
        out.write(ByteBuffer.allocate(4).putInt(id).array());
        BinaryEncoder enc = EncoderFactory.get().binaryEncoder(out, null);
        new GenericDatumWriter<Object>(schema).write(datum, enc);
        enc.flush();
        return out.toByteArray();
    }

    static Schema schema(String file) throws Exception {
        return new Schema.Parser().parse(new File(file));
    }

    // A decimal as its schema stores it: bytes, or a fixed.
    static Object decimal(Schema s, String value) {
        Conversions.DecimalConversion c = new Conversions.DecimalConversion();
        BigDecimal v = new BigDecimal(value);
        return s.getType() == Schema.Type.FIXED
                ? c.toFixed(v, s, LogicalTypes.fromSchema(s))
                : c.toBytes(v, s, LogicalTypes.fromSchema(s));
    }

    static GenericData.Record order(Schema s, long id, String status, String note, String city) {
        GenericData.Record r = new GenericData.Record(s);
        r.put("id", id);
        r.put("customer", "ada");
        r.put("amount", 12.5);
        // 2026-11-29T10:15:30.250Z
        r.put("placed_at", 1795947330250L);
        // 2026-11-30
        r.put("ship_date", 20787);
        r.put("status", new GenericData.EnumSymbol(s.getField("status").schema(), status));
        r.put("note", note);
        r.put("payload", ByteBuffer.wrap(new byte[] {0, (byte) 0xff, 'h', 'i'}));
        r.put("price", decimal(s.getField("price").schema(), "1234.56"));
        r.put("big", decimal(s.getField("big").schema(), "-12345678901234567.89"));
        r.put("tags", List.of("rush", "gift"));
        Map<String, Long> attrs = new TreeMap<>();
        attrs.put("weight_g", 750L);
        r.put("attrs", attrs);
        if (city != null) {
            Schema addr = s.getField("address").schema().getTypes().get(1);
            GenericData.Record a = new GenericData.Record(addr);
            a.put("city", city);
            a.put("zip", null);
            r.put("address", a);
        }
        // 2026-11-29T10:15:30.250001, no zone
        r.put("local_at", 1795947330250001L);
        r.put("ratio", 0.1f);
        r.put("either", 7L);
        return r;
    }

    public static void main(String[] args) throws Exception {
        Schema v1 = schema("order-v1.avsc");
        Schema v2 = schema("order-v2.avsc");
        Schema key = schema("key.avsc");

        GenericData.Record a = order(v1, 7, "NEW", null, "Lisbon");
        a.put("qty", 3);
        Files.write(new File("order-v1.bin").toPath(), framed(1, v1, a));

        // Version 2: `qty` widened to a long, and a field added.
        GenericData.Record b = order(v2, 8, "PAID", "leave at door", null);
        b.put("qty", 5_000_000_000L);
        b.put("channel", "web");
        Files.write(new File("order-v2.bin").toPath(), framed(2, v2, b));

        Files.write(new File("key.bin").toPath(), framed(3, key, "order-7"));

        // A JSON Schema record: the payload is the JSON's UTF-8, framed the same way.
        byte[] json = "{\"id\":9,\"customer\":\"bo\",\"placed_at\":\"2026-11-29T10:15:30Z\",\"blob\":\"AP8=\"}"
                .getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream js = new ByteArrayOutputStream();
        js.write(0);
        js.write(ByteBuffer.allocate(4).putInt(4).array());
        js.write(json);
        Files.write(new File("order-json.bin").toPath(), js.toByteArray());
    }
}
