// Tables with equality deletes, written by Iceberg's own Java writers as Flink's upsert mode
// commits them, and their live rows as Iceberg's own reader reads them.
//
// `shapeshift check` and `shapeshift compact` apply equality deletes; these tables are what they
// are checked against (`verify_equality.py` runs them on them, and
// `shapeshift-iceberg/tests/fixtures/equality/` holds a copy for the tests). Build and run it
// with the Iceberg Spark runtime jar and PySpark's jars, which carry Hadoop and Parquet:
//
//     javac -cp "$JAR:$PYSPARK_JARS/*" -d build EqualityTables.java
//     java -cp "build:$JAR:$PYSPARK_JARS/*" EqualityTables <dir> [codec]
//     java -cp "build:$JAR:$PYSPARK_JARS/*" EqualityTables read <table>
//     java -cp "build:$JAR:$PYSPARK_JARS/*" EqualityTables partitions <table>
//
// It writes `<dir>/upsert`, `<dir>/regions`, `<dir>/zones`, `<dir>/readings` and
// `<dir>/promoted` (Hadoop layout, format version 2) and `<dir>/keys` (format version 3), and
// beside each `<name>.rows.json`: its
// live rows, by `IcebergGenerics`, which applies the deletes. `read` prints a table's live rows
// so: a table shapeshift compacted is read back by Iceberg's own reader. `partitions` prints the
// partition of each data file a scan plans, as Iceberg's planner reads it from the manifests.
// The commits are modelled on what Flink's upsert
// mode commits (a `RowDelta` of rows and equality deletes); Flink's own writers are not used.
// Their Parquet is zstd, Iceberg's default, unless `codec` names another. The test copy is
// `snappy`, which a build without `--features zstd` reads, written to `/warehouse` (the path its
// metadata records; a check finds the files where the table is now) and copied without Hadoop's
// `.crc` files.

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.types.Types;

public class EqualityTables {
  static Map<String, String> V2 = Map.of("format-version", "2");
  static Map<String, String> V3 = Map.of("format-version", "3");

  /**
   * One table's writers: data files of `data` (the table's schema, or some of its columns, as
   * a migrated file holds), and deletes by `keys`, in any of the table's specs.
   */
  static class Writer {
    final Table table;
    final GenericFileWriterFactory factory;
    final Schema keySchema;
    static int task = 0;

    Writer(Table table, String... keys) {
      this(table, table.schema(), keys);
    }

    Writer(Table table, Schema data, String... keys) {
      this.table = table;
      this.keySchema = table.schema().select(keys);
      int[] ids = new int[keys.length];
      for (int i = 0; i < keys.length; i++) {
        ids[i] = table.schema().findField(keys[i]).fieldId();
      }
      this.factory =
          new GenericFileWriterFactory.Builder(table)
              .dataSchema(data)
              .dataFileFormat(FileFormat.PARQUET)
              .deleteFileFormat(FileFormat.PARQUET)
              .equalityFieldIds(ids)
              .equalityDeleteRowSchema(keySchema)
              .build();
    }

    EncryptedOutputFile out(PartitionSpec spec, StructLike partition) {
      OutputFileFactory files =
          OutputFileFactory.builderFor(table, 1, ++task).format(FileFormat.PARQUET).build();
      return partition == null ? files.newOutputFile() : files.newOutputFile(spec, partition);
    }

    DataFile data(PartitionSpec spec, StructLike partition, List<Record> rows) throws IOException {
      DataWriter<Record> w = factory.newDataWriter(out(spec, partition), spec, partition);
      try (w) {
        for (Record r : rows) {
          w.write(r);
        }
      }
      return w.toDataFile();
    }

    /** Each key a value, or for more than one column a list, in the table's column order. */
    DeleteFile equality(PartitionSpec spec, StructLike partition, List<?> keys)
        throws IOException {
      EqualityDeleteWriter<Record> w =
          factory.newEqualityDeleteWriter(out(spec, partition), spec, partition);
      try (w) {
        for (Object k : keys) {
          List<?> values = k instanceof List ? (List<?>) k : List.of(k);
          Record r = GenericRecord.create(keySchema);
          for (int i = 0; i < values.size(); i++) {
            r.set(i, values.get(i));
          }
          w.write(r);
        }
      }
      return w.toDeleteFile();
    }

    DeleteFile positions(PartitionSpec spec, StructLike partition, DataFile file, long... at)
        throws IOException {
      PositionDeleteWriter<Record> w =
          factory.newPositionDeleteWriter(out(spec, partition), spec, partition);
      try (w) {
        for (long pos : at) {
          PositionDelete<Record> d = PositionDelete.create();
          w.write(d.set(file.location(), pos));
        }
      }
      return w.toDeleteFile();
    }
  }

  static Record row(Schema schema, Object... values) {
    Record r = GenericRecord.create(schema);
    for (int i = 0; i < values.length; i++) {
      r.set(i, values[i]);
    }
    return r;
  }

  /**
   * An unpartitioned table keyed by `id`, upserted as Flink's upsert mode commits: each commit
   * deletes by key every key it writes (so the row an older commit wrote is gone), and a key
   * written twice in one commit has its first row deleted by position.
   */
  static Table upsert(HadoopTables tables, String dir) throws IOException {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "amount", Types.DoubleType.get()),
            Types.NestedField.optional(3, "status", Types.StringType.get()));
    Table t = tables.create(schema, PartitionSpec.unpartitioned(), V2, dir + "/upsert");
    Writer w = new Writer(t, "id");
    PartitionSpec spec = t.spec();

    // 1: five rows, and a delete of their keys (it deletes nothing older).
    DataFile one =
        w.data(
            spec,
            null,
            List.of(
                row(schema, 1, 10.0, "new"),
                row(schema, 2, 20.0, "new"),
                row(schema, 3, 30.0, "new"),
                row(schema, 4, 40.0, "new"),
                row(schema, 5, 50.0, "new")));
    t.newRowDelta()
        .addRows(one)
        .addDeletes(w.equality(spec, null, List.of(1, 2, 3, 4, 5)))
        .commit();

    // 2: 2 upserted; 3 upserted twice (its first row here deleted by position); 6 new.
    DataFile two =
        w.data(
            spec,
            null,
            List.of(
                row(schema, 2, 25.0, "billed"),
                row(schema, 3, 31.0, "billed"),
                row(schema, 3, 32.0, "shipped"),
                row(schema, 6, -1.0, "refunded")));
    t.newRowDelta()
        .addRows(two)
        .addDeletes(w.equality(spec, null, List.of(2, 3, 3, 6)))
        .addDeletes(w.positions(spec, null, two, 1))
        .commit();

    // 3: 4 deleted, and 1 upserted.
    DataFile three = w.data(spec, null, List.of(row(schema, 1, 11.0, "shipped")));
    t.newRowDelta()
        .addRows(three)
        .addDeletes(w.equality(spec, null, List.of(4, 1)))
        .commit();
    return t;
  }

  /**
   * A table keyed by `sku` that began unpartitioned and is now partitioned by `region`. A
   * delete in one partition reaches only that spec's files of that partition; a delete written
   * in the unpartitioned spec reaches every file.
   */
  static Table regions(HadoopTables tables, String dir) throws IOException {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "sku", Types.StringType.get()),
            Types.NestedField.optional(2, "region", Types.StringType.get()),
            Types.NestedField.optional(3, "qty", Types.IntegerType.get()));
    Table t = tables.create(schema, PartitionSpec.unpartitioned(), V2, dir + "/regions");
    PartitionSpec flat = t.spec();

    // 1, unpartitioned: a in EU, b in US, c in EU.
    Writer w = new Writer(t, "sku");
    t.newAppend()
        .appendFile(
            w.data(
                flat,
                null,
                List.of(row(schema, "a", "EU", 1), row(schema, "b", "US", 2), row(schema, "c", "EU", 3))))
        .commit();

    t.updateSpec().addField("region").commit();
    PartitionSpec byRegion = t.spec();
    w = new Writer(t, "sku");
    PartitionKey eu = new PartitionKey(byRegion, schema);
    eu.partition(row(schema, "a", "EU", 0));
    PartitionKey us = new PartitionKey(byRegion, schema);
    us.partition(row(schema, "a", "US", 0));

    // 2, by region: a and d in EU, a and e in US.
    t.newAppend()
        .appendFile(w.data(byRegion, eu, List.of(row(schema, "a", "EU", 10), row(schema, "d", "EU", 4))))
        .appendFile(w.data(byRegion, us, List.of(row(schema, "a", "US", 20), row(schema, "e", "US", 5))))
        .commit();

    // 3: a deleted in EU. Not the a in US (another partition), nor the a the unpartitioned
    // file holds (another spec).
    t.newRowDelta().addDeletes(w.equality(byRegion, eu, List.of("a"))).commit();

    // 4: b and e deleted in the unpartitioned spec: everywhere.
    t.newRowDelta().addDeletes(w.equality(flat, null, List.of("b", "e"))).commit();
    return t;
  }

  /**
   * A format version 3 table partitioned by `region`, whose deletes match on two columns that
   * an older file does not hold: one migrated without its partition column (its rows take
   * the partition's value), and one written before `tier`, added with an initial default
   * (its rows take the default).
   */
  static Table keys(HadoopTables tables, String dir) throws IOException {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "sku", Types.StringType.get()),
            Types.NestedField.optional(2, "region", Types.StringType.get()),
            Types.NestedField.optional(3, "qty", Types.IntegerType.get()));
    PartitionSpec byRegion = PartitionSpec.builderFor(schema).identity("region").build();
    Table t = tables.create(schema, byRegion, V3, dir + "/keys");
    PartitionSpec spec = t.spec();
    PartitionKey eu = new PartitionKey(spec, t.schema());
    eu.partition(row(schema, "a", "EU", 0));
    PartitionKey us = new PartitionKey(spec, t.schema());
    us.partition(row(schema, "a", "US", 0));

    // 1: a and b in EU, in a file without `region`, as a migrated file often is; a and c in US.
    Schema bare = t.schema().select("sku", "qty");
    Writer migrated = new Writer(t, bare, "sku");
    Writer byKeyAndRegion = new Writer(t, "sku", "region");
    t.newAppend()
        .appendFile(migrated.data(spec, eu, List.of(row(bare, "a", 1), row(bare, "b", 2))))
        .appendFile(
            byKeyAndRegion.data(
                spec, us, List.of(row(schema, "a", "US", 3), row(schema, "c", "US", 4))))
        .commit();

    // `tier` added: the rows of the files before it read it as "std".
    t.updateSchema().addColumn("tier", Types.StringType.get(), Literal.of("std")).commit();
    Schema tiered = t.schema();
    Writer byKeyAndTier = new Writer(t, "sku", "tier");

    // 2: d and e in EU.
    t.newAppend()
        .appendFile(
            byKeyAndTier.data(
                spec,
                eu,
                List.of(row(tiered, "d", "EU", 5, "gold"), row(tiered, "e", "EU", 7, "std"))))
        .commit();

    // 3: (a, EU) deleted: the migrated file's a, by its partition's value; not the US a.
    t.newRowDelta()
        .addDeletes(byKeyAndRegion.equality(spec, eu, List.of(List.of("a", "EU"))))
        .commit();

    // 4: in US, (c, std) and (a, gold) deleted: c, by tier's default; not a, whose tier is std.
    t.newRowDelta()
        .addDeletes(
            byKeyAndTier.equality(
                spec, us, List.of(List.of("c", "std"), List.of("a", "gold"))))
        .commit();
    return t;
  }

  /**
   * A table partitioned by `region` from the start and upserted as Flink's upsert mode does
   * on a partitioned table, keyed by `(sku, region)` (its key must hold the partition's
   * columns). Its first rows in EU come from a file migrated without `region`.
   */
  static Table zones(HadoopTables tables, String dir) throws IOException {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "sku", Types.StringType.get()),
            Types.NestedField.optional(2, "region", Types.StringType.get()),
            Types.NestedField.optional(3, "qty", Types.IntegerType.get()));
    PartitionSpec byRegion = PartitionSpec.builderFor(schema).identity("region").build();
    Table t = tables.create(schema, byRegion, V2, dir + "/zones");
    PartitionSpec spec = t.spec();
    PartitionKey eu = new PartitionKey(spec, t.schema());
    eu.partition(row(schema, "a", "EU", 0));
    PartitionKey us = new PartitionKey(spec, t.schema());
    us.partition(row(schema, "a", "US", 0));
    Schema bare = t.schema().select("sku", "qty");
    Writer migrated = new Writer(t, bare, "sku", "region");
    Writer w = new Writer(t, "sku", "region");

    // 1: a, b and f in EU, migrated without `region`; a and c in US.
    t.newAppend()
        .appendFile(
            migrated.data(
                spec, eu, List.of(row(bare, "a", 1), row(bare, "b", 2), row(bare, "f", 3))))
        .appendFile(
            w.data(spec, us, List.of(row(schema, "a", "US", 3), row(schema, "c", "US", 4))))
        .commit();

    // 2, in EU: a and d upserted.
    t.newRowDelta()
        .addRows(
            w.data(spec, eu, List.of(row(schema, "a", "EU", 10), row(schema, "d", "EU", 5))))
        .addDeletes(w.equality(spec, eu, List.of(List.of("a", "EU"), List.of("d", "EU"))))
        .commit();

    // 3, in US: c upserted; e upserted twice, its first row deleted by position.
    DataFile three =
        w.data(
            spec,
            us,
            List.of(
                row(schema, "c", "US", 40), row(schema, "e", "US", 6), row(schema, "e", "US", 7)));
    t.newRowDelta()
        .addRows(three)
        .addDeletes(w.equality(spec, us, List.of(List.of("c", "US"), List.of("e", "US"))))
        .addDeletes(w.positions(spec, us, three, 1))
        .commit();

    // 4, in EU: b deleted.
    t.newRowDelta().addDeletes(w.equality(spec, eu, List.of(List.of("b", "EU")))).commit();
    return t;
  }

  /**
   * A table partitioned on the types only another engine writes: identity on an `int`, a
   * `float` and a `timestamptz`, and `hour` on another `timestamptz`; keyed by `id` and the
   * identity partitions' columns. Its first rows in one partition come from a file migrated
   * with none of the identity partitions' columns.
   */
  static Table readings(HadoopTables tables, String dir) throws IOException {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.StringType.get()),
            Types.NestedField.optional(2, "bucket", Types.IntegerType.get()),
            Types.NestedField.optional(3, "w", Types.FloatType.get()),
            Types.NestedField.optional(4, "at", Types.TimestampType.withZone()),
            Types.NestedField.optional(5, "seen", Types.TimestampType.withZone()));
    PartitionSpec spec =
        PartitionSpec.builderFor(schema)
            .identity("bucket")
            .identity("w")
            .identity("at")
            .hour("seen")
            .build();
    Table t = tables.create(schema, spec, V2, dir + "/readings");
    spec = t.spec();
    OffsetDateTime a = OffsetDateTime.parse("2026-01-01T00:00:00Z");
    OffsetDateTime b = OffsetDateTime.parse("2026-01-02T00:00:00Z");
    OffsetDateTime ten = OffsetDateTime.parse("2026-03-01T10:15:00Z");
    OffsetDateTime eleven = OffsetDateTime.parse("2026-03-01T11:45:00Z");
    // A partition key reads a timestamp as Iceberg holds it internally (micros).
    InternalRecordWrapper internal = new InternalRecordWrapper(schema.asStruct());
    PartitionKey one = new PartitionKey(spec, t.schema());
    one.partition(internal.wrap(row(schema, "x", 1, 0.5f, a, ten)));
    PartitionKey two = new PartitionKey(spec, t.schema());
    two.partition(internal.wrap(row(schema, "x", 2, 1.5f, b, eleven)));
    Schema bare = t.schema().select("id", "seen");
    Writer migrated = new Writer(t, bare, "id", "bucket", "w", "at");
    Writer w = new Writer(t, "id", "bucket", "w", "at");

    // 1: a, b and c in the first partition, migrated with only `id` and `seen`; a and d in the
    // second.
    t.newAppend()
        .appendFile(
            migrated.data(
                spec,
                one,
                List.of(
                    row(bare, "a", ten),
                    row(bare, "b", ten.plusMinutes(5)),
                    row(bare, "c", ten.plusMinutes(15)))))
        .appendFile(
            w.data(
                spec,
                two,
                List.of(
                    row(schema, "a", 2, 1.5f, b, eleven),
                    row(schema, "d", 2, 1.5f, b, eleven.plusMinutes(5)))))
        .commit();

    // 2, in the first: a upserted. The delete matches the migrated a only through the values
    // its partition records.
    t.newRowDelta()
        .addRows(w.data(spec, one, List.of(row(schema, "a", 1, 0.5f, a, ten.plusMinutes(25)))))
        .addDeletes(w.equality(spec, one, List.of(List.of("a", 1, 0.5f, a))))
        .commit();

    // 3, in the second: d deleted, e written; the delete of e reaches no older row.
    t.newRowDelta()
        .addRows(w.data(spec, two, List.of(row(schema, "e", 2, 1.5f, b, eleven.plusMinutes(10)))))
        .addDeletes(
            w.equality(spec, two, List.of(List.of("d", 2, 1.5f, b), List.of("e", 2, 1.5f, b))))
        .commit();

    // 4, in the first: b deleted; not c, whose `w` the delete does not name.
    t.newRowDelta()
        .addDeletes(
            w.equality(spec, one, List.of(List.of("b", 1, 0.5f, a), List.of("c", 1, 2.5f, a))))
        .commit();
    return t;
  }

  /**
   * An unpartitioned table keyed by `n`, an `int` promoted to `long` after its first commit.
   * A delete written after the promotion (a `long` key) deletes a row of the file written
   * before it (an `int` column); one from a writer that still holds the schema from before the
   * promotion, as a job started before it does (an `int` key), deletes a row of a file written
   * after it (a `long` column).
   */
  static Table promoted(HadoopTables tables, String dir) throws IOException {
    Schema before =
        new Schema(
            Types.NestedField.required(1, "n", Types.IntegerType.get()),
            Types.NestedField.optional(2, "v", Types.StringType.get()));
    Table t = tables.create(before, PartitionSpec.unpartitioned(), V2, dir + "/promoted");
    PartitionSpec spec = t.spec();
    Writer old = new Writer(t, "n");

    // 1, as `int`: 1, 2 and 3.
    t.newAppend()
        .appendFile(
            old.data(
                spec,
                null,
                List.of(row(before, 1, "a"), row(before, 2, "b"), row(before, 3, "c"))))
        .commit();

    t.updateSchema().updateColumn("n", Types.LongType.get()).commit();
    t.refresh();
    Schema after = t.schema();
    Writer w = new Writer(t, "n");

    // 2, as `long`: 4, 6 and one past an `int`'s range written; 1 deleted, by a `long` key.
    t.newRowDelta()
        .addRows(
            w.data(
                spec,
                null,
                List.of(
                    row(after, 4L, "d"), row(after, 5_000_000_000L, "e"), row(after, 6L, "f"))))
        .addDeletes(w.equality(spec, null, List.of(1L)))
        .commit();

    // 3, from the writer that holds the schema from before the promotion: 2 upserted, and 4,
    // in the file written as `long`, deleted, by `int` keys.
    t.newRowDelta()
        .addRows(old.data(spec, null, List.of(row(before, 2, "g"))))
        .addDeletes(old.equality(spec, null, List.of(2, 4)))
        .commit();
    return t;
  }

  /** A value as JSON: a `timestamptz` as an ISO instant (`2026-01-01T00:00:00Z`). */
  static String json(Object v) {
    if (v instanceof CharSequence) {
      StringBuilder s = new StringBuilder("\"");
      for (char c : v.toString().toCharArray()) {
        if (c == '"' || c == '\\') {
          s.append('\\').append(c);
        } else if (c < 0x20) {
          s.append(String.format("\\u%04x", (int) c));
        } else {
          s.append(c);
        }
      }
      return s.append('"').toString();
    }
    if (v instanceof OffsetDateTime) {
      return "\"" + DateTimeFormatter.ISO_INSTANT.format(((OffsetDateTime) v).toInstant()) + "\"";
    }
    return String.valueOf(v);
  }

  /** The partition of each data file a scan of the table plans, as JSON: sorted, distinct. */
  static String partitions(Table t) throws IOException {
    TreeSet<String> out = new TreeSet<>();
    try (CloseableIterable<FileScanTask> tasks = t.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        out.add(json(task.spec().partitionToPath(task.file().partition())));
      }
    }
    return "[" + String.join(", ", out) + "]\n";
  }

  /** A table's live rows as JSON, in the order Iceberg's reader gives them. */
  static String rows(Table t) throws IOException {
    List<String> out = new ArrayList<>();
    List<Types.NestedField> fields = t.schema().columns();
    try (CloseableIterable<Record> it = IcebergGenerics.read(t).build()) {
      for (Record r : it) {
        StringBuilder s = new StringBuilder("{");
        for (int i = 0; i < fields.size(); i++) {
          Object v = r.getField(fields.get(i).name());
          s.append(i == 0 ? "" : ", ").append('"').append(fields.get(i).name()).append("\": ");
          s.append(json(v));
        }
        out.add(s.append('}').toString());
      }
    }
    return "[\n  " + String.join(",\n  ", out) + "\n]\n";
  }

  public static void main(String[] args) throws IOException {
    boolean mode = args.length > 0 && List.of("read", "partitions").contains(args[0]);
    if (args.length == 0 || (mode && args.length < 2)) {
      System.err.println("usage: EqualityTables <dir> [codec] | read <table> | partitions <table>");
      System.exit(2);
    }
    if (args[0].equals("read")) {
      System.out.print(rows(new HadoopTables(new Configuration()).load(args[1])));
      return;
    }
    if (args[0].equals("partitions")) {
      System.out.print(partitions(new HadoopTables(new Configuration()).load(args[1])));
      return;
    }
    String dir = Paths.get(args[0]).toAbsolutePath().toString();
    if (args.length > 1) {
      V2 = Map.of("format-version", "2", "write.parquet.compression-codec", args[1]);
      V3 = Map.of("format-version", "3", "write.parquet.compression-codec", args[1]);
    }
    HadoopTables tables = new HadoopTables(new Configuration());
    for (Table t :
        List.of(
            upsert(tables, dir),
            regions(tables, dir),
            keys(tables, dir),
            zones(tables, dir),
            readings(tables, dir),
            promoted(tables, dir))) {
      String name = Paths.get(t.location()).getFileName().toString();
      Path out = Paths.get(dir, name + ".rows.json");
      Files.write(out, rows(t).getBytes(StandardCharsets.UTF_8));
      System.out.println(name + ": " + out);
    }
  }
}
