//! Engine unit tests: inference, coercion, transforms, path selection, spec
//! parse/validate, and the MAR arithmetic.

use arrow_array::{
    Array, BooleanArray, Date32Array, Float32Array, Float64Array, Int32Array, Int64Array,
    StringArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, TimeUnit};
use serde_json::json;

use crate::*;

fn col_type(cols: &[ColumnSpec], name: &str) -> ColumnType {
    cols.iter().find(|c| c.name == name).unwrap().ty
}

#[test]
fn infer_detects_scalar_and_temporal_types() {
    let recs = [
        json!({"b": true, "i": 1, "f": 1.5, "s": "hi", "d": "2026-07-13", "t": "2026-07-13T09:00:00Z"}),
        json!({"b": false, "i": 2, "f": 2, "s": "yo", "d": "2026-07-14", "t": "2026-07-14T09:00:00Z"}),
    ];
    let cols = infer_columns(recs.iter(), true);
    assert_eq!(col_type(&cols, "b"), ColumnType::Bool);
    assert_eq!(col_type(&cols, "i"), ColumnType::Int64);
    // an int + a float in the same field widen to float
    assert_eq!(col_type(&cols, "f"), ColumnType::Float64);
    assert_eq!(col_type(&cols, "s"), ColumnType::String);
    assert_eq!(col_type(&cols, "d"), ColumnType::Date);
    assert_eq!(col_type(&cols, "t"), ColumnType::Timestamp);
}

#[test]
fn infer_flattens_nested_and_json_encodes_arrays() {
    let recs = [json!({"user": {"name": "Ada"}, "tags": ["a", "b"]})];
    let cols = infer_columns(recs.iter(), true);
    assert_eq!(col_type(&cols, "user.name"), ColumnType::String);
    assert_eq!(col_type(&cols, "tags"), ColumnType::Json);
    // without flatten, the nested object is a single json column
    let cols2 = infer_columns(recs.iter(), false);
    assert_eq!(col_type(&cols2, "user"), ColumnType::Json);
}

#[test]
fn infer_widens_mixed_scalars_to_string() {
    let recs = [json!({"x": 1}), json!({"x": "text"})];
    let cols = infer_columns(recs.iter(), true);
    assert_eq!(col_type(&cols, "x"), ColumnType::String);
}

#[test]
fn shaper_builds_typed_batch() {
    let cols = vec![
        ColumnSpec {
            name: "id".into(),
            from: None,
            ty: ColumnType::Int64,
            transform: None,
            required: true,
            default: None,
        },
        ColumnSpec {
            name: "amt".into(),
            from: None,
            ty: ColumnType::Float64,
            transform: None,
            required: false,
            default: None,
        },
        ColumnSpec {
            name: "on".into(),
            from: None,
            ty: ColumnType::Bool,
            transform: None,
            required: false,
            default: None,
        },
        ColumnSpec {
            name: "d".into(),
            from: None,
            ty: ColumnType::Date,
            transform: None,
            required: false,
            default: None,
        },
        ColumnSpec {
            name: "t".into(),
            from: None,
            ty: ColumnType::Timestamp,
            transform: None,
            required: false,
            default: None,
        },
        ColumnSpec {
            name: "s".into(),
            from: None,
            ty: ColumnType::String,
            transform: None,
            required: false,
            default: None,
        },
    ];
    let mut sh = Shaper::new(cols, false).unwrap();
    sh.push(&json!({"id": 7, "amt": 1.25, "on": true, "d": "1970-01-02", "t": "1970-01-01T00:00:01Z", "s": "hi"})).unwrap();
    // amt from an integer coerces to float; missing optional → null
    sh.push(&json!({"id": 8, "amt": 3, "on": false})).unwrap();
    let batch = sh.flush().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 2);

    let id = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(id.value(0), 7);
    let amt = batch
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(amt.value(0), 1.25);
    assert_eq!(amt.value(1), 3.0);
    let on = batch
        .column(2)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap();
    assert!(on.value(0));
    let d = batch
        .column(3)
        .as_any()
        .downcast_ref::<Date32Array>()
        .unwrap();
    assert_eq!(d.value(0), 1); // 1970-01-02 == 1 day since epoch
    let t = batch
        .column(4)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(t.value(0), 1_000_000); // 1s in micros
    let s = batch
        .column(5)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(s.value(0), "hi");
    assert!(s.is_null(1)); // missing optional string → null
}

#[test]
fn a_binary_column_lands_base64_as_bytes_and_keeps_null_apart_from_empty() {
    use arrow_array::BinaryArray;
    let col = |name: &str, required: bool| ColumnSpec {
        name: name.into(),
        from: None,
        ty: ColumnType::Binary,
        transform: None,
        required,
        default: None,
    };
    let mut sh = Shaper::new(vec![col("k", false), col("v", true)], false).unwrap();
    // Every byte value, invalid UTF-8 and a zero byte included, as base64.
    let all: Vec<u8> = (0..=255u8).collect();
    use base64::Engine as _;
    let b64 = base64::engine::general_purpose::STANDARD.encode(&all);
    for rec in [
        json!({"k": "AAEC/w==", "v": b64}),
        json!({"k": null, "v": ""}),
        json!({"v": "aGk="}),
    ] {
        assert_eq!(sh.push(&rec).unwrap(), PushOutcome::Appended, "{rec}");
    }
    // A required binary that is not base64, or not a string, rejects the row.
    for bad in [
        json!({"v": "not base64!"}),
        json!({"v": 7}),
        json!({"v": [1]}),
    ] {
        assert!(
            matches!(sh.push(&bad).unwrap(), PushOutcome::Rejected(ref why) if why.contains("binary")),
            "{bad}"
        );
    }
    let batch = sh.flush().unwrap().unwrap();
    assert_eq!(
        batch.schema().field(0).data_type(),
        &arrow_schema::DataType::Binary
    );
    let k = batch
        .column(0)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    let v = batch
        .column(1)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    assert_eq!(k.value(0), &[0, 1, 2, 255]);
    assert!(k.is_null(1) && k.is_null(2));
    assert_eq!(v.value(0), all.as_slice());
    // An empty string is zero bytes, not null.
    assert!(!v.is_null(1));
    assert_eq!(v.value(1), b"");
    assert_eq!(v.value(2), b"hi");
}

#[test]
fn a_binary_column_is_not_a_partition_or_a_merge_key() {
    let spec = |extra: &str| {
        DatasetSpec::decode(&format!(
            "dataset: d\nschema: strict\ncolumns:\n  - {{name: id, type: int64}}\n  - {{name: b, type: binary}}\n\
             output: {{format: iceberg, path: t{extra}}}\n"
        ))
        .unwrap()
    };
    assert!(spec("").validate().is_ok());
    let why = spec(", partition_by: [b]")
        .validate()
        .unwrap_err()
        .to_string();
    assert!(why.contains("`b` is `binary`"), "{why}");
    let why = spec(", merge_on: [b]").validate().unwrap_err().to_string();
    assert!(why.contains("`b` is `binary`"), "{why}");
}

#[test]
fn a_raw_kafka_spec_has_the_records_schema_and_refuses_what_a_copy_is_not() {
    let raw = |kafka: &str, rest: &str| {
        DatasetSpec::decode(&format!(
            "dataset: d\nsource: {{ kafka: {{ brokers: [b:9092], topic: t, format: raw{kafka} }} }}\n\
             output: {{ format: iceberg, path: t{rest} }}\n"
        ))
        .unwrap()
    };
    let spec = raw("", "");
    spec.validate().unwrap();
    let cols: Vec<(&str, ColumnType, bool)> = spec
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.ty, c.required))
        .collect();
    assert_eq!(
        cols,
        [
            ("partition", ColumnType::Int64, true),
            ("offset", ColumnType::Int64, true),
            ("timestamp_ms", ColumnType::Int64, true),
            ("key", ColumnType::Binary, false),
            ("value", ColumnType::Binary, false),
            ("headers", ColumnType::Json, true),
        ]
    );
    assert_eq!(spec.schema, SchemaMode::Strict);
    assert_eq!(spec.output.partition_by, ["partition"]);
    // Written out and read again, it is the same spec.
    let again = DatasetSpec::decode(&spec.to_yaml().unwrap()).unwrap();
    again.validate().unwrap();
    assert_eq!(again.columns, spec.columns);
    // Partitioned otherwise, where the spec says so.
    assert_eq!(
        raw("", ", partition_by: [\"bucket(4, partition)\"]")
            .output
            .partition_by,
        ["bucket(4, partition)"]
    );
    // What a copy is not.
    let refused = |s: DatasetSpec, says: &str| {
        let why = s.validate().unwrap_err().to_string();
        assert!(why.contains(says), "{says}: {why}");
    };
    refused(raw(", metadata: { offset: o }", ""), "leave `metadata` out");
    refused(
        raw("", ", merge_on: [offset]"),
        "`output.merge_on` does not apply",
    );
    let mut declared = raw("", "");
    declared.columns.truncate(2);
    refused(declared, "fixed schema");
    let mut infer = raw("", "");
    infer.schema = SchemaMode::Infer;
    refused(infer, "fixed schema");
    // A `schema` the spec gives is kept and checked, not overwritten: `infer` is refused,
    // `strict` is what the format is anyway.
    let given = |schema: &str| {
        DatasetSpec::decode(&format!(
            "dataset: d\nschema: {schema}\nsource: {{ kafka: {{ brokers: [b:9092], topic: t, format: raw }} }}\n\
             output: {{ format: iceberg, path: t }}\n"
        ))
        .unwrap()
    };
    refused(given("infer"), "fixed schema");
    given("strict").validate().unwrap();
    let json_given = DatasetSpec::decode(
        r#"{"dataset": "d", "schema": "infer", "source": {"kafka": {"brokers": ["b:9092"], "topic": "t", "format": "raw"}}, "output": {"format": "iceberg", "path": "t"}}"#,
    )
    .unwrap();
    refused(json_given, "fixed schema");
    // The default format is unchanged: no columns are added.
    let json = DatasetSpec::decode(
        "dataset: d\nsource: { kafka: { brokers: [b:9092], topic: t } }\noutput: { format: iceberg, path: t }\n",
    )
    .unwrap();
    assert!(json.columns.is_empty() && json.output.partition_by.is_empty());
    let kafka = serde_yaml::to_string(json.source.kafka.as_ref().unwrap()).unwrap();
    assert!(!kafka.contains("format"), "{kafka}");
}

#[test]
fn a_registered_kafka_format_needs_a_registry_and_no_other_format_takes_one() {
    let spec = |kafka: &str| {
        DatasetSpec::decode(&format!(
            "dataset: d\nsource: {{ kafka: {{ brokers: [b:9092], topic: t{kafka} }} }}\n\
             output: {{ format: iceberg, path: t }}\n"
        ))
    };
    let ok = |kafka: &str| {
        let s = spec(kafka).unwrap();
        s.validate().unwrap();
        s
    };
    let refused = |kafka: &str, says: &str| {
        let why = match spec(kafka) {
            Ok(s) => s.validate().unwrap_err().to_string(),
            Err(e) => e.to_string(),
        };
        assert!(why.contains(says), "{kafka}: {says}: {why}");
    };
    // Each format with its registry; the schema stays inferred, the registry typing it.
    let avro = ok(", format: avro, registry: { url: \"https://sr.example:8081\" }");
    let k = avro.source.kafka.as_ref().unwrap();
    assert_eq!(k.format, KafkaFormat::Avro);
    assert_eq!(avro.schema, SchemaMode::Infer);
    assert!(avro.columns.is_empty());
    let r = k.registry.as_ref().unwrap();
    assert_eq!(r.host_port(), Some(("sr.example".to_string(), 8081)));
    assert!(!r.authenticates());
    let js = ok(", format: json-schema, registry: { url: \"http://sr/base\" }");
    let k = js.source.kafka.as_ref().unwrap();
    assert_eq!(k.format, KafkaFormat::JsonSchema);
    assert_eq!(
        k.registry.as_ref().unwrap().host_port(),
        Some(("sr".to_string(), 80))
    );
    // Written out and read again, it is the same spec.
    let again = DatasetSpec::decode(&js.to_yaml().unwrap()).unwrap();
    assert_eq!(again.source.kafka, js.source.kafka);
    assert!(js.to_yaml().unwrap().contains("json-schema"));
    let pb = ok(", format: protobuf, registry: { url: \"https://sr\" }");
    assert_eq!(
        pb.source.kafka.as_ref().unwrap().format,
        KafkaFormat::Protobuf
    );
    assert!(KafkaFormat::Protobuf.is_registered());
    let again = DatasetSpec::decode(&pb.to_yaml().unwrap()).unwrap();
    assert_eq!(again.source.kafka, pb.source.kafka);
    assert_eq!(
        ok(", format: avro, registry: { url: \"https://[::1]:8081/\" }")
            .source
            .kafka
            .unwrap()
            .registry
            .unwrap()
            .host_port(),
        Some(("::1".to_string(), 8081))
    );
    // Credentials, named by the variables that hold them.
    let basic = ok(
        ", format: avro, registry: { url: \"https://sr\", username: key, \
                    password_env: SR_SECRET }",
    );
    assert!(basic
        .source
        .kafka
        .as_ref()
        .unwrap()
        .registry
        .as_ref()
        .unwrap()
        .authenticates());
    assert_eq!(
        basic.source.credential_fields(),
        [(
            "source.kafka.registry.password_env".to_string(),
            "SR_SECRET".to_string()
        )]
    );
    let bearer = ok(", format: avro, registry: { url: \"https://sr\", bearer_env: SR_TOKEN }");
    assert_eq!(bearer.source.credential_env(), ["SR_TOKEN"]);
    let from_env = ok(
        ", format: avro, registry: { url: \"https://sr\", username_env: SR_USER, \
                       password_env: SR_PASS }",
    );
    assert_eq!(from_env.source.credential_env(), ["SR_PASS", "SR_USER"]);

    // A registered format needs its registry, and only a registered format takes one.
    refused(", format: avro", "add `source.kafka.registry");
    refused(
        ", format: json-schema",
        "`source.kafka.format: json-schema`",
    );
    refused(", format: protobuf", "`source.kafka.format: protobuf`");
    refused(
        ", registry: { url: \"https://sr\" }",
        "a `format: json` record carries none",
    );
    refused(
        ", format: raw, registry: { url: \"https://sr\" }",
        "a `format: raw` record carries none",
    );
    // A registry's URL and credentials, each well formed.
    let r = |registry: &str, says: &str| {
        refused(&format!(", format: avro, registry: {registry}"), says)
    };
    r("{ url: \"sr:8081\" }", "an `https://` (or `http://`) URL");
    r("{ url: \"ftp://sr\" }", "an `https://` (or `http://`) URL");
    r("{ url: \"https://\" }", "names no host");
    r("{ url: \"https:///path\" }", "names no host");
    r("{ url: \"https://u:p@sr\" }", "carries a user");
    r("{ url: \"https://sr?x=1\" }", "a query or a fragment");
    r("{ url: \"https://sr#top\" }", "a query or a fragment");
    r("{ url: \"https://sr:http\" }", "no host and port");
    r("{ url: \"https://[::1\" }", "no host and port");
    r("{ url: \"https://:8081\" }", "no host and port");
    r("{ url: \"https://[]:8081\" }", "no host and port");
    // One `:`, before the port.
    r(
        "{ url: \"https://a:b:8081\" }",
        "a character a host does not",
    );
    r(
        "{ url: \"https://[::1]:80:81\" }",
        "a character a host does not",
    );
    // Brackets hold an IPv6 address, as every parser reads one.
    for host in ["[abcd]", "[::1%25eth0]", "[1.2.3.4]", "[::g]"] {
        r(
            &format!("{{ url: \"https://{host}:8081\" }}"),
            "is no IPv6 address",
        );
    }
    // A host that reads as a number is four decimal numbers, as every parser reads them.
    for host in [
        "2130706433",
        "0x7f.1",
        "127.1",
        "0x7F000001",
        "010.0.0.1",
        "a.0x",
    ] {
        r(
            &format!("{{ url: \"https://{host}:8081\" }}"),
            "reads as a number",
        );
    }
    for url in [
        "https://127.0.0.1:8081",
        "https://10.1.2.3",
        "https://sr-1.example:8081",
        "https://1sr.example",
        "https://0xsr.example",
        "https://[::1]:8081",
        "https://[2001:db8::7]",
        "https://[::ffff:10.0.0.1]:8081",
    ] {
        ok(&format!(", format: avro, registry: {{ url: \"{url}\" }}"));
    }
    // Keys framed too: the key `metadata.key` adds.
    refused(
        ", format: avro, registry: { url: \"https://sr\", keys: true }",
        "decodes the key `metadata.key` adds",
    );
    let keyed = ok(
        ", format: avro, registry: { url: \"https://sr\", keys: true }, \
         metadata: { key: kafka_key }",
    );
    assert!(keyed.source.kafka.unwrap().registry.unwrap().keys);
    // How much a record may decode to: 64 values a byte unless it says, from 1 to 4,096, for
    // an Avro or Protobuf record (a JSON Schema one is the JSON it is).
    let wide = ok(", format: protobuf, registry: { url: \"https://sr\", values_per_byte: 256 }");
    let wide = wide.source.kafka.unwrap().registry.unwrap();
    assert_eq!(wide.values_per_byte(), 256);
    assert_eq!(KafkaRegistry::default().values_per_byte(), 64);
    ok(", format: avro, registry: { url: \"https://sr\", values_per_byte: 4096 }");
    for n in [0, 4097] {
        r(
            &format!("{{ url: \"https://sr\", values_per_byte: {n} }}"),
            &format!("values_per_byte is {n}: from 1 to 4096"),
        );
    }
    refused(
        ", format: json-schema, registry: { url: \"https://sr\", values_per_byte: 128 }",
        "a `json-schema` record is the JSON it is",
    );
    // One reading of the host: a URL parser takes `\` for `/`, so `sr` would be reached
    // where the hosts a run may reach were judged on `sr\evil`.
    r(
        "{ url: \"https://sr\\\\evil:8081\" }",
        "a character a host does not",
    );
    r(
        "{ url: \"https://sr evil\" }",
        "a character a host does not",
    );
    r(
        "{ url: \"https://sr%2eevil\" }",
        "a character a host does not",
    );
    r("{ url: \"https://[::1%25lo]:8081\" }", "is no IPv6 address");
    r(
        "{ url: \"https://sr\", username: a, username_env: B, password_env: C }",
        "one or the other",
    );
    r("{ url: \"https://sr\", username: a }", "no `password_env`");
    r(
        "{ url: \"https://sr\", password_env: P }",
        "needs a `username`",
    );
    r(
        "{ url: \"https://sr\", bearer_env: T, username: a, password_env: P }",
        "a bearer token and basic auth",
    );
    r(
        "{ url: \"https://sr\", bearer_env: \"\" }",
        "names no variable",
    );
    r("{ url: \"https://sr\", token: x }", "unknown field");
    refused(", format: thrift", "unknown variant");
}

#[test]
fn required_missing_is_rejected_lenient_and_errors_strict() {
    let cols = vec![ColumnSpec {
        name: "id".into(),
        from: None,
        ty: ColumnType::Int64,
        transform: None,
        required: true,
        default: None,
    }];
    // lenient: a required-missing row is a soft reject, not an error
    let mut lenient = Shaper::new(cols.clone(), false).unwrap();
    assert_eq!(
        lenient.push(&json!({"id": 1})).unwrap(),
        PushOutcome::Appended
    );
    assert!(matches!(
        lenient.push(&json!({"nope": 1})).unwrap(),
        PushOutcome::Rejected(_)
    ));
    assert_eq!(lenient.pending(), 1); // only the good row was appended

    // strict: it is a hard error
    let mut strict = Shaper::new(cols, true).unwrap();
    assert!(strict.push(&json!({"nope": 1})).is_err());
}

#[test]
fn bad_optional_value_becomes_null_not_reject() {
    let cols = vec![ColumnSpec {
        name: "n".into(),
        from: None,
        ty: ColumnType::Int64,
        transform: None,
        required: false,
        default: None,
    }];
    let mut sh = Shaper::new(cols, false).unwrap();
    // "abc" is not an int64; optional → null, row still appended
    assert_eq!(
        sh.push(&json!({"n": "abc"})).unwrap(),
        PushOutcome::Appended
    );
    let batch = sh.flush().unwrap().unwrap();
    let n = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert!(n.is_null(0));
}

#[test]
fn transforms_apply_before_coercion() {
    assert_eq!(Transform::Uppercase.apply(json!("hi")), json!("HI"));
    assert_eq!(Transform::Trim.apply(json!("  x ")), json!("x"));
    assert_eq!(Transform::DollarsToCents.apply(json!(12.5)), json!(1250));
    assert_eq!(
        Transform::JsonEncode.apply(json!({"a": 1})),
        json!("{\"a\":1}")
    );
    assert_eq!(Transform::EmptyToNull.apply(json!("")), json!(null));
    assert_eq!(Transform::Abs.apply(json!(-3)), json!(3));
}

#[test]
fn path_selection_handles_dotted_arrays_and_dollar() {
    let r = json!({"a": {"b": [10, 20]}});
    assert_eq!(select(&r, "a.b.1"), Some(&json!(20)));
    assert_eq!(select(&r, "$.a.b.0"), Some(&json!(10)));
    assert_eq!(select(&r, "a.missing"), None);
    assert_eq!(select(&r, "$"), Some(&r)); // whole record
}

#[test]
fn spec_parses_yaml_and_json_and_validates() {
    let yaml = r#"
dataset: t
output: { format: parquet, path: out.parquet }
columns:
  - { name: id, type: int64, required: true }
"#;
    let s = DatasetSpec::parse(yaml).unwrap();
    assert_eq!(s.dataset, "t");
    assert_eq!(s.output.format, OutputFormat::Parquet);

    let jsonspec = r#"{"dataset":"t","output":{"format":"iceberg","path":"tbl"},"columns":[{"name":"id","type":"long"}]}"#;
    // NB: "long" is not a ColumnType alias; int64 is. Use a valid one:
    let _ = jsonspec;
    let jsonspec = r#"{"dataset":"t","output":{"format":"iceberg","path":"tbl"}}"#;
    let s2 = DatasetSpec::parse(jsonspec).unwrap();
    assert_eq!(s2.output.format, OutputFormat::Iceberg);
}

#[test]
fn spec_validation_rejects_bad_specs() {
    // duplicate column names
    let dup = DatasetSpec::parse(
        r#"{"dataset":"t","output":{"format":"parquet","path":"o"},"columns":[{"name":"a","type":"int64"},{"name":"a","type":"string"}]}"#,
    );
    assert!(dup.is_err());
    // strict mode with no columns
    let strict = DatasetSpec::parse(
        r#"{"dataset":"t","schema":"strict","output":{"format":"parquet","path":"o"}}"#,
    );
    assert!(strict.is_err());
    // partition by an undeclared column is rejected in STRICT mode (the schema is fixed)…
    let part_strict = DatasetSpec::parse(
        r#"{"dataset":"t","schema":"strict","output":{"format":"iceberg","path":"o","partition_by":["x"]},"columns":[{"name":"a","type":"int64"}]}"#,
    );
    assert!(part_strict.is_err());
    // …but in infer mode `columns` is only a partial pin-list, so a partition column need
    // not be declared — the sink resolves it against the inferred schema. Validation passes.
    let part_infer = DatasetSpec::parse(
        r#"{"dataset":"t","output":{"format":"iceberg","path":"o","partition_by":["x"]},"columns":[{"name":"a","type":"int64"}]}"#,
    );
    assert!(part_infer.is_ok());
}

#[test]
fn a_catalog_output_is_an_iceberg_table_with_no_path() {
    let ok = DatasetSpec::parse(
        r#"{"dataset":"t","output":{"format":"iceberg","catalog":{"uri":"http://c:8181","table":"lake.t"}}}"#,
    )
    .unwrap();
    assert_eq!(ok.output.catalog.as_ref().unwrap().table, "lake.t");
    assert!(ok.output.path.is_empty());
    let err = |json: &str| DatasetSpec::parse(json).unwrap_err().to_string();
    // A path beside a catalog names the table twice.
    assert!(err(r#"{"dataset":"t","output":{"format":"iceberg","path":"o","catalog":{"uri":"http://c","table":"a.t"}}}"#)
        .contains("drop the path"));
    // A catalog holds Iceberg tables.
    assert!(err(r#"{"dataset":"t","output":{"format":"parquet","catalog":{"uri":"http://c","table":"a.t"}}}"#)
        .contains("only to Iceberg"));
    // Both halves are needed, and an empty one is refused.
    assert!(DatasetSpec::parse(
        r#"{"dataset":"t","output":{"format":"iceberg","catalog":{"uri":"http://c"}}}"#
    )
    .is_err());
    assert!(err(
        r#"{"dataset":"t","output":{"format":"iceberg","catalog":{"uri":" ","table":"a.t"}}}"#
    )
    .contains("both a `uri` and a `table`"));
    // Without a catalog, the path is required.
    assert!(err(r#"{"dataset":"t","output":{"format":"parquet"}}"#)
        .contains("`output.path` is required"));
}

#[test]
fn effective_columns_merges_declared_then_inferred() {
    let spec = DatasetSpec::parse(
        r#"{"dataset":"t","output":{"format":"parquet","path":"o"},"columns":[{"name":"id","type":"int64"}]}"#,
    )
    .unwrap();
    let inferred = infer_columns([json!({"id": 1, "extra": "e"})].iter(), true);
    let eff = effective_columns(&spec, &inferred);
    // declared `id` stays first (and keeps its declared type), `extra` is appended
    assert_eq!(eff[0].name, "id");
    assert!(eff.iter().any(|c| c.name == "extra"));
    // `id` is not duplicated
    assert_eq!(eff.iter().filter(|c| c.name == "id").count(), 1);
}

#[test]
fn infer_date_requires_a_real_calendar_date() {
    assert!(looks_like_date("2026-02-28"));
    assert!(!looks_like_date("2026-02-30")); // shape-valid but not a real date
    assert!(!looks_like_date("2026-13-01"));
    assert!(!looks_like_date("not-a-date"));
}

#[test]
fn abs_transform_stays_total_on_i64_min() {
    // `i64::MIN.abs()` panics; the transform must not.
    let out = Transform::Abs.apply(json!(i64::MIN));
    assert!(out.is_number());
}

#[test]
fn int64_rejects_out_of_range_float_instead_of_saturating() {
    let cols = vec![ColumnSpec {
        name: "n".into(),
        from: None,
        ty: ColumnType::Int64,
        transform: None,
        required: false,
        default: None,
    }];
    let mut sh = Shaper::new(cols, false).unwrap();
    // 1e30 is a finite whole-number float far past i64::MAX — must become null, not
    // saturate to i64::MAX.
    assert_eq!(sh.push(&json!({"n": 1e30})).unwrap(), PushOutcome::Appended);
    let batch = sh.flush().unwrap().unwrap();
    let n = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert!(n.is_null(0));
}

#[test]
fn the_narrower_types_read_as_their_wider_ones_and_are_written_as_themselves() {
    let col = |name: &str, ty| ColumnSpec {
        name: name.into(),
        from: None,
        ty,
        transform: None,
        required: false,
        default: None,
    };
    let cols = vec![
        col("n", ColumnType::Int32),
        col("f", ColumnType::Float32),
        col("at", ColumnType::TimestampTz),
    ];
    let mut sh = Shaper::new(cols.clone(), true).unwrap();
    for r in [
        json!({"n": i32::MAX, "f": 1.5, "at": "2026-01-02T03:04:05+02:00"}),
        // A string, a whole float and epoch-ms read as they do for the wider types.
        json!({"n": "-7", "f": "0.1", "at": 1_700_000_000_000i64}),
        json!({"n": 3.0, "f": 2, "at": "2026-01-02T01:04:05"}),
        json!({}),
    ] {
        assert_eq!(sh.push(&r).unwrap(), PushOutcome::Appended, "{r}");
    }
    let batch = sh.flush().unwrap().unwrap();
    let types: Vec<_> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.data_type().clone())
        .collect();
    assert_eq!(
        types,
        [
            DataType::Int32,
            DataType::Float32,
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        ]
    );
    let n = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(
        n.iter().collect::<Vec<_>>(),
        [Some(i32::MAX), Some(-7), Some(3), None]
    );
    let f = batch
        .column(1)
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap();
    // Rounded to the nearest `float` as it is written.
    assert_eq!(
        f.iter().collect::<Vec<_>>(),
        [Some(1.5), Some(0.1f32), Some(2.0), None]
    );
    let at = batch
        .column(2)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    // The offset is applied; a value with none is UTC.
    assert_eq!(
        at.iter().collect::<Vec<_>>(),
        [
            Some(1_767_315_845_000_000),
            Some(1_700_000_000_000_000),
            Some(1_767_315_845_000_000),
            None
        ]
    );

    // A value past the narrower range is a bad value, named in the column's type.
    let mut strict = Shaper::new(cols, true).unwrap();
    for (r, why) in [
        (
            json!({"n": 2_147_483_648i64}),
            "number 2147483648 out of int32 range",
        ),
        (
            json!({"n": -2_147_483_649i64}),
            "number -2147483649 out of int32 range",
        ),
        (
            json!({"n": "2147483648"}),
            "number 2147483648 out of int32 range",
        ),
        (json!({"n": 1e30}), "out of int32 range"),
        (json!({"n": u64::MAX}), "out of int32 range"),
        (json!({"n": 1.5}), "non-integer number 1.5 for int32"),
        (json!({"n": "x"}), "string \"x\" is not an int32"),
        (json!({"n": true}), "expected int32, got bool"),
        (
            json!({"f": 1e39}),
            "number 1000000000000000000000000000000000000000 out of float32 range",
        ),
        (json!({"f": "-1e39"}), "out of float32 range"),
        (json!({"f": "x"}), "string \"x\" is not a float32"),
        (json!({"at": true}), "expected timestamptz, got bool"),
        // A Protobuf `Timestamp` with no instant to name, as the decoder gives it.
        (
            json!({"at": {"seconds": 1, "nanos": -1}}),
            "expected timestamptz, got object",
        ),
        (
            json!({"at": 1.5}),
            "timestamptz number not an integer epoch-ms",
        ),
    ] {
        let e = strict.push(&r).unwrap_err().to_string();
        assert!(e.contains(why), "{r}: {e}");
    }
    // The largest `float` is in range; a number that rounds to it is too.
    for f in [
        f32::MAX as f64,
        -(f32::MAX as f64),
        f32::MAX as f64 * (1.0 + 1e-9),
    ] {
        assert_eq!(
            strict.push(&json!({"f": f})).unwrap(),
            PushOutcome::Appended
        );
    }
}

#[test]
fn every_type_is_named_in_a_spec_as_it_prints() {
    // A type added to the enum stops this compiling until it is named here: then add it to
    // `ColumnType::ALL`, which the check after this holds to every variant.
    for ty in ColumnType::ALL {
        match ty {
            ColumnType::Bool
            | ColumnType::Int64
            | ColumnType::Float64
            | ColumnType::String
            | ColumnType::Date
            | ColumnType::Timestamp
            | ColumnType::Json
            | ColumnType::Binary
            | ColumnType::Int32
            | ColumnType::Float32
            | ColumnType::TimestampTz => {}
        }
    }
    // `ColumnType::ALL` is every variant: serde's derive names each one it reads in its error
    // for a name it does not, so a variant added to the enum and not to `ALL` fails here (and
    // an error worded otherwise fails with its words, never passes).
    let unknown = serde_json::from_value::<ColumnType>(json!("no-such-type"))
        .unwrap_err()
        .to_string();
    let read: std::collections::BTreeSet<&str> = unknown
        .split_once("expected one of ")
        .unwrap_or_else(|| panic!("{unknown}"))
        .1
        .split(", ")
        .map(|n| n.trim_matches(|c: char| c == '`' || c.is_whitespace()))
        .collect();
    let names: std::collections::BTreeSet<&str> =
        ColumnType::ALL.iter().map(|t| t.as_str()).collect();
    assert_eq!(names.len(), ColumnType::ALL.len(), "each type once");
    assert_eq!(read, names, "{unknown}");
    for ty in ColumnType::ALL {
        assert_eq!(serde_json::to_value(ty).unwrap(), json!(ty.as_str()));
        assert_eq!(
            serde_json::from_value::<ColumnType>(json!(ty.as_str())).unwrap(),
            ty
        );
    }
    let spec = DatasetSpec::decode(
        "dataset: d\nschema: strict\ncolumns:\n  - {name: n, type: int32}\n  - {name: f, type: float32}\n  - {name: at, type: timestamptz}\n\
         output: {format: iceberg, path: t, partition_by: [n, \"day(at)\"], merge_on: [n, at]}\n",
    )
    .unwrap();
    spec.validate().unwrap();
    assert_eq!(
        spec.columns.iter().map(|c| c.ty).collect::<Vec<_>>(),
        [
            ColumnType::Int32,
            ColumnType::Float32,
            ColumnType::TimestampTz
        ]
    );
}

#[test]
fn mar_estimate_is_honest_both_ways() {
    // 50M rows @ $600/M with a $2 self-host bill → big saving
    let big = estimate_mar(MarInputs {
        rows: 50_000_000,
        vendor_per_million: 600.0,
        self_host_cost: 2.0,
    });
    assert_eq!(big.vendor_cost, 30_000.0);
    assert!(big.saved > 29_000.0);
    // a tiny job that doesn't amortize goes negative
    let tiny = estimate_mar(MarInputs {
        rows: 10,
        vendor_per_million: 600.0,
        self_host_cost: 0.02,
    });
    assert!(tiny.saved < 0.0);
}

// ---------------------------------------------------------------------------
// Schema drift
// ---------------------------------------------------------------------------

/// A two-column spec over `{"id": int, "amount": float}` — the shape everything below
/// drifts away from. `schema: infer` with an empty inferred list means "these columns,
/// lenient policy": the forgiving default, and the one where a loss is silent.
fn drift_spec(policy: DriftPolicy) -> DatasetSpec {
    DatasetSpec {
        dataset: "t".into(),
        filter: None,
        changes: None,
        source: Default::default(),
        output: OutputSpec {
            format: OutputFormat::Parquet,
            path: "t.parquet".into(),
            compression: Compression::Snappy,
            partition_by: Vec::new(),
            merge_on: Vec::new(),
            catalog: None,
            apply: None,
            overwrite: None,
        },
        schema: SchemaMode::Infer,
        columns: vec![
            ColumnSpec {
                name: "id".into(),
                from: None,
                ty: ColumnType::Int64,
                transform: None,
                required: false,
                default: None,
            },
            ColumnSpec {
                name: "amount".into(),
                from: None,
                ty: ColumnType::Float64,
                transform: None,
                required: false,
                default: None,
            },
        ],
        drift: DriftSpec {
            policy,
            ..Default::default()
        },
        quality: Vec::new(),
        options: Default::default(),
        sync: None,
        explode: None,
    }
}

#[test]
fn drift_detects_a_field_the_schema_never_reaches() {
    let spec = drift_spec(DriftPolicy::Warn);
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    sh.push(&json!({"id": 1, "amount": 1.5})).unwrap();
    // The producer added `currency` (and a nested `meta.source`) after the spec was
    // written. Both used to vanish without a trace.
    sh.push(&json!({"id": 2, "amount": 2.5, "currency": "usd", "meta": {"source": "web"}}))
        .unwrap();
    sh.push(&json!({"id": 3, "amount": 3.5, "currency": "eur"}))
        .unwrap();

    let r = sh.drift_report().unwrap();
    assert!(!r.is_clean());
    assert_eq!(r.rows_scanned, 3);
    assert_eq!(r.rows_with_drift, 2);
    assert_eq!(r.new_fields.len(), 2);
    let cur = &r.new_fields["currency"];
    assert_eq!(cur.count, 2);
    assert_eq!(cur.first_record, 2);
    // Inference's own verdict on the values seen: what to declare to keep them.
    assert_eq!(cur.suggested_type, ColumnType::String);
    // Nested paths are reported the way `flatten` would name the column.
    assert_eq!(r.new_fields["meta.source"].count, 1);
    // Every row is still written — `warn` reports, it does not change the output.
    assert_eq!(sh.flush().unwrap().unwrap().num_rows(), 3);
}

#[test]
fn drift_detects_the_silently_nulled_coercion() {
    let spec = drift_spec(DriftPolicy::Warn);
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    // `amount` starts arriving as a non-numeric string: an optional column under the
    // lenient policy writes null and, before drift detection, said nothing at all.
    sh.push(&json!({"id": 1, "amount": 1.5})).unwrap();
    assert_eq!(
        sh.push(&json!({"id": 2, "amount": "n/a"})).unwrap(),
        PushOutcome::Appended
    );
    let r = sh.drift_report().unwrap();
    let m = &r.type_mismatches["amount"];
    assert_eq!(m.count, 1);
    assert_eq!(m.first_record, 2);
    assert_eq!(m.declared_type, ColumnType::Float64);
    assert_eq!(m.examples, vec![json!("n/a")]);
    // The cell really is null — detection reports the loss, it does not paper over it.
    let batch = sh.flush().unwrap().unwrap();
    let amount = batch
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert!(amount.is_null(1));
}

#[test]
fn drift_ignores_what_a_column_already_reaches() {
    let mut spec = drift_spec(DriftPolicy::Warn);
    // `user` is kept whole as json, and `tags.0` indexes into the array: neither the
    // subtree under `user` nor the rest of `tags` is a *new* field.
    spec.columns.push(ColumnSpec {
        name: "user".into(),
        from: None,
        ty: ColumnType::Json,
        transform: None,
        required: false,
        default: None,
    });
    spec.columns.push(ColumnSpec {
        name: "first_tag".into(),
        from: Some("tags.0".into()),
        ty: ColumnType::String,
        transform: None,
        required: false,
        default: None,
    });
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    sh.push(&json!({
        "id": 1, "amount": 1.5,
        "user": {"name": "Ada", "plan": "pro"},
        "tags": ["a", "b"]
    }))
    .unwrap();
    assert!(sh.drift_report().unwrap().is_clean());
}

#[test]
fn drift_ignores_nulls_and_the_ignore_policy_tracks_nothing() {
    // A null under an undeclared path carries nothing to lose.
    let spec = drift_spec(DriftPolicy::Warn);
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    sh.push(&json!({"id": 1, "amount": 1.5, "extra": null}))
        .unwrap();
    assert!(sh.drift_report().unwrap().is_clean());

    // `ignore` is the opt-out: no tracker at all.
    let spec = drift_spec(DriftPolicy::Ignore);
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    sh.push(&json!({"id": 1, "amount": 1.5, "extra": "gone"}))
        .unwrap();
    assert!(sh.drift_report().is_none());
}

#[test]
fn drift_rescue_keeps_what_the_schema_would_have_dropped() {
    let spec = drift_spec(DriftPolicy::Rescue);
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    // The rescue column is appended after every declared column, so switching it on is
    // an additive schema change.
    assert_eq!(sh.schema().fields().len(), 3);
    assert_eq!(sh.schema().field(2).name(), "_rescued");
    assert!(sh.schema().field(2).is_nullable());

    sh.push(&json!({"id": 1, "amount": 1.5})).unwrap();
    sh.push(&json!({"id": 2, "amount": "n/a", "currency": "usd"}))
        .unwrap();
    let batch = sh.flush().unwrap().unwrap();
    let rescued = batch
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    // A clean row rescues nothing.
    assert!(rescued.is_null(0));
    // A drifted row keeps both the undeclared field and the value that would not coerce.
    let got: serde_json::Value = serde_json::from_str(rescued.value(1)).unwrap();
    assert_eq!(got, json!({"currency": "usd", "amount": "n/a"}));
    assert_eq!(sh.drift_report().unwrap().rows_rescued, 1);
}

#[test]
fn drift_quarantine_keeps_the_output_exactly_on_schema() {
    let spec = drift_spec(DriftPolicy::Quarantine);
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    assert_eq!(
        sh.push(&json!({"id": 1, "amount": 1.5})).unwrap(),
        PushOutcome::Appended
    );
    let out = sh.push(&json!({"id": 2, "amount": 2.5, "currency": "usd"}));
    match out.unwrap() {
        // A quarantined row is a normal reject: counted, and sidecarred for replay.
        PushOutcome::Rejected(reason) => assert!(reason.contains("currency"), "got: {reason}"),
        other => panic!("expected a reject, got {other:?}"),
    }
    assert_eq!(sh.flush().unwrap().unwrap().num_rows(), 1);
    assert_eq!(sh.drift_report().unwrap().rows_quarantined, 1);
}

#[test]
fn drift_error_fails_the_run_on_the_first_event() {
    let spec = drift_spec(DriftPolicy::Error);
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    sh.push(&json!({"id": 1, "amount": 1.5})).unwrap();
    let err = sh
        .push(&json!({"id": 2, "amount": 2.5, "currency": "usd"}))
        .unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("schema drift"), "got: {msg}");
    assert!(msg.contains("record 2"), "got: {msg}");
    assert!(msg.contains("currency"), "got: {msg}");
    // The failed record never reached the builders — the batch is still just row 1.
    assert_eq!(sh.flush().unwrap().unwrap().num_rows(), 1);
}

#[test]
fn drift_report_suggests_the_columns_to_add() {
    let spec = drift_spec(DriftPolicy::Warn);
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    sh.push(&json!({"id": 1, "amount": 1.5, "currency": "usd", "qty": 2}))
        .unwrap();
    let cols = sh.drift_report().unwrap().suggested_columns();
    assert_eq!(cols.len(), 2);
    assert_eq!(col_type(&cols, "currency"), ColumnType::String);
    assert_eq!(col_type(&cols, "qty"), ColumnType::Int64);
}

#[test]
fn drift_is_watched_in_strict_schema_mode_too() {
    // `schema: strict` writes only declared columns — so a field the source grew is
    // refused by design. Refused is not the same as *unreported*.
    let mut spec = drift_spec(DriftPolicy::Warn);
    spec.schema = SchemaMode::Strict;
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    sh.push(&json!({"id": 1, "amount": 1.5, "currency": "usd"}))
        .unwrap();
    assert_eq!(sh.drift_report().unwrap().new_fields["currency"].count, 1);
}

#[test]
fn drift_watches_inferred_schemas_too() {
    // Inference only sees the sample; a field that shows up afterwards has no column,
    // and this is the case the whole feature exists for.
    let mut spec = drift_spec(DriftPolicy::Warn);
    spec.columns.clear();
    let sample = [json!({"id": 1, "amount": 1.5})];
    let inferred = infer_columns(sample.iter(), true);
    let mut sh = Shaper::from_spec(&spec, &inferred).unwrap();
    sh.push(&sample[0]).unwrap();
    sh.push(&json!({"id": 2, "amount": 2.5, "currency": "usd"}))
        .unwrap();
    assert_eq!(sh.drift_report().unwrap().new_fields["currency"].count, 1);
}

#[test]
fn drift_rescue_column_may_not_collide() {
    let mut spec = drift_spec(DriftPolicy::Rescue);
    spec.drift.rescue_column = "amount".into();
    assert!(spec.validate().is_err());
    spec.drift.rescue_column = "  ".into();
    assert!(spec.validate().is_err());
}

#[test]
fn drift_spec_round_trips_and_defaults_to_warn() {
    let spec = DatasetSpec::parse(
        "dataset: t\noutput:\n  format: parquet\n  path: t.parquet\ndrift:\n  policy: quarantine\n",
    )
    .unwrap();
    assert_eq!(spec.drift.policy, DriftPolicy::Quarantine);
    assert_eq!(spec.drift.rescue_column, "_rescued");
    // Absent block → the safe default: detected and reported, never silent.
    let spec =
        DatasetSpec::parse("dataset: t\noutput:\n  format: parquet\n  path: t.parquet\n").unwrap();
    assert_eq!(spec.drift.policy, DriftPolicy::Warn);
    // A default block is not re-emitted, so `shapeshift infer` stays terse.
    assert!(!spec.to_yaml().unwrap().contains("drift:"));
}

// ---------------------------------------------------------------------------
// Row filter (`where:`)
// ---------------------------------------------------------------------------

/// Three kinds of record in one stream; the specs below are about the gate rows.
fn mixed_records() -> Vec<serde_json::Value> {
    vec![
        json!({"record_type": "gate", "repo": "a/b", "head_sha": "abc", "duration_ms": 812}),
        json!({"record_type": "queue", "repo": "a/b", "pr": 17, "position": 2}),
        json!({"record_type": "gate", "repo": "a/c", "head_sha": "def", "duration_ms": 95}),
        json!({"record_type": "turnover", "repo": "a/b", "files": 12}),
    ]
}

fn gate_spec(extra: &str) -> DatasetSpec {
    DatasetSpec::parse(&format!(
        "dataset: gate
where: record_type = 'gate'
schema: strict
output: {{ format: parquet, path: g.parquet }}
columns:
  - {{ name: repo, type: string, required: true }}
  - {{ name: head_sha, type: string, required: true }}
  - {{ name: duration_ms, type: int64 }}
{extra}"
    ))
    .unwrap()
}

#[test]
fn a_filtered_record_is_neither_shaped_nor_rejected() {
    // Without the filter a strict spec aborts on the first queue row; with it, the
    // other kinds are set aside before a required column or a coercion sees them.
    let mut sh = Shaper::from_spec(&gate_spec(""), &[]).unwrap();
    let outcomes: Vec<PushOutcome> = mixed_records()
        .iter()
        .map(|r| sh.push(r).unwrap())
        .collect();
    assert_eq!(
        outcomes,
        [
            PushOutcome::Appended,
            PushOutcome::Filtered,
            PushOutcome::Appended,
            PushOutcome::Filtered
        ]
    );
    let report = sh.filter_report().unwrap().clone();
    assert_eq!(
        report,
        FilterReport {
            expr: "record_type = 'gate'".into(),
            filtered: 2,
            type_mismatches: 0,
            first_mismatch: None,
        }
    );
    let batch = sh.flush().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert_eq!(batch.num_columns(), 3, "no column of another kind");

    let mut no_filter = gate_spec("");
    no_filter.filter = None;
    let mut sh = Shaper::from_spec(&no_filter, &[]).unwrap();
    sh.push(&mixed_records()[0]).unwrap();
    assert!(
        sh.push(&mixed_records()[1]).is_err(),
        "strict aborts on the queue row"
    );
}

#[test]
fn the_filters_fields_are_not_drift_and_filtered_records_are_not_scanned() {
    // `record_type` is read by the filter, not kept by a column: the spec knows it, so it
    // is not reported as drift (nor rescued). The queue and turnover rows' fields are
    // never scanned at all.
    for policy in [DriftPolicy::Warn, DriftPolicy::Rescue] {
        let p = format!("{policy:?}").to_lowercase();
        let spec = gate_spec(&format!("drift: {{ policy: {p} }}"));
        let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
        for r in mixed_records() {
            sh.push(&r).unwrap();
        }
        let drift = sh.drift_report().unwrap();
        assert_eq!(drift.rows_scanned, 2, "{p}");
        assert!(drift.is_clean(), "{p}: {:?}", drift.new_fields);
    }
    // A field the filter does not read is still drift.
    let spec = gate_spec("drift: { policy: warn }");
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    sh.push(&json!({"record_type": "gate", "repo": "r", "head_sha": "s", "extra": 1}))
        .unwrap();
    assert!(sh.drift_report().unwrap().new_fields.contains_key("extra"));
}

#[test]
fn drift_names_the_record_in_the_input_although_the_filter_set_some_aside() {
    // The two rows the filter takes out still have positions: the drifted row is the
    // third one given, and an `error` policy says so too.
    let records = [
        json!({"record_type": "queue", "repo": "a/b"}),
        json!({"record_type": "queue", "repo": "a/b"}),
        json!({"record_type": "gate", "repo": "r", "head_sha": "s", "extra": 1}),
    ];
    let mut sh = Shaper::from_spec(&gate_spec("drift: { policy: warn }"), &[]).unwrap();
    for r in &records {
        sh.push(r).unwrap();
    }
    let drift = sh.drift_report().unwrap();
    assert_eq!(drift.rows_scanned, 1);
    assert_eq!(drift.new_fields["extra"].first_record, 3);

    let mut sh = Shaper::from_spec(&gate_spec("drift: { policy: error }"), &[]).unwrap();
    sh.push(&records[0]).unwrap();
    sh.push(&records[1]).unwrap();
    let err = sh.push(&records[2]).unwrap_err().to_string();
    assert!(err.contains("record 3: new field `extra`"), "{err}");
}

#[test]
fn a_scalar_where_only_the_filter_reads_deeper_is_still_drift() {
    // `payload.kind is null` keeps a row whose `payload` is 7, and reads nothing from it:
    // no column keeps the 7, so it is lost like any uncovered value.
    let mut spec = gate_spec("drift: { policy: warn }");
    spec.filter = Some("payload.kind is null".into());
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    let base = json!({"repo": "r", "head_sha": "s"});
    let with = |payload: serde_json::Value| {
        let mut r = base.clone();
        r["payload"] = payload;
        r
    };
    for payload in [json!({"kind": null}), json!(null), json!([1, 2])] {
        sh.push(&with(payload)).unwrap();
    }
    assert!(sh.drift_report().unwrap().is_clean());
    sh.push(&with(json!(7))).unwrap();
    let drift = sh.drift_report().unwrap();
    assert_eq!(drift.new_fields["payload"].first_record, 4);

    // A column reaching through the same path keeps its own meaning: the scalar under a
    // column's path is that column's business, as before.
    let mut spec =
        gate_spec("  - { name: kind, from: payload.kind, type: string }\ndrift: { policy: warn }");
    spec.filter = Some("payload.kind is null".into());
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    sh.push(&with(json!(7))).unwrap();
    assert!(sh.drift_report().unwrap().is_clean());
}

#[test]
fn a_shaper_takes_one_filter() {
    let sh = Shaper::from_spec(&gate_spec(""), &[]).unwrap();
    let err = match sh.with_where("repo = 'a/b'") {
        Ok(_) => panic!("a second `where` was taken"),
        Err(e) => e.to_string(),
    };
    assert!(
        err.contains("already filters with `where record_type = 'gate'`"),
        "{err}"
    );
}

#[test]
fn a_path_is_bounded_in_a_column_and_in_the_filter() {
    let path = |n: usize| vec!["a"; n].join(".");
    let too_long = format!("more than {MAX_PATH_SEGMENTS} segments");
    // A `where` as long as it may be, all one path: refused when it loads, not built into
    // a trie as deep as the text is long.
    let mut spec = gate_spec("drift: { policy: warn }");
    spec.filter = Some(format!("{} is null", path(MAX_WHERE_BYTES / 2 - 8)));
    let err = spec.validate().unwrap_err().to_string();
    assert!(err.contains(&too_long), "{err}");
    let mut col = spec.clone();
    col.filter = None;
    col.columns[0].from = Some(path(MAX_PATH_SEGMENTS + 1));
    let err = col.validate().unwrap_err().to_string();
    assert!(
        err.contains("column `repo`: its path") && err.contains(&too_long),
        "{err}"
    );

    // The longest accepted paths, in a column and in the filter at once, are built into
    // the drift tracker and freed again on a stack far smaller than any thread's: what a
    // spec's text alone can make the process do.
    spec.filter = Some(format!("{} is not null", path(MAX_PATH_SEGMENTS)));
    spec.columns[2].from = Some(format!("b.{}", path(MAX_PATH_SEGMENTS - 1)));
    spec.validate().unwrap();
    let small = spec.clone();
    std::thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(move || drop(Shaper::from_spec(&small, &[]).unwrap()))
        .unwrap()
        .join()
        .unwrap();
    // A record that deep is scanned all the way down: the one field the filter does not
    // read, beside the last segment it does, is found.
    let mut deep = json!({ "a": 1, "x": 2 });
    for _ in 1..MAX_PATH_SEGMENTS - 1 {
        deep = json!({ "a": deep });
    }
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    assert_eq!(
        sh.push(&json!({"repo": "r", "head_sha": "s", "a": deep}))
            .unwrap(),
        PushOutcome::Appended
    );
    let found: Vec<&String> = sh.drift_report().unwrap().new_fields.keys().collect();
    assert_eq!(found, [&format!("{}.x", path(MAX_PATH_SEGMENTS - 1))]);

    // Columns that never pass a spec's validation (inferred ones, or a library caller's)
    // are bounded where every column enters the shaper.
    let deep = ColumnSpec {
        name: path(MAX_PATH_SEGMENTS + 1),
        from: None,
        ty: ColumnType::String,
        transform: None,
        required: false,
        default: None,
    };
    let refused = |r: Result<Shaper>| match r {
        Ok(_) => panic!("a {}-segment path was taken", MAX_PATH_SEGMENTS + 1),
        Err(e) => e.to_string(),
    };
    let mut infer = gate_spec("");
    infer.schema = SchemaMode::Infer;
    infer.filter = None;
    let err = refused(Shaper::from_spec(&infer, std::slice::from_ref(&deep)));
    let says = format!(
        "has {} segments, more than {MAX_PATH_SEGMENTS}",
        MAX_PATH_SEGMENTS + 1
    );
    assert!(err.contains(&says), "{err}");
    assert!(err.len() < 200, "the message prints the path whole: {err}");
    let drift = DriftSpec {
        policy: DriftPolicy::Warn,
        ..Default::default()
    };
    let err = refused(Shaper::with_drift(vec![deep], false, &drift, true));
    assert!(err.contains(&says), "{err}");
}

#[test]
fn type_mismatches_are_counted_and_the_first_described() {
    let mut spec = gate_spec("");
    spec.filter = Some("duration_ms = '812' or head_sha = 'def'".into());
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    let outcomes: Vec<PushOutcome> = mixed_records()
        .iter()
        .map(|r| sh.push(r).unwrap())
        .collect();
    // Only the second gate row passes, on its other test.
    assert_eq!(
        outcomes
            .iter()
            .filter(|o| **o == PushOutcome::Appended)
            .count(),
        1
    );
    let r = sh.filter_report().unwrap();
    assert_eq!((r.filtered, r.type_mismatches), (3, 2));
    assert_eq!(
        r.first_mismatch.as_deref(),
        Some("`duration_ms = '812'` compares a number with a string, which is never true")
    );
}

#[test]
fn run_pipeline_counts_filtered_rows() {
    struct Null;
    impl Sink for Null {
        fn write_batch(&mut self, _: &RecordBatch) -> Result<()> {
            Ok(())
        }
        fn finish(&mut self) -> Result<SinkSummary> {
            Ok(SinkSummary::default())
        }
    }
    let spec = gate_spec("");
    let sh = Shaper::from_spec(&spec, &[]).unwrap();
    let (report, _) = run_pipeline(sh, mixed_records(), &mut Null, 10).unwrap();
    assert_eq!(
        (
            report.rows_in,
            report.rows_out,
            report.rows_rejected,
            report.rows_filtered
        ),
        (4, 2, 0, 2)
    );
    assert_eq!(report.filter.unwrap().filtered, 2);
}

#[test]
fn a_spec_names_its_filter_as_where_and_refuses_a_bad_one() {
    let spec = gate_spec("");
    let yaml = spec.to_yaml().unwrap();
    assert!(yaml.contains("where: record_type = 'gate'"), "{yaml}");
    assert_eq!(DatasetSpec::parse(&yaml).unwrap(), spec);
    // A spec without one says nothing about it.
    let mut none = spec.clone();
    none.filter = None;
    assert!(!none.to_yaml().unwrap().contains("where"));
    let err = DatasetSpec::parse(&yaml.replace("= 'gate'", "== 'gate'"))
        .unwrap_err()
        .to_string();
    assert!(err.contains("use `=`, not `==`"), "{err}");
}

#[test]
fn source_options_must_fit_the_format() {
    let spec = |source: &str| {
        DatasetSpec::parse(&format!(
            r#"{{"dataset":"t","output":{{"format":"parquet","path":"o"}},"source":{source}}}"#
        ))
    };
    let s =
        spec(r#"{"format":"tsv","csv":{"header":false,"columns":["a","b"],"types":"strings"}}"#)
            .unwrap();
    let csv = s.source.csv.unwrap();
    assert_eq!(s.source.format, SourceFormat::Tsv);
    assert_eq!(
        (csv.header, csv.quote, csv.types),
        (false, '"', CsvTypes::Strings)
    );
    assert_eq!(csv.null_values, vec![String::new()]);
    let s = spec(r#"{"format":"xml","xml":{"record":"/Orders/Order"}}"#).unwrap();
    assert_eq!(s.source.xml.unwrap().record, "/Orders/Order");

    for (bad, says) in [
        (r#"{"format":"jsonl","csv":{}}"#, "applies to csv and tsv"),
        (r#"{"format":"xml"}"#, "needs `source.xml.record`"),
        (r#"{"format":"csv","xml":{"record":"a"}}"#, "applies to xml"),
        (r#"{"format":"xml","xml":{"record":"/a//b"}}"#, "not a path"),
        (
            r#"{"format":"csv","csv":{"delimiter":"é"}}"#,
            "one ASCII character",
        ),
        (
            r#"{"format":"csv","csv":{"delimiter":"\""}}"#,
            "must differ",
        ),
        // The default delimiter counts: csv's comma, tsv's tab.
        (r#"{"format":"csv","csv":{"quote":","}}"#, "must differ"),
        (r#"{"format":"tsv","csv":{"quote":"\t"}}"#, "must differ"),
        (
            r#"{"format":"csv","csv":{"columns":["a","a"]}}"#,
            "names `a` twice",
        ),
        (r#"{"format":"csv","csv":{"header":"yes","sep":";"}}"#, ""),
    ] {
        let e = spec(bad)
            .err()
            .unwrap_or_else(|| panic!("{bad} was accepted"))
            .to_string();
        assert!(e.contains(says), "{bad}: {e}");
    }
}

fn change_cols() -> Vec<ColumnSpec> {
    let col = |name: &str, ty: ColumnType, from: Option<&str>| ColumnSpec {
        name: name.into(),
        from: from.map(str::to_string),
        ty,
        transform: None,
        required: false,
        default: None,
    };
    vec![
        col("id", ColumnType::Int64, None),
        col("name", ColumnType::String, None),
        col("ts", ColumnType::Int64, Some("$.source.ts_ms")),
    ]
}

fn envelope_feed() -> ChangesSpec {
    ChangesSpec {
        preset: None,
        op: "op".into(),
        insert: vec![json!("c")],
        update: vec![json!("u")],
        delete: vec![json!("d")],
        skip: vec![json!("-U")],
        row: Some("after".into()),
        key_from: Some("before".into()),
        order_by: vec!["ts".into()],
        tombstone_retention: None,
    }
}

#[test]
fn a_change_feeds_key_and_version_take_no_default() {
    // A change takes its key and version from itself: a default would place a delete without
    // a key at the default's row, or order a change by a constant. Refused when the spec is
    // read, a preset's version column among them.
    for (column, role) in [
        ("{ name: id, type: int64, default: 0 }", "merge key"),
        (
            "{ name: cdc_lsn, from: $.source.lsn, type: int64, default: 0 }",
            "`changes.order_by` column",
        ),
    ] {
        let text = format!(
            "dataset: orders\nchanges: {{ preset: debezium-postgres }}\n\
             output: {{ format: iceberg, path: o, merge_on: [id] }}\ncolumns:\n  - {column}\n"
        );
        let e = DatasetSpec::parse(&text).unwrap_err().to_string();
        assert!(e.contains("has a default, and it is a "), "{e}");
        assert!(e.contains(role), "{e}");
    }
    // Any other column of a change feed may have one.
    DatasetSpec::parse(
        "dataset: orders\nchanges: { preset: debezium-postgres }\n\
         output: { format: iceberg, path: o, merge_on: [id] }\ncolumns:\n  \
         - { name: id, type: int64 }\n  - { name: region, type: string, default: eu }\n",
    )
    .unwrap();
    // And when a shaper is given columns in code.
    for (i, role) in [(0, "merge key"), (2, "`changes.order_by` column")] {
        let mut cols = change_cols();
        cols[i].default = Some(json!(0));
        let e = Shaper::new(cols, false)
            .unwrap()
            .with_changes(&envelope_feed(), ApplyMode::Upsert, &["id".to_string()])
            .err()
            .unwrap()
            .to_string();
        assert!(
            e.contains(&format!(
                "column `{}` has a default, and it is a {role}",
                ["id", "name", "ts"][i]
            )),
            "{e}"
        );
    }
}

#[test]
fn a_change_feed_reads_the_row_the_key_and_the_envelope() {
    let mut sh = Shaper::new(change_cols(), false)
        .unwrap()
        .with_changes(&envelope_feed(), ApplyMode::Upsert, &["id".to_string()])
        .unwrap();
    let ins = json!({"op": "c", "after": {"id": 1, "name": "Ada"}, "source": {"ts_ms": 10}});
    let del = json!({"op": "d", "before": {"id": 2}, "after": null, "source": {"ts_ms": 11}});
    // A delete whose `before` is absent reads its key from `after`.
    let del2 = json!({"op": "d", "after": {"id": 3, "name": "x"}, "source": {"ts_ms": 12}});
    for r in [&ins, &del, &del2] {
        assert_eq!(sh.push(r).unwrap(), PushOutcome::Appended, "{r}");
    }
    assert_eq!(
        sh.push(&json!({"op": "-U", "after": {"id": 1}})).unwrap(),
        PushOutcome::Skipped
    );
    let b = sh.flush().unwrap().unwrap();
    assert_eq!(b.schema().field(3).name(), CHANGE_COLUMN);
    assert_eq!(
        sh.table_schema().fields().len(),
        3,
        "the flag never reaches the table"
    );
    let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let ts = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
    let flags = b
        .column(3)
        .as_any()
        .downcast_ref::<arrow_array::UInt8Array>()
        .unwrap();
    assert_eq!((ids.value(0), ids.value(1), ids.value(2)), (1, 2, 3));
    assert_eq!(
        (ts.value(0), ts.value(1), ts.value(2)),
        (10, 11, 12),
        "read from the envelope"
    );
    assert_eq!(
        (flags.value(0), flags.value(1), flags.value(2)),
        (CHANGE_UPSERT, CHANGE_DELETE, CHANGE_DELETE)
    );
    // A delete in an upsert carries only its key and version.
    assert!(b.column(1).is_null(1));
    let r = sh.change_report().unwrap();
    assert_eq!((r.inserts, r.updates, r.deletes, r.skipped), (1, 0, 2, 1));
}

#[test]
fn a_change_that_cannot_be_placed_is_rejected() {
    let mut sh = Shaper::new(change_cols(), false)
        .unwrap()
        .with_changes(&envelope_feed(), ApplyMode::Upsert, &["id".to_string()])
        .unwrap();
    let cases = [
        (
            json!({"after": {"id": 1}, "source": {"ts_ms": 1}}),
            "has no `op`",
        ),
        (
            json!({"op": "x", "after": {"id": 1}, "source": {"ts_ms": 1}}),
            "none of the ops",
        ),
        (
            json!({"op": "c", "after": null, "source": {"ts_ms": 1}}),
            "no row at `after`",
        ),
        (json!({"op": "u", "after": {"id": 1}}), "has no version"),
        (
            json!({"op": "d", "before": {"name": "n"}, "source": {"ts_ms": 1}}),
            "the delete has no key",
        ),
    ];
    for (rec, says) in cases {
        match sh.push(&rec).unwrap() {
            PushOutcome::Rejected(why) => assert!(why.contains(says), "{rec}: {why}"),
            other => panic!("{rec}: {other:?}"),
        }
    }
    assert!(sh.flush().unwrap().is_none());
}

#[test]
fn a_changelog_writes_every_change_with_its_op() {
    let mut feed = envelope_feed();
    feed.order_by.clear();
    let mut sh = Shaper::new(change_cols(), false)
        .unwrap()
        .with_changes(&feed, ApplyMode::Changelog, &[])
        .unwrap();
    sh.push(&json!({"op": "c", "after": {"id": 1, "name": "a"}, "source": {"ts_ms": 1}}))
        .unwrap();
    sh.push(&json!({"op": "d", "before": {"id": 1, "name": "a"}, "source": {"ts_ms": 2}}))
        .unwrap();
    let b = sh.flush().unwrap().unwrap();
    assert_eq!(sh.table_schema().field(3).name(), OP_COLUMN);
    let op = b.column(3).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!((op.value(0), op.value(1)), ("insert", "delete"));
    let name = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(
        name.value(1),
        "a",
        "a changelog keeps the delete's whole before-image"
    );
}

#[test]
fn changes_specs_are_checked_against_the_output() {
    let spec = |changes: &str, output: &str| {
        DatasetSpec::parse(&format!(
            r#"{{"dataset":"t","changes":{changes},"output":{output}}}"#
        ))
    };
    let ok = r#"{"op":"op","insert":["c"],"delete":["d"]}"#;
    assert!(spec(ok, r#"{"format":"iceberg","path":"o","merge_on":["id"]}"#).is_ok());
    assert!(spec(ok, r#"{"format":"iceberg","path":"o","apply":"changelog"}"#).is_ok());
    for (changes, output, says) in [
        (
            ok,
            r#"{"format":"iceberg","path":"o"}"#,
            "set `output.merge_on`",
        ),
        (
            ok,
            r#"{"format":"parquet","path":"o","apply":"changelog"}"#,
            "Iceberg table",
        ),
        (
            ok,
            r#"{"format":"iceberg","path":"o","apply":"changelog","merge_on":["id"]}"#,
            "drop `output.merge_on`",
        ),
        (
            r#"{"op":"op","insert":["c"],"order_by":["v"]}"#,
            r#"{"format":"iceberg","path":"o","apply":"changelog"}"#,
            "keeps them all",
        ),
        (
            r#"{"op":"op","insert":["c"],"delete":["c"]}"#,
            r#"{"format":"iceberg","path":"o","merge_on":["id"]}"#,
            "in both",
        ),
        (
            r#"{"op":"op","insert":[["c"]]}"#,
            r#"{"format":"iceberg","path":"o","merge_on":["id"]}"#,
            "a string, a number or a boolean",
        ),
        (
            r#"{"op":"op"}"#,
            r#"{"format":"iceberg","path":"o","merge_on":["id"]}"#,
            "names no op value",
        ),
        (
            r#"{"op":"op","insert":["c"],"preset":"x"}"#,
            r#"{"format":"iceberg","path":"o","merge_on":["id"]}"#,
            "unknown variant `x`",
        ),
    ] {
        let e = spec(changes, output)
            .err()
            .unwrap_or_else(|| panic!("{changes} {output} was accepted"));
        assert!(e.to_string().contains(says), "{changes} {output}: {e}");
    }
    let e = DatasetSpec::parse(
        r#"{"dataset":"t","output":{"format":"iceberg","path":"o","apply":"upsert"}}"#,
    )
    .unwrap_err();
    assert!(e.to_string().contains("needs a `changes:` block"), "{e}");
}

#[test]
fn a_feed_with_key_from_takes_its_version_from_the_envelope() {
    let mut feed = envelope_feed();
    // `ts` read from the row: a delete's `before` carries the live row's own version.
    let mut cols = change_cols();
    cols[2].from = Some("ts_ms".into());
    let e = Shaper::new(cols.clone(), false)
        .unwrap()
        .with_changes(&feed, ApplyMode::Upsert, &["id".to_string()])
        .err()
        .unwrap();
    assert!(
        e.to_string().contains("every delete") && e.to_string().contains("$.source.ts_ms"),
        "{e}"
    );
    // A changelog keeps every change, so it orders nothing and is not refused.
    feed.order_by.clear();
    assert!(Shaper::new(cols, false)
        .unwrap()
        .with_changes(&feed, ApplyMode::Changelog, &[])
        .is_ok());
    // An upsert needs its keys.
    let e = Shaper::new(change_cols(), false)
        .unwrap()
        .with_changes(&envelope_feed(), ApplyMode::Upsert, &[])
        .err()
        .unwrap();
    assert!(e.to_string().contains("name the merge keys"), "{e}");
    // The same, from a spec whose columns declare it.
    let e = DatasetSpec::parse(
        r#"{"dataset":"t","changes":{"op":"op","insert":["c"],"delete":["d"],"key_from":"before","order_by":["ts"]},
            "output":{"format":"iceberg","path":"o","merge_on":["id"]},
            "columns":[{"name":"id","type":"int64"},{"name":"ts","type":"int64"}]}"#,
    )
    .unwrap_err();
    assert!(e.to_string().contains("every delete"), "{e}");
}

#[test]
fn op_values_compare_exactly_and_a_feed_starts_with_the_first_record() {
    let mut feed = envelope_feed();
    feed.delete = vec![json!(9007199254740992u64)];
    feed.insert = vec![json!(1)];
    assert_eq!(
        feed.kind_of(&json!(9007199254740992u64)),
        Some(ChangeKind::Delete)
    );
    assert_eq!(
        feed.kind_of(&json!(9007199254740993u64)),
        None,
        "rounds to the same float"
    );
    assert_eq!(feed.kind_of(&json!(1.0)), Some(ChangeKind::Insert));
    assert_eq!(feed.kind_of(&json!(1.5)), None);
    // `with_changes` after a record was pushed would leave the columns uneven.
    let mut sh = Shaper::new(change_cols(), false).unwrap();
    sh.push(&json!({"id": 1})).unwrap();
    let e = sh
        .with_changes(&envelope_feed(), ApplyMode::Upsert, &["id".to_string()])
        .err()
        .unwrap();
    assert!(e.to_string().contains("before `push`"), "{e}");
}

#[test]
fn with_a_row_drift_is_looked_for_in_the_row() {
    let drift = DriftSpec {
        policy: DriftPolicy::Error,
        ..DriftSpec::default()
    };
    let mut cols = change_cols();
    // A `$` path into the row covers that row field; one into the envelope covers nothing.
    cols[1].from = Some("$.after.name".into());
    let mut sh = Shaper::with_drift(cols, false, &drift, true)
        .unwrap()
        .with_changes(&envelope_feed(), ApplyMode::Upsert, &["id".to_string()])
        .unwrap();
    let ok = json!({"op": "c", "after": {"id": 1, "name": "a"}, "source": {"ts_ms": 1, "db": "x"}});
    assert_eq!(sh.push(&ok).unwrap(), PushOutcome::Appended);
    // A row field named like the envelope path is still new to the schema.
    let drifted =
        json!({"op": "c", "after": {"id": 2, "source": {"ts_ms": 5}}, "source": {"ts_ms": 2}});
    let e = sh.push(&drifted).unwrap_err().to_string();
    assert!(e.contains("source.ts_ms"), "{e}");
}

#[test]
fn a_where_on_the_row_keeps_its_field_from_being_drift() {
    let drift = DriftSpec {
        policy: DriftPolicy::Error,
        ..DriftSpec::default()
    };
    let mut sh = Shaper::with_drift(change_cols(), false, &drift, true)
        .unwrap()
        .with_where("after.status = 'active'")
        .unwrap()
        .with_changes(&envelope_feed(), ApplyMode::Upsert, &["id".to_string()])
        .unwrap();
    let rec = json!({"op": "c", "after": {"id": 1, "name": "a", "status": "active"}, "source": {"ts_ms": 1}});
    assert_eq!(sh.push(&rec).unwrap(), PushOutcome::Appended);
}

#[test]
fn a_preset_fills_in_what_the_spec_leaves_out() {
    let spec = DatasetSpec::parse(
        r#"
dataset: orders
changes: { preset: debezium-postgres }
output: { format: iceberg, path: o, merge_on: [id] }
columns:
  - { name: id, type: int64 }
"#,
    )
    .unwrap();
    let c = spec.changes.as_ref().unwrap();
    assert_eq!(
        (c.op.as_str(), c.row.as_deref(), c.key_from.as_deref()),
        ("op", Some("after"), Some("before"))
    );
    assert_eq!(c.order_by, vec!["cdc_lsn".to_string()]);
    assert_eq!(c.kind_of(&json!("r")), Some(ChangeKind::Insert));
    let names: Vec<&str> = spec.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "cdc_lsn", "cdc_ts_ms"]);
    assert_eq!(spec.columns[1].from.as_deref(), Some("$.source.lsn"));
    // Read again (as `infer` writes it out), it says the same.
    let again = DatasetSpec::parse(&spec.to_yaml().unwrap()).unwrap();
    assert_eq!(again, spec);

    // What the spec sets wins; a declared column of a preset's name stays as declared.
    let spec = DatasetSpec::parse(
        r#"
dataset: orders
changes: { preset: debezium-mysql, order_by: [cdc_ts_ms, cdc_pos], tombstone_retention: 30d }
output: { format: iceberg, path: o, merge_on: [id] }
columns:
  - { name: cdc_ts_ms, type: timestamp, from: $.ts_ms }
"#,
    )
    .unwrap();
    let c = spec.changes.as_ref().unwrap();
    assert_eq!(
        c.order_by,
        vec!["cdc_ts_ms".to_string(), "cdc_pos".to_string()]
    );
    let ts = spec.columns.iter().find(|c| c.name == "cdc_ts_ms").unwrap();
    assert_eq!(
        (ts.ty, ts.from.as_deref()),
        (ColumnType::Timestamp, Some("$.ts_ms"))
    );
    assert!(spec.columns.iter().any(|c| c.name == "cdc_file"));

    // Flink's changelog: `-U` skipped, the row in `data`, no order of its own.
    let spec = DatasetSpec::parse(
        r#"{"dataset":"t","changes":{"preset":"flink-cdc"},"output":{"format":"iceberg","path":"o","merge_on":["id"]}}"#,
    )
    .unwrap();
    let c = spec.changes.as_ref().unwrap();
    assert_eq!(c.kind_of(&json!("-U")), Some(ChangeKind::Skip));
    assert_eq!((c.row.as_deref(), c.order_by.len()), (Some("data"), 0));
}

#[test]
fn a_debezium_record_shapes_through_the_preset() {
    let spec = DatasetSpec::parse(
        r#"
dataset: orders
schema: strict
changes: { preset: debezium-postgres }
output: { format: iceberg, path: o, merge_on: [id] }
columns:
  - { name: id, type: int64 }
  - { name: status, type: string }
"#,
    )
    .unwrap();
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    let rec = json!({"before": null, "after": {"id": 7, "status": "paid"}, "op": "c",
                     "source": {"lsn": 3456, "ts_ms": 1700000000000i64}, "ts_ms": 1700000000001i64});
    assert_eq!(sh.push(&rec).unwrap(), PushOutcome::Appended);
    let del =
        json!({"before": {"id": 7}, "after": null, "op": "d", "source": {"lsn": 3460, "ts_ms": 1}});
    assert_eq!(sh.push(&del).unwrap(), PushOutcome::Appended);
    let b = sh.flush().unwrap().unwrap();
    let lsn = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!((lsn.value(0), lsn.value(1)), (3456, 3460));
}

/// The error a fresh shaper of `spec` stops with on `record`.
fn sh_err(spec: &DatasetSpec, record: &serde_json::Value) -> String {
    Shaper::from_spec(spec, &[])
        .unwrap()
        .push(record)
        .unwrap_err()
        .to_string()
}

#[test]
fn a_change_with_debeziums_placeholder_stops_the_run_whatever_the_strictness() {
    for strict in ["schema: strict\n", ""] {
        let spec = DatasetSpec::parse(&format!(
            "dataset: docs\n{strict}changes: {{ preset: debezium-postgres }}\n\
             output: {{ format: iceberg, path: o, merge_on: [id] }}\n\
             columns:\n  - {{ name: id, type: int64 }}\n  - {{ name: body, type: string }}\n\
             \x20 - {{ name: blob, type: binary }}\n"
        ))
        .unwrap();
        let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
        let change = |op: &str, body: &str, blob: &str| {
            json!({"before": null, "after": {"id": 1, "body": body, "blob": blob}, "op": op,
                   "source": {"lsn": 10, "ts_ms": 1}})
        };
        // A whole row, and a change with its values, are written.
        assert_eq!(
            sh.push(&change("c", "long text", "AAE=")).unwrap(),
            PushOutcome::Appended
        );
        assert_eq!(
            sh.push(&change("u", "longer text", "AAE=")).unwrap(),
            PushOutcome::Appended
        );
        // An update that did not carry the large value: the run stops, naming the column.
        let e = sh
            .push(&change("u", "__debezium_unavailable_value", "AAE="))
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("at `body`") && e.contains("REPLICA IDENTITY FULL"),
            "{e}"
        );
        let e = sh
            .push(&change(
                "u",
                "x",
                "X19kZWJleml1bV91bmF2YWlsYWJsZV92YWx1ZQ==",
            ))
            .unwrap_err()
            .to_string();
        assert!(e.contains("at `blob`") && e.contains("as bytes"), "{e}");
        let e = sh
            .push(&change(
                "u",
                "x",
                "5f5f646562657a69756d5f756e617661696c61626c655f76616c7565",
            ))
            .unwrap_err()
            .to_string();
        assert!(e.contains("at `blob`") && e.contains("as bytes"), "{e}");
        // Inside an array (a TOASTed `text[]`) or a nested value, declared or not.
        let nested = |extra: serde_json::Value| {
            let mut c = change("u", "x", "AAE=");
            for (k, v) in extra.as_object().unwrap() {
                c["after"][k] = v.clone();
            }
            sh_err(&spec, &c)
        };
        let e = nested(json!({"tags": ["a", "__debezium_unavailable_value"]}));
        assert!(e.contains("at `tags[1]`"), "{e}");
        let e = nested(json!({"meta": {"k": {"v": "__debezium_unavailable_value"}}}));
        assert!(e.contains("at `meta.k.v`"), "{e}");
        // Found before the row could be rejected for anything else (here, no version): a
        // rejected row would lose the change as surely.
        let mut c = change("u", "__debezium_unavailable_value", "AAE=");
        c["source"]["lsn"] = json!(null);
        assert!(sh_err(&spec, &c).contains("at `body`"));
        // A delete reads only its key and version.
        let del = json!({"before": {"id": 1, "body": "__debezium_unavailable_value"}, "after": null,
                         "op": "d", "source": {"lsn": 11, "ts_ms": 2}});
        assert_eq!(sh.push(&del).unwrap(), PushOutcome::Appended);
    }
}

#[test]
fn a_pulled_source_names_the_variables_its_credentials_are_in() {
    let src = |yaml: &str| DatasetSpec::parse(yaml).unwrap().source;
    let http = src(r#"
dataset: orders
source:
  http:
    url: https://api.example.com/orders
    auth: { header_env: { name: X-Api-Key, env: ORDERS_KEY } }
output: { format: iceberg, path: o }
"#);
    assert!(http.pulls());
    assert_eq!(http.credential_env(), ["ORDERS_KEY"]);
    let soap = src(r#"
dataset: orders
source:
  http:
    url: https://ws.example.com/orders
    format: xml
    soap: { body_template: "<Get/>", username_env: WS_USER, password_env: WS_PASS }
  xml: { record: /Envelope/Body/Order }
output: { format: iceberg, path: o }
"#);
    assert_eq!(soap.credential_env(), ["WS_PASS", "WS_USER"]);
    let db = src(r#"
dataset: orders
source: { postgres: { url: "postgres://reader@db:5432/shop", table: orders } }
output: { format: iceberg, path: o }
"#);
    assert_eq!(db.credential_env(), ["SHAPESHIFT_POSTGRES_PASSWORD"]);
    assert_eq!(
        db.credential_fields(),
        [(
            "source.postgres".to_string(),
            "SHAPESHIFT_POSTGRES_PASSWORD".to_string()
        )]
    );
    // A topic's SASL credentials, named by the fields that name them.
    let kafka = src(r#"
dataset: orders
source:
  kafka:
    brokers: [b-1.example.com:9096]
    topic: orders
    tls: {}
    sasl: { mechanism: scram-sha-512, username_env: KAFKA_USER, password_env: KAFKA_PASS }
output: { format: iceberg, path: o }
"#);
    assert_eq!(kafka.credential_env(), ["KAFKA_PASS", "KAFKA_USER"]);
    assert_eq!(
        kafka.credential_fields(),
        [
            (
                "source.kafka.sasl.username_env".to_string(),
                "KAFKA_USER".to_string()
            ),
            (
                "source.kafka.sasl.password_env".to_string(),
                "KAFKA_PASS".to_string()
            ),
        ]
    );
    // A file holds no credentials.
    let file =
        src("dataset: orders\nsource: { path: o.jsonl }\noutput: { format: iceberg, path: o }\n");
    assert!(!file.pulls());
    assert!(file.credential_env().is_empty());
}

#[test]
fn a_debezium_seed_row_takes_the_lowest_version_and_a_change_keeps_its_own() {
    // Postgres: a snapshot read (`r`) carries the snapshot's LSN, above that of a transaction
    // still open across it. It is shaped with `cdc_lsn` 0.
    let spec = DatasetSpec::parse(
        r#"
dataset: orders
changes: { preset: debezium-postgres }
output: { format: iceberg, path: o, merge_on: [id] }
columns:
  - { name: id, type: int64 }
"#,
    )
    .unwrap();
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    for (op, lsn) in [("r", 22487464), ("u", 22487064), ("c", 22487216)] {
        let rec = json!({"before": null, "after": {"id": 1}, "op": op,
                         "source": {"lsn": lsn, "ts_ms": 5}});
        assert_eq!(sh.push(&rec).unwrap(), PushOutcome::Appended);
    }
    // A seed row without an LSN at all (an incremental snapshot's read, say) is placed too.
    let rec = json!({"before": null, "after": {"id": 2}, "op": "r", "source": {"ts_ms": 5}});
    assert_eq!(sh.push(&rec).unwrap(), PushOutcome::Appended);
    let b = sh.flush().unwrap().unwrap();
    let lsn = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(
        (0..4).map(|i| lsn.value(i)).collect::<Vec<_>>(),
        [0, 22487064, 22487216, 0]
    );
    // The time it was read is kept: only the version is the seed's.
    let ts = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(ts.value(0), 5);

    // MySQL: an empty file name, position 0, row 0.
    let spec = DatasetSpec::parse(
        r#"
dataset: orders
changes: { preset: debezium-mysql }
output: { format: iceberg, path: o, merge_on: [id] }
columns:
  - { name: id, type: int64 }
"#,
    )
    .unwrap();
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    for op in ["r", "u"] {
        let rec = json!({"before": null, "after": {"id": 1}, "op": op,
                         "source": {"file": "binlog.000003", "pos": 1554, "row": 2, "ts_ms": 5}});
        assert_eq!(sh.push(&rec).unwrap(), PushOutcome::Appended);
    }
    let b = sh.flush().unwrap().unwrap();
    let names: Vec<&str> = spec.columns.iter().map(|c| c.name.as_str()).collect();
    let at = |n: &str| names.iter().position(|c| *c == n).unwrap();
    let file = b
        .column(at("cdc_file"))
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let pos = b
        .column(at("cdc_pos"))
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let row = b
        .column(at("cdc_row"))
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!((file.value(0), pos.value(0), row.value(0)), ("", 0, 0));
    assert_eq!(
        (file.value(1), pos.value(1), row.value(1)),
        ("binlog.000003", 1554, 2)
    );

    // A spec that versions by a column of its own: a seed row takes that type's lowest.
    let spec = DatasetSpec::parse(
        r#"
dataset: orders
changes: { preset: debezium-postgres, order_by: [cdc_ts_ms] }
output: { format: iceberg, path: o, merge_on: [id] }
columns:
  - { name: id, type: int64 }
"#,
    )
    .unwrap();
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    let rec =
        json!({"before": null, "after": {"id": 1}, "op": "r", "source": {"lsn": 9, "ts_ms": 5}});
    assert_eq!(sh.push(&rec).unwrap(), PushOutcome::Appended);
    let b = sh.flush().unwrap().unwrap();
    let ts = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(ts.value(0), i64::MIN);
}

#[test]
fn a_change_versioned_like_a_seed_row_is_refused_not_lost() {
    // A tie with a snapshot row is stale, so a change at exactly the seed's version would lose
    // to one with nothing said. A custom string version can be "": refused, and counted.
    let spec = DatasetSpec::parse(
        r#"
dataset: orders
changes: { preset: debezium-postgres, order_by: [ver] }
output: { format: iceberg, path: o, merge_on: [id] }
columns:
  - { name: id, type: int64 }
  - { name: ver, type: string, from: $.ver }
"#,
    )
    .unwrap();
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    let rec = |op: &str, ver: &str| {
        json!({"before": null, "after": {"id": 1}, "op": op, "ver": ver,
               "source": {"lsn": 9, "ts_ms": 5}})
    };
    match sh.push(&rec("u", "")).unwrap() {
        PushOutcome::Rejected(why) => assert!(why.contains("snapshot rows"), "{why}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(sh.push(&rec("u", "a")).unwrap(), PushOutcome::Appended);
    // A snapshot row with any version of its own takes "": not refused.
    assert_eq!(sh.push(&rec("r", "z")).unwrap(), PushOutcome::Appended);

    // The preset's own column: an LSN of 0 never comes from Postgres, and is refused too.
    let spec = DatasetSpec::parse(
        r#"
dataset: orders
changes: { preset: debezium-postgres }
output: { format: iceberg, path: o, merge_on: [id] }
columns:
  - { name: id, type: int64 }
"#,
    )
    .unwrap();
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    let rec =
        json!({"before": {"id": 1}, "after": null, "op": "d", "source": {"lsn": 0, "ts_ms": 5}});
    assert!(matches!(
        sh.push(&rec).unwrap(),
        PushOutcome::Rejected(why) if why.contains("delete is versioned at the lowest")
    ));
}

#[test]
fn preset_lists_fill_one_by_one_and_flink_refuses_an_order_from_the_row() {
    // The spec's own delete list stays; the preset fills the lists it left empty.
    let spec = DatasetSpec::parse(
        r#"{"dataset":"t","changes":{"preset":"debezium-mysql","delete":["d","t"]},
            "output":{"format":"iceberg","path":"o","merge_on":["id"]}}"#,
    )
    .unwrap();
    let c = spec.changes.as_ref().unwrap();
    assert_eq!(c.kind_of(&json!("t")), Some(ChangeKind::Delete));
    assert_eq!(c.kind_of(&json!("c")), Some(ChangeKind::Insert));
    assert_eq!(c.kind_of(&json!("u")), Some(ChangeKind::Update));
    // A version read from a Flink `-D`'s row would be the live row's own: refused.
    let e = DatasetSpec::parse(
        r#"{"dataset":"t","changes":{"preset":"flink-cdc","order_by":["v"]},
            "output":{"format":"iceberg","path":"o","merge_on":["id"]}}"#,
    )
    .unwrap_err();
    assert!(e.to_string().contains("every delete would be stale"), "{e}");
    // From the envelope (the record's Kafka offset, which a `-D` has of its own): allowed.
    let spec = DatasetSpec::parse(
        r#"{"dataset":"t","source":{"kafka":{"brokers":["k:9092"],"topic":"orders",
              "metadata":{"offset":"kafka_offset"}}},
            "changes":{"preset":"flink-cdc","order_by":["kafka_offset"]},
            "columns":[{"name":"id","type":"int64"},
                       {"name":"kafka_offset","type":"int64","from":"$.kafka_offset"}],
            "output":{"format":"iceberg","path":"o","merge_on":["id"]}}"#,
    )
    .unwrap();
    assert!(spec.orders_by_kafka_offset());
}

#[test]
fn a_kafka_source_adds_the_fields_it_is_asked_for_and_says_when_it_orders_by_them() {
    let parse = |kafka: &str, rest: &str| {
        DatasetSpec::parse(&format!(
            r#"{{"dataset":"t","source":{{"kafka":{{"brokers":["k:9092"],"topic":"orders",{kafka}}}}},
                "output":{{"format":"iceberg","path":"o","merge_on":["id"]}}{rest}}}"#
        ))
    };
    let all = r#""metadata":{"partition":"p","offset":"o","key":"k","timestamp":"ts"}"#;
    let spec = parse(all, "").unwrap();
    let m = spec
        .source
        .kafka
        .as_ref()
        .unwrap()
        .metadata
        .as_ref()
        .unwrap();
    assert_eq!(
        m.fields(),
        [
            ("partition", "p"),
            ("offset", "o"),
            ("key", "k"),
            ("timestamp", "ts")
        ]
    );
    // Not ordered by the offset without `changes.order_by` naming it.
    assert!(!spec.orders_by_kafka_offset());

    for (metadata, says) in [
        (r#""metadata":{}"#, "names no field"),
        (r#""metadata":{"offset":"a.b"}"#, "letters, digits and `_`"),
        (r#""metadata":{"offset":"$o"}"#, "letters, digits and `_`"),
        (r#""metadata":{"offset":"1o"}"#, "not starting with a digit"),
        (r#""metadata":{"offset":"a b"}"#, "letters, digits and `_`"),
        (r#""metadata":{"offset":""}"#, "a field's name"),
        (r#""metadata":{"offset":"x","key":"x"}"#, "both name `x`"),
        (r#""metadata":{"headers":"h"}"#, "unknown field"),
    ] {
        let e = parse(metadata, "").unwrap_err().to_string();
        assert!(e.contains(says), "{metadata}: {e}");
    }

    // Ordered by the offset: through a declared column on the envelope, or, where the record
    // is the row, by its own name; not by a field of the row that has the same name.
    let changes = |extra: &str| {
        format!(r#","changes":{{"op":"op","insert":["c"],"update":["u"],"delete":["d"]{extra}}}"#)
    };
    let envelope = format!(
        r#"{},"columns":[{{"name":"id","type":"int64"}},{{"name":"v","type":"int64","from":"$.o"}}]"#,
        changes(r#","row":"after","order_by":["v"]"#)
    );
    assert!(parse(all, &envelope).unwrap().orders_by_kafka_offset());
    let bare = changes(r#","order_by":["o"]"#);
    assert!(parse(all, &bare).unwrap().orders_by_kafka_offset());
    let in_row = format!(
        r#"{},"columns":[{{"name":"id","type":"int64"}},{{"name":"o","type":"int64"}}]"#,
        changes(r#","row":"after","order_by":["o"]"#)
    );
    assert!(!parse(all, &in_row).unwrap().orders_by_kafka_offset());
    // A preset's row: a column of the offset field's name is read from that row, not the
    // record, so it is not the offset.
    let preset = r#","changes":{"preset":"debezium-postgres","order_by":["o"]},"columns":[{"name":"id","type":"int64"},{"name":"o","type":"int64","from":"$.o"}]"#.to_string();
    assert!(parse(all, &preset).unwrap().orders_by_kafka_offset());
    let mut built = parse(all, &preset).unwrap();
    let c = built.changes.as_mut().unwrap();
    c.row = None;
    built.columns[1].from = None;
    assert!(
        !built.orders_by_kafka_offset(),
        "a preset's spec built in code, its row not yet filled in"
    );

    // A changelog keeps every change: no `order_by` at all, Flink's or not.
    let e = DatasetSpec::parse(
        r#"{"dataset":"t","changes":{"preset":"flink-cdc","order_by":["v"]},
            "columns":[{"name":"v","type":"int64","from":"$.v"}],
            "output":{"format":"iceberg","path":"o","apply":"changelog"}}"#,
    )
    .unwrap_err();
    assert!(
        e.to_string()
            .contains("`changes.order_by` decides which change"),
        "{e}"
    );
    // A strict spec's unknown `order_by` column is said as that, before what it is read from.
    let e = DatasetSpec::parse(
        r#"{"dataset":"t","schema":"strict","changes":{"op":"op","insert":["c"],"update":["u"],
              "delete":["d"],"key_from":"before","order_by":["typo"]},
            "columns":[{"name":"id","type":"int64"}],
            "output":{"format":"iceberg","path":"o","merge_on":["id"]}}"#,
    )
    .unwrap_err();
    assert!(e.to_string().contains("is not a declared column"), "{e}");
}

#[test]
fn a_spec_built_in_code_expands_its_preset_too() {
    let changes = ChangesSpec {
        preset: Some(ChangesPreset::FlinkCdc),
        op: String::new(),
        insert: vec![],
        update: vec![],
        delete: vec![],
        skip: vec![],
        row: None,
        key_from: None,
        order_by: vec![],
        tombstone_retention: None,
    };
    let cols = vec![ColumnSpec {
        name: "id".into(),
        from: None,
        ty: ColumnType::Int64,
        transform: None,
        required: false,
        default: None,
    }];
    let mut sh = Shaper::new(cols, false)
        .unwrap()
        .with_changes(&changes, ApplyMode::Upsert, &["id".to_string()])
        .unwrap();
    assert_eq!(
        sh.push(&json!({"op": "+I", "data": {"id": 1}})).unwrap(),
        PushOutcome::Appended
    );
    assert_eq!(
        sh.push(&json!({"op": "-U", "data": {"id": 1}})).unwrap(),
        PushOutcome::Skipped
    );
}

#[test]
fn a_tombstone_retention_under_an_hour_is_refused() {
    let spec = |r: &str| {
        DatasetSpec::parse(&format!(
            r#"{{"dataset":"t","changes":{{"op":"op","insert":["c"],"delete":["d"],"order_by":["v"],"tombstone_retention":"{r}"}},"output":{{"format":"iceberg","path":"o","merge_on":["id"]}}}}"#
        ))
    };
    assert!(spec("1h").is_ok());
    let e = spec("59m").unwrap_err().to_string();
    assert!(e.contains("the least is 1h"), "{e}");
}

#[test]
fn a_float32_rule_judges_the_float_written_not_the_double_read() {
    // 0.1000000016 is written as the `float` nearest it, 0.1's, which the bound is read as too:
    // a rule's bound becomes a cell through `coerce_value` (`quality.rs`, the rule's `cell`), the
    // coercion a value goes through, so `max: 0.1` on a `float32` column is `f64::from(0.1f32)`.
    let spec = DatasetSpec::parse(
        r#"{"dataset":"t","schema":"strict","columns":[{"name":"id","type":"int64"},
                                                    {"name":"w","type":"float32"}],
            "quality":[{"rule":"range","column":"w","max":0.1},
                       {"rule":"unique","columns":["w"]}],
            "output":{"format":"iceberg","path":"o"}}"#,
    )
    .unwrap();
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    for (id, w) in [(1, 0.1), (2, 0.100_000_001_6)] {
        assert_eq!(
            sh.push(&json!({"id": id, "w": w})).unwrap(),
            PushOutcome::Appended
        );
    }
    let r = sh.quality_report().unwrap();
    let failed: Vec<(&str, u64)> = r
        .rules
        .iter()
        .map(|r| (r.name.as_str(), r.failed))
        .collect();
    // In range, as written; and one value twice, as written.
    assert_eq!(failed, [("range(w)", 0), ("unique(w)", 1)]);
    let batch = sh.flush().unwrap().unwrap();
    let w = batch
        .column(1)
        .as_any()
        .downcast_ref::<arrow_array::Float32Array>()
        .unwrap();
    assert_eq!((w.value(0), w.value(1)), (0.1f32, 0.1f32));
}

#[test]
fn quality_rules_read_the_row_as_written_and_a_delete_writes_none() {
    let spec = DatasetSpec::parse(
        r#"{"dataset":"t","changes":{"op":"op","insert":["c"],"update":["u"],"delete":["d"],
              "row":"after","key_from":"before"},
            "columns":[{"name":"id","type":"int64"},
                       {"name":"amount","type":"int64","transform":"trim"},
                       {"name":"status","type":"string"}],
            "quality":[{"rule":"range","column":"amount","min":0,"policy":"quarantine"},
                       {"rule":"not_null","column":"status"}],
            "output":{"format":"iceberg","path":"o","merge_on":["id"]}}"#,
    )
    .unwrap();
    let mut sh = Shaper::from_spec(&spec, &[]).unwrap();
    // As written: `" 5 "` trimmed and coerced is 5, in range.
    let ok = json!({"op": "c", "after": {"id": 1, "amount": " 5 ", "status": "new"}});
    assert_eq!(sh.push(&ok).unwrap(), PushOutcome::Appended);
    let below = json!({"op": "u", "after": {"id": 1, "amount": -1, "status": "new"}});
    match sh.push(&below).unwrap() {
        PushOutcome::Rejected(why) => assert!(why.contains("range(amount)"), "{why}"),
        other => panic!("not quarantined: {other:?}"),
    }
    // A delete carries its key alone, and writes no row: no rule reads it.
    let delete = json!({"op": "d", "before": {"id": 1}});
    assert_eq!(sh.push(&delete).unwrap(), PushOutcome::Appended);
    let r = sh.quality_report().unwrap();
    assert_eq!(
        (r.rows_checked, r.rows_failed, r.rows_quarantined),
        (2, 1, 1)
    );
    assert_eq!(
        r.rules[1].failed, 0,
        "the delete's null status was not read"
    );
}

#[test]
fn a_sync_block_needs_a_feed_a_seeding_preset_a_keyed_table_and_a_seed_table() {
    let spec = |extra: &str, changes: &str, output: &str| {
        format!(
            "dataset: orders\nsource: {{ kafka: {{ brokers: [b:9092], topic: t }} }}\n{changes}\
             sync:\n  seed:\n    postgres: {{ url: 'postgres://u@127.0.0.1/db', table: orders{extra} }}\n\
             output: {output}\n"
        )
    };
    let good_changes = "changes: { preset: debezium-postgres }\n";
    let good_output = "{ format: iceberg, path: t, merge_on: [id] }";
    let check = |yaml: String| DatasetSpec::decode(&yaml).and_then(|s| s.validate());
    check(spec("", good_changes, good_output)).unwrap();
    let refused = |yaml: String, why: &str| {
        let e = check(yaml).unwrap_err().to_string();
        assert!(e.contains(why), "{e}");
    };
    refused(
        spec(", cursor: updated_at", good_changes, good_output),
        "by its primary key",
    );
    refused(
        spec("", "", good_output),
        "changes.preset: debezium-postgres",
    );
    refused(
        spec("", "changes: { preset: flink-cdc }\n", good_output),
        "changes.preset: debezium-postgres",
    );
    refused(
        spec("", good_changes, "{ format: iceberg, path: t }"),
        "output.merge_on",
    );
    let no_feed = spec("", good_changes, good_output)
        .replace("source: { kafka: { brokers: [b:9092], topic: t } }\n", "");
    refused(no_feed, "must be a topic");
    // A log (`source.log`) is a feed too, followed as a topic is: its position kind is `log`.
    let log = spec("", good_changes, good_output).replace(
        "source: { kafka: { brokers: [b:9092], topic: t } }\n",
        "source: { log: { path: /var/lib/shapeshift/spool/orders/log } }\n",
    );
    let decoded = DatasetSpec::decode(&log).unwrap();
    decoded.validate().unwrap();
    assert_eq!(decoded.feed_kind(), "log");
    assert_eq!(
        DatasetSpec::decode(&spec("", good_changes, good_output))
            .unwrap()
            .feed_kind(),
        "kafka"
    );
    let bad_chunk = spec("", good_changes, good_output)
        .replace("table: orders }\n", "table: orders }\n    chunk: 0\n");
    refused(bad_chunk, "at least 1");
    let level =
        spec("", good_changes, good_output).replace("sync:\n", "sync:\n  level_within: soon\n");
    refused(level, "sync.level_within");

    // A MySQL seed, with the MySQL preset (its seed rows are older than every binlog change).
    let mysql = |changes: &str| {
        spec("", changes, good_output).replace(
            "postgres: { url: 'postgres://u@127.0.0.1/db', table: orders }",
            "mysql: { url: 'mysql://u@127.0.0.1/db', table: orders }",
        )
    };
    check(mysql("changes: { preset: debezium-mysql }\n")).unwrap();
    // The preset is the seed's database's, each way round.
    refused(mysql(good_changes), "changes.preset: debezium-mysql");
    refused(
        spec("", "changes: { preset: debezium-mysql }\n", good_output),
        "changes.preset: debezium-postgres",
    );
    // One seed, of one database; a replication slot is Postgres's.
    let both = spec("", good_changes, good_output).replace(
        "    postgres: {",
        "    mysql: { url: 'mysql://u@127.0.0.1/db', table: orders }\n    postgres: {",
    );
    refused(both, "not both");
    let slot = mysql("changes: { preset: debezium-mysql }\n")
        .replace("sync:\n", "sync:\n  slot: { name: debezium }\n");
    refused(slot, "Postgres's");
    let neither = spec("", good_changes, good_output).replace(
        "  seed:\n    postgres: { url: 'postgres://u@127.0.0.1/db', table: orders }\n",
        "  seed: { chunk: 10 }\n",
    );
    refused(neither, "`seed.postgres` or `seed.mysql`");
    // A MySQL seed may be told it may read a replica; a Postgres seed checks its standby itself.
    let replica = |s: String| s.replace("  seed:\n", "  seed:\n    from_replica: true\n");
    let from =
        DatasetSpec::decode(&replica(mysql("changes: { preset: debezium-mysql }\n"))).unwrap();
    from.validate().unwrap();
    assert!(from.sync.unwrap().seed.from_replica);
    refused(
        replica(spec("", good_changes, good_output)),
        "`seed.from_replica` is for a MySQL seed",
    );
    // Each preset's name is the one a spec writes.
    for p in [
        crate::changes::ChangesPreset::DebeziumPostgres,
        crate::changes::ChangesPreset::DebeziumMysql,
        crate::changes::ChangesPreset::FlinkCdc,
    ] {
        assert_eq!(
            serde_json::to_value(p).unwrap(),
            serde_json::json!(p.name())
        );
    }
}

#[test]
fn an_overwrite_of_partitions_is_an_iceberg_write_of_rows_one_run_read() {
    let check = |yaml: &str| DatasetSpec::decode(yaml).and_then(|s| s.validate());
    let ok = "dataset: e\noutput: { format: iceberg, path: t, partition_by: [day], overwrite: \
              partitions }\n";
    let s = DatasetSpec::decode(ok).unwrap();
    assert_eq!(s.output.overwrite, Some(crate::OverwriteMode::Partitions));
    s.validate().unwrap();
    for (yaml, why) in [
        (
            "dataset: e\noutput: { format: parquet, path: t.parquet, overwrite: partitions }\n",
            "only to Iceberg",
        ),
        (
            "dataset: e\noutput: { format: iceberg, path: t, merge_on: [id], overwrite: \
             partitions }\n",
            "use one or the other",
        ),
        (
            "dataset: e\nsource: { http: { url: 'https://example.com/x' } }\noutput: { format: \
             iceberg, path: t, overwrite: partitions }\n",
            "a pulled source",
        ),
        (
            "dataset: e\nsource: { log: { path: l } }\noutput: { format: iceberg, path: t, \
             overwrite: partitions }\n",
            "a pulled source",
        ),
        (
            "dataset: e\noutput: { format: iceberg, path: t, overwrite: everything }\n",
            "unknown variant",
        ),
    ] {
        let e = check(yaml).unwrap_err().to_string();
        assert!(e.contains(why), "{yaml}: {e}");
    }
}

#[test]
fn every_transform_is_named_in_a_spec_as_it_prints() {
    // The enum, its serde names, `ALL` and `as_str` come from one list (`transforms!`): each
    // reads back as itself by the name it prints as, and no two share a name.
    let mut names = std::collections::HashSet::new();
    for t in Transform::ALL {
        assert_eq!(serde_json::to_value(t).unwrap(), json!(t.as_str()));
        let read: Transform = serde_json::from_value(json!(t.as_str())).unwrap();
        assert_eq!(read, t);
        assert!(names.insert(t.as_str()), "{} twice", t.as_str());
    }
    assert_eq!(names.len(), Transform::ALL.len());
}

#[test]
fn an_epoch_transform_reads_a_count_as_the_instant_it_is() {
    let at = |t: Transform, v: serde_json::Value| t.apply(v);
    // Each unit, to its own precision.
    assert_eq!(
        at(Transform::EpochS, json!(1_700_000_000)),
        json!("2023-11-14T22:13:20Z")
    );
    assert_eq!(
        at(Transform::EpochMs, json!(1_700_000_000_123i64)),
        json!("2023-11-14T22:13:20.123Z")
    );
    assert_eq!(
        at(Transform::EpochUs, json!(1_700_000_000_123_456i64)),
        json!("2023-11-14T22:13:20.123456Z")
    );
    assert_eq!(
        at(Transform::EpochNs, json!(1_700_000_000_123_456_789i64)),
        json!("2023-11-14T22:13:20.123456789Z")
    );
    // Before the epoch; a float; a count past i64 in a u64.
    assert_eq!(
        at(Transform::EpochS, json!(-1)),
        json!("1969-12-31T23:59:59Z")
    );
    assert_eq!(
        at(Transform::EpochS, json!(1.5)),
        json!("1970-01-01T00:00:01.500Z")
    );
    // A float by the digits it prints as, as `time.time()` gives one: scaled in binary,
    // `1700000000.123` is 1700000000122999808 ns, a microsecond early once a timestamp holds it.
    assert_eq!(
        at(Transform::EpochS, json!(1_700_000_000.123)),
        json!("2023-11-14T22:13:20.123Z")
    );
    assert_eq!(
        at(Transform::EpochS, json!(1_700_000_000.123456)),
        json!("2023-11-14T22:13:20.123456Z")
    );
    assert_eq!(
        at(Transform::EpochMs, json!(-0.5)),
        json!("1969-12-31T23:59:59.999500Z")
    );
    assert_eq!(
        at(Transform::EpochNs, json!(u64::MAX)),
        json!("2554-07-21T23:34:33.709551615Z")
    );
    // A string holding a number, as CSV, TSV and XML give one: read exactly, its fraction
    // in the same unit, to a nanosecond.
    assert_eq!(
        at(Transform::EpochS, json!("1700000000")),
        json!("2023-11-14T22:13:20Z")
    );
    assert_eq!(
        at(Transform::EpochS, json!("1700000000.25")),
        json!("2023-11-14T22:13:20.250Z")
    );
    assert_eq!(
        at(Transform::EpochS, json!("-0.5")),
        json!("1969-12-31T23:59:59.500Z")
    );
    assert_eq!(
        at(Transform::EpochS, json!("+3")),
        json!("1970-01-01T00:00:03Z")
    );
    assert_eq!(
        at(Transform::EpochS, json!(".5")),
        json!("1970-01-01T00:00:00.500Z")
    );
    assert_eq!(
        at(Transform::EpochMs, json!("1.5")),
        json!("1970-01-01T00:00:00.001500Z")
    );
    assert_eq!(
        at(Transform::EpochS, json!("0.1234567891")),
        json!("1970-01-01T00:00:00.123456789Z")
    );
    assert_eq!(
        at(Transform::EpochNs, json!("7.9")),
        json!("1970-01-01T00:00:00.000000007Z")
    );
    // Finer than a nanosecond goes to the earlier one, before the epoch too.
    assert_eq!(
        at(Transform::EpochS, json!("-0.1234567891")),
        json!("1969-12-31T23:59:59.876543210Z")
    );
    assert_eq!(
        at(Transform::EpochS, json!("-0.1234567890")),
        json!("1969-12-31T23:59:59.876543211Z")
    );
    assert_eq!(
        at(Transform::EpochNs, json!("-7.9")),
        json!("1969-12-31T23:59:59.999999992Z")
    );
    // The years 1 to 9999, and no further: past them, a count is its own text.
    assert_eq!(
        at(Transform::EpochS, json!(-62_135_596_800i64)),
        json!("0001-01-01T00:00:00Z")
    );
    assert_eq!(
        at(Transform::EpochS, json!(253_402_300_799i64)),
        json!("9999-12-31T23:59:59Z")
    );
    assert_eq!(
        at(Transform::EpochMs, json!(253_402_300_799_999i64)),
        json!("9999-12-31T23:59:59.999Z")
    );
    let huge = json!(1e300).to_string();
    for (t, past, text) in [
        (Transform::EpochS, json!(253_402_300_800i64), "253402300800"),
        (Transform::EpochS, json!(-62_135_596_801i64), "-62135596801"),
        (Transform::EpochS, json!(u64::MAX), "18446744073709551615"),
        // As serde_json prints it (`1e+300`).
        (Transform::EpochS, json!(1e300), huge.as_str()),
        (Transform::EpochMs, json!(i64::MIN), "-9223372036854775808"),
    ] {
        assert_eq!(at(t, past), json!(text), "{t:?}");
    }
    for past in ["253402300800", "99999999999999999999999", "-62135596800.5"] {
        assert_eq!(at(Transform::EpochS, json!(past)), json!(past));
    }
    // What is no count passes through: an instant already written, text, and the rest.
    for v in [
        json!("2023-11-14T22:13:20Z"),
        json!(""),
        json!("-"),
        json!("."),
        json!("1e9"),
        json!(" 12"),
        json!("12a"),
        json!(true),
        json!(null),
        json!({"s": 1}),
        json!([1]),
    ] {
        assert_eq!(at(Transform::EpochMs, v.clone()), v);
    }
}

#[test]
fn an_epoch_column_holds_the_instant_and_one_past_its_years_is_refused() {
    let col = |name: &str, ty, transform| ColumnSpec {
        name: name.into(),
        from: None,
        ty,
        transform: Some(transform),
        required: false,
        default: None,
    };
    let cols = vec![
        col("at", ColumnType::TimestampTz, Transform::EpochS),
        col("day", ColumnType::Date, Transform::EpochMs),
        col("ns", ColumnType::Timestamp, Transform::EpochNs),
        col("text", ColumnType::String, Transform::EpochUs),
    ];
    let mut sh = Shaper::new(cols.clone(), true).unwrap();
    let r = json!({
        "at": 1_700_000_000,
        "day": "1700000000000",
        "ns": 1_700_000_000_123_456_789i64,
        "text": 1_500_000,
    });
    assert_eq!(sh.push(&r).unwrap(), PushOutcome::Appended);
    assert_eq!(sh.push(&json!({"ns": -1})).unwrap(), PushOutcome::Appended);
    assert_eq!(
        sh.push(&json!({"at": 1_700_000_000.123})).unwrap(),
        PushOutcome::Appended
    );
    let batch = sh.flush().unwrap().unwrap();
    let ts = |i: usize| {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(0)
    };
    // Seconds, not the milliseconds an integer under a timestamp column is read as.
    assert_eq!(ts(0), 1_700_000_000_000_000);
    // A float count lands on the microsecond it says.
    let at = batch
        .column(0)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(at.value(2), 1_700_000_000_123_000);
    let day = batch
        .column(1)
        .as_any()
        .downcast_ref::<Date32Array>()
        .unwrap()
        .value(0);
    assert_eq!(day, 19_675);
    // A nanosecond count keeps the microseconds a timestamp holds: the finer digits are
    // dropped toward the earlier microsecond, before the epoch too.
    assert_eq!(ts(2), 1_700_000_000_123_456);
    let ns = batch
        .column(2)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(ns.value(1), -1);
    let text = batch
        .column(3)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .value(0)
        .to_string();
    assert_eq!(text, "1970-01-01T00:00:01.500Z");
    // Past the year 9999: refused as no timestamp, never read as milliseconds.
    let e = sh
        .push(&json!({"at": 253_402_300_800i64}))
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("column `at`: string \"253402300800\" is not an RFC3339 timestamp"),
        "{e}"
    );
    // A spec names them as it names the others.
    let spec = DatasetSpec::parse(
        "dataset: t\noutput: { format: parquet, path: o }\ncolumns:\n  \
         - { name: at, type: timestamptz, transform: epoch_s }\n  \
         - { name: ns, type: timestamp, transform: epoch_ns }\n",
    )
    .unwrap();
    assert_eq!(spec.columns[0].transform, Some(Transform::EpochS));
    assert_eq!(spec.columns[1].transform, Some(Transform::EpochNs));
}

#[test]
fn a_columns_default_fills_a_missing_or_null_value() {
    let col = |name: &str, ty, transform, required, default| ColumnSpec {
        name: name.into(),
        from: None,
        ty,
        transform,
        required,
        default: Some(default),
    };
    let cols = vec![
        col("shard", ColumnType::String, None, false, json!("")),
        col("n", ColumnType::Int64, None, true, json!(0)),
        // Its null, `empty_to_null`'s among them, takes the default.
        col(
            "tag",
            ColumnType::String,
            Some(Transform::EmptyToNull),
            false,
            json!("none"),
        ),
        // Coerced as any value is: text to an instant, a number to text.
        col(
            "at",
            ColumnType::TimestampTz,
            None,
            false,
            json!("1970-01-01T00:00:01Z"),
        ),
        col("code", ColumnType::String, None, false, json!(7)),
    ];
    let mut sh = Shaper::new(cols.clone(), true).unwrap();
    for r in [
        json!({}),
        json!({"shard": null, "n": null, "tag": "", "at": null, "code": null}),
        json!({"shard": "a", "n": 5, "tag": "x", "at": "1970-01-01T00:00:02Z", "code": "q"}),
    ] {
        // `n` is required, and its default answers for it.
        assert_eq!(sh.push(&r).unwrap(), PushOutcome::Appended, "{r}");
    }
    let batch = sh.flush().unwrap().unwrap();
    let strs = |i: usize| -> Vec<Option<std::string::String>> {
        let a = batch
            .column(i)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        a.iter().map(|v| v.map(str::to_string)).collect()
    };
    let some = |v: &[&str]| -> Vec<Option<std::string::String>> {
        v.iter().map(|s| Some(s.to_string())).collect()
    };
    assert_eq!(strs(0), some(&["", "", "a"]));
    let n = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(n.iter().collect::<Vec<_>>(), [Some(0), Some(0), Some(5)]);
    assert_eq!(strs(2), some(&["none", "none", "x"]));
    let at = batch
        .column(3)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(
        at.iter().collect::<Vec<_>>(),
        [Some(1_000_000), Some(1_000_000), Some(2_000_000)]
    );
    assert_eq!(strs(4), some(&["7", "7", "q"]));
    // A value present but no fit is not replaced: the schema mode decides it.
    let e = sh.push(&json!({"n": "five"})).unwrap_err().to_string();
    assert!(
        e.contains("column `n`: string \"five\" is not an int64"),
        "{e}"
    );
    let mut lenient = Shaper::new(cols.clone(), false).unwrap();
    assert!(matches!(
        lenient.push(&json!({"n": "five"})).unwrap(),
        PushOutcome::Rejected(_)
    ));
    // Under `infer`, an optional column writes it as null, as it would with no default.
    assert_eq!(
        lenient.push(&json!({"n": 1, "at": "soon"})).unwrap(),
        PushOutcome::Appended
    );
    let kept = lenient.flush().unwrap().unwrap();
    assert!(kept.column(3).is_null(0), "a bad value is not the default");
    // The missing `shard` beside it still takes its default.
    let shard = kept
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!((shard.is_null(0), shard.value(0)), (false, ""));
    // A default that does not fit its column is refused before a row is read: when a spec
    // is read, and when a shaper is built from columns in code.
    let mut bad = cols[1].clone();
    bad.default = Some(json!("zero"));
    let e = Shaper::new(vec![bad], false).err().unwrap().to_string();
    assert!(
        e.contains("column `n`: its default \"zero\" is no int64: string \"zero\" is not an int64"),
        "{e}"
    );
    let e = DatasetSpec::parse(
        "dataset: t\noutput: { format: parquet, path: o }\ncolumns:\n  \
         - { name: at, type: date, default: soon }\n",
    )
    .unwrap_err()
    .to_string();
    assert!(
        e.contains("column `at`: its default \"soon\" is no date"),
        "{e}"
    );
    // A spec names it; `default: null` is no default.
    let spec = DatasetSpec::parse(
        "dataset: t\noutput: { format: parquet, path: o }\ncolumns:\n  \
         - { name: shard, type: string, default: \"\" }\n  \
         - { name: n, type: int64, default: null }\n",
    )
    .unwrap();
    assert_eq!(spec.columns[0].default, Some(json!("")));
    assert_eq!(spec.columns[1].default, None);
}

#[test]
fn a_quality_rule_sees_a_columns_default() {
    let cols = vec![ColumnSpec {
        name: "shard".into(),
        from: None,
        ty: ColumnType::String,
        transform: None,
        required: false,
        default: Some(json!("main")),
    }];
    let rules: Vec<QualityRule> =
        serde_json::from_value(json!([{"rule": "not_null", "column": "shard"}])).unwrap();
    let mut sh = Shaper::new(cols, false)
        .unwrap()
        .with_quality(&rules, &[])
        .unwrap();
    assert_eq!(sh.push(&json!({})).unwrap(), PushOutcome::Appended);
    let report = sh.quality_report().unwrap();
    let rule = &serde_json::to_value(&report).unwrap()["rules"][0];
    assert_eq!(rule["failed"], json!(0), "{rule}");
    assert_eq!(rule["checked"], json!(1), "{rule}");
}

#[test]
fn every_file_a_pulled_source_names_is_a_file_field() {
    // A tripwire, not a proof: a field of the spec's structs (`pull.rs`, `spec.rs`) whose name
    // says it holds a file (`…_file`, `…_path`, `…_dir`, `…_cert`, `…_key`, `…_keytab`,
    // `…_pem`), `pub` or `pub(crate)`. The console holds each `file_fields` lists to its
    // directories, so a new such field fails here until `file_fields` lists it (or it is shown
    // not to be a file a pulled source reads) and this list names it. A file field named
    // otherwise, or declared outside these two files, it does not see.
    let mut found = Vec::new();
    for (file, text) in [
        ("pull.rs", include_str!("pull.rs")),
        ("spec.rs", include_str!("spec.rs")),
    ] {
        found.extend(file_named_fields(file, text));
    }
    found.sort();
    // The files a pulled source reads: `file_fields` lists each (checked below).
    let pulled = [
        "pull.rs: DbSourceSpec.ca_file",
        "pull.rs: KafkaRegistry.ca_file",
        "pull.rs: KafkaTls.ca_file",
    ];
    // Named as files, but none a pulled source reads: `source.log` is refused by the console,
    // which reads no log; `output.path` the console sets itself; `source.path` is a file
    // dataset's input, not a pulled source's.
    let not_pulled = [
        "pull.rs: LogSourceSpec.path",
        "spec.rs: OutputSpec.path",
        "spec.rs: SourceSpec.path",
    ];
    let mut known: Vec<&str> = pulled.iter().chain(&not_pulled).copied().collect();
    known.sort();
    assert_eq!(
        found, known,
        "a field named as a file is in neither list: a file a pulled source reads goes in \
         `pulled` and in `SourceSpec::file_fields`; any other in `not_pulled`, with why"
    );
    // And each is listed where it is set.
    let source = |yaml: &str| {
        DatasetSpec::parse(&format!(
            "dataset: d\nsource:\n{yaml}output: {{ format: iceberg, path: t }}\n"
        ))
        .unwrap()
        .source
    };
    let kafka = source(
        "  kafka:\n    brokers: [b:9092]\n    topic: t\n    format: avro\n    tls: { ca_file: a.pem }\n    registry: { url: 'https://r:8081', ca_file: b.pem }\n",
    );
    assert_eq!(
        kafka.file_fields(),
        [
            ("source.kafka.tls.ca_file".to_string(), "a.pem".to_string()),
            (
                "source.kafka.registry.ca_file".to_string(),
                "b.pem".to_string()
            ),
        ]
    );
    for kind in ["mysql", "postgres"] {
        let db = source(&format!(
            "  {kind}:\n    url: {kind}://app@db/shop\n    table: orders\n    cursor: id\n    strict: true\n    ca_file: c.pem\n"
        ));
        assert_eq!(
            db.file_fields(),
            [(format!("source.{kind}.ca_file"), "c.pem".to_string())]
        );
    }
}

/// The fields of `text`'s structs whose names say they hold a file, `pub` or `pub(crate)`, as
/// `<file>: <struct>.<field>`.
fn file_named_fields(file: &str, text: &str) -> Vec<String> {
    const SUFFIXES: [&str; 7] = ["_file", "_path", "_dir", "_cert", "_key", "_keytab", "_pem"];
    const NAMES: [&str; 4] = ["file", "path", "cert", "keytab"];
    let mut found = Vec::new();
    let mut item = "";
    // Inside a struct's body: from its `struct … {` line to the `}` at the struct's own
    // indentation. Its fields are read whatever their visibility (`pub`, `pub(…)` or none:
    // serde fills a private one as well); a line outside one (a function's parameters, a
    // `let`) is never taken for a field. Not seen: a struct whose `{` is on a later line (after
    // a `where`), and an enum variant's fields; the spec's types have neither today.
    let mut body: Option<usize> = None;
    for line in text.lines() {
        let l = line.trim_start();
        let indent = line.len() - l.len();
        // `pub`, or `pub(` anything `)`, before the item or the field.
        let bare = match l.strip_prefix("pub(") {
            Some(rest) => rest.split_once(") ").map_or(l, |(_, after)| after),
            None => l.strip_prefix("pub ").unwrap_or(l),
        };
        if let Some(rest) = bare.strip_prefix("struct ") {
            item = rest
                .split(|c: char| !c.is_alphanumeric() && c != '_')
                .next()
                .unwrap_or("");
            body = rest.trim_end().ends_with('{').then_some(indent);
        } else if body == Some(indent) && l.starts_with('}') {
            body = None;
        } else if let Some((name, _)) = bare.split_once(':').filter(|_| body.is_some()) {
            if !name.contains(' ')
                && (NAMES.contains(&name) || SUFFIXES.iter().any(|s| name.ends_with(s)))
            {
                found.push(format!("{file}: {item}.{name}"));
            }
        }
    }
    found
}

#[test]
fn the_file_field_tripwire_sees_every_field_of_a_struct_and_every_file_like_name() {
    let text = "pub struct Tls {\n    #[serde(default)]\n    pub(crate) client_key: Option<String>,\n    pub key: Option<String>,\n    pub keys: bool,\n    pub ca_file: Option<String>,\n    /// path: a doc line\n    path: String,\n    pub(super) cert: String,\n    pub(in crate::spec) keytab: String,\n    map: std::collections::BTreeMap<\n        String,\n        u8,\n    >,\n    pem_file: String,\n    sizes: [u8; {\n        8\n    }],\n    ca_path: String,\n}\npub fn local_path(\n    ca_file: &str,\n) -> String {\n    let key_path: &str = ca_file;\n}\nstruct Unit;\n    cert: u8,\n";
    assert_eq!(
        file_named_fields("x.rs", text),
        [
            "x.rs: Tls.client_key",
            "x.rs: Tls.ca_file",
            "x.rs: Tls.path",
            "x.rs: Tls.cert",
            "x.rs: Tls.keytab",
            "x.rs: Tls.pem_file",
            "x.rs: Tls.ca_path"
        ]
    );
}
