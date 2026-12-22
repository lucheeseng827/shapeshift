"""The Protobuf registry fixtures: records framed by Confluent's own Python serializer.

Each message is built with the classes protoc generates for `order.proto` and `legacy.proto`
and serialized by `confluent_kafka`'s `ProtobufSerializer` against its in-memory registry, so
the framing (the zero byte, the schema's id, then the message indexes) is the serializer's.
The schemas get the ids the tests give them:

    5 acme/money.proto (a reference: subject `acme/money.proto`, version 1)
    6 order.proto      7 legacy.proto

(1 to 4 are the Avro and JSON Schema fixtures, so four placeholders are registered first.)

`protobuf-expected.json` holds what Google's own parser reads from each record's bytes, by
`json_format.MessageToDict` with the field names as the file gives them and every field
without presence printed, then put as this reader writes it: a 64-bit integer as a number, not
text; an open enum's unknown number as text; a float that is no number (NaN, an infinity) as
null; and each absent field with presence, which the JSON mapping leaves out, as null.

Run from this directory, with grpcio-tools and confluent-kafka (2.16, with its
`schemaregistry` and `protobuf` extras) installed:

    python write_protobuf.py
"""

import importlib
import importlib.resources
import json
import math
import struct
import sys
import tempfile

from grpc_tools import protoc

from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.protobuf import ProtobufSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from google.protobuf import json_format
from google.protobuf.descriptor import FieldDescriptor

LONGS = {
    FieldDescriptor.TYPE_INT64,
    FieldDescriptor.TYPE_UINT64,
    FieldDescriptor.TYPE_SINT64,
    FieldDescriptor.TYPE_FIXED64,
    FieldDescriptor.TYPE_SFIXED64,
}
FLOATS = {FieldDescriptor.TYPE_DOUBLE, FieldDescriptor.TYPE_FLOAT}


def compile_protos():
    out = tempfile.mkdtemp()
    for proto in ["acme/money.proto", "order.proto", "legacy.proto"]:
        include = importlib.resources.files("grpc_tools") / "_proto"
        if protoc.main(["protoc", "-I.", f"-I{include}", f"--python_out={out}", proto]) != 0:
            sys.exit(f"protoc failed on {proto}")
    sys.path.insert(0, out)
    return importlib.import_module("order_pb2"), importlib.import_module("legacy_pb2")


def as_this_reader_writes(desc, value):
    """Google's JSON for a message of `desc`, put as this reader writes it."""
    full = desc.full_name
    if full in ("google.protobuf.Timestamp", "google.protobuf.Duration"):
        return value
    if full in ("google.protobuf.Struct", "google.protobuf.Value", "google.protobuf.ListValue"):
        return no_number_is_null(value)
    if full in ("google.protobuf.Int64Value", "google.protobuf.UInt64Value"):
        return int(value)
    if full.startswith("google.protobuf.") and full.endswith("Value"):
        return value
    out = {}
    for f in desc.fields:
        if f.name not in value:
            assert f.has_presence, f"{full}.{f.name} printed as absent"
            out[f.name] = None
            continue
        v = value[f.name]
        if f.message_type is not None and f.message_type.GetOptions().map_entry:
            vf = f.message_type.fields_by_name["value"]
            out[f.name] = {k: one(vf, x) for k, x in v.items()}
        elif f.is_repeated:
            out[f.name] = [one(f, x) for x in v]
        else:
            out[f.name] = one(f, v)
    return out


def one(f, v):
    if f.type == FieldDescriptor.TYPE_MESSAGE:
        return as_this_reader_writes(f.message_type, v)
    if f.type in LONGS:
        return int(v)
    if f.type == FieldDescriptor.TYPE_ENUM and isinstance(v, int):
        return str(v)
    if f.type in FLOATS:
        return no_number_is_null(v)
    return v


def no_number_is_null(v):
    if isinstance(v, str) and v in ("NaN", "Infinity", "-Infinity"):
        return None
    if isinstance(v, float) and not math.isfinite(v):
        return None
    if isinstance(v, dict):
        return {k: no_number_is_null(x) for k, x in v.items()}
    if isinstance(v, list):
        return [no_number_is_null(x) for x in v]
    return v


def message_indexes(framed):
    """The framed record's message indexes, and where its message begins."""
    at = 5

    def varint():
        nonlocal at
        shift = result = 0
        while True:
            b = framed[at]
            at += 1
            result |= (b & 0x7F) << shift
            shift += 7
            if not b & 0x80:
                return (result >> 1) ^ -(result & 1)

    n = varint()
    return ([0] if n == 0 else [varint() for _ in range(n)]), at


def main():
    order_pb2, legacy_pb2 = compile_protos()
    registry = SchemaRegistryClient.new_client({"url": "mock://fixtures"})
    for i in range(4):
        registry.register_schema(f"placeholder-{i}", Schema(f'{{"type":"fixed","name":"p{i}","size":{i + 1}}}', "AVRO"))

    def serializer(cls):
        return ProtobufSerializer(cls, registry, {"use.deprecated.format": False})

    Order, Refund, Event = order_pb2.Order, order_pb2.Refund, legacy_pb2.Event
    Money = importlib.import_module("acme.money_pb2").Money

    full = Order(
        id=-42,
        sku="S-1",
        qty=0,
        status=Order.SHIPPED,
        counts={"pens": 3, "ink": 9_007_199_254_740_993},
        lines=[
            Order.Line(sku="pen", price=Money(currency="EUR", units=2, nanos=500_000_000), bins=[1, 300]),
            Order.Line(sku="ink"),
        ],
        took={"seconds": 1, "nanos": 500_000_000},
        note_id={"value": -7},
        card="4111",
        blob=b"\xff\x00raw",
        delta=-2,
        ratio=0.25,
        weight=0.1,
        rush=True,
        big=2**64 - 1,
        offset=-3600,
        by_bin={7: Order.Line(sku="seven")},
        huge=2**63 + 5,
    )
    full.placed_at.FromNanoseconds(1_700_000_000_000_000_005)
    full.extra.update({"gift": True, "tags": ["a", 1.5, None], "box": {"w": 2}})
    full.any.string_value = "anything"

    sparse = Order(id=1, voucher=Money(currency="USD", units=10), ratio=float("inf"))
    sparse.status = 7  # an open enum's number no value names
    sparse.any.null_value = 0

    line = Order.Line(sku="loose", bins=[4294967295])
    refund = Refund(order_id=-42, amount=Money(currency="EUR", units=-2))

    event = Event(name="boot", ids=[1, -1, 70000], deltas=[-3, 3], kinds=[Event.A, Event.B], raw=b"")

    records = [
        ("order-proto.bin", "orders", full),
        ("order-proto-sparse.bin", "orders", sparse),
        ("line-proto.bin", "orders", line),
        ("refund-proto.bin", "orders", refund),
        ("legacy-proto.bin", "legacy", event),
    ]
    expected = {}
    for name, topic, message in records:
        framed = serializer(type(message))(message, SerializationContext(topic, MessageField.VALUE))
        if name == "legacy-proto.bin":
            # 9 is no `Kind`: a closed enum's unknown number, which Google's parsers keep aside,
            # in `kind` and among `kinds`, then a field the message does not declare.
            framed += bytes([5 << 3, 9, 7 << 3, 9, 7 << 3, 2, 15 << 3, 1])
        with open(name, "wb") as f:
            f.write(framed)
        (schema_id,) = struct.unpack(">I", framed[1:5])
        indexes, at = message_indexes(framed)
        read = type(message).FromString(framed[at:])
        google = json_format.MessageToDict(
            read, preserving_proto_field_name=True, always_print_fields_with_no_presence=True
        )
        expected[name] = {
            "id": schema_id,
            "indexes": indexes,
            "message": read.DESCRIPTOR.full_name,
            "value": as_this_reader_writes(read.DESCRIPTOR, google),
        }
    for subject in registry.get_subjects():
        for version in registry.get_versions(subject):
            got = registry.get_version(subject, version)
            print(got.schema_id, subject, version, [(r.name, r.subject, r.version) for r in got.schema.references])
    with open("protobuf-expected.json", "w") as f:
        json.dump(expected, f, indent=2, sort_keys=True)
        f.write("\n")


if __name__ == "__main__":
    main()
