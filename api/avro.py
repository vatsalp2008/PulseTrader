"""Decodes Kafka messages written with the Schema Registry's Avro format."""
from __future__ import annotations

import io
import json
import os
import struct

from confluent_kafka.schema_registry import SchemaRegistryClient
from fastavro import parse_schema, schemaless_reader

SCHEMA_REGISTRY = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")


class Decoder:
    def __init__(self) -> None:
        self._registry = SchemaRegistryClient({"url": SCHEMA_REGISTRY})
        self._schemas: dict[int, dict] = {}

    def __call__(self, value: bytes) -> dict:
        (schema_id,) = struct.unpack_from(">I", value, 1)    # after a zero byte
        if schema_id not in self._schemas:
            self._schemas[schema_id] = parse_schema(
                json.loads(self._registry.get_schema(schema_id).schema_str))
        return schemaless_reader(io.BytesIO(value[5:]), self._schemas[schema_id])
