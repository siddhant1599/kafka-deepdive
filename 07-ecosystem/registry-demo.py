#!/usr/bin/env python3
import json
import os
import uuid
from urllib.request import Request, urlopen

BASE = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
SUBJECT = "deepdive-order-" + uuid.uuid4().hex[:8] + "-value"
V1 = {
    "type": "record", "name": "Order",
    "fields": [{"name": "id", "type": "string"}],
}


def request(path, body, method="POST"):
    headers = {"Content-Type": "application/vnd.schemaregistry.v1+json"}
    req = Request(BASE + path, json.dumps(body).encode(), headers, method=method)
    with urlopen(req, timeout=10) as response:
        return json.load(response)


def schema(fields):
    return {"schema": json.dumps({**V1, "fields": [*V1["fields"], *fields]})}


# region registry-compatibility
request(f"/config/{SUBJECT}", {"compatibility": "BACKWARD"}, method="PUT")
request(f"/subjects/{SUBJECT}/versions", schema([]))
optional = schema([{"name": "currency", "type": "string", "default": "USD"}])
required = schema([{"name": "currency", "type": "string"}])
path = f"/compatibility/subjects/{SUBJECT}/versions/latest"
assert request(path, optional)["is_compatible"]
assert not request(path, required)["is_compatible"]
print("BACKWARD: adding currency with a default passes; adding it without one fails")
# endregion
