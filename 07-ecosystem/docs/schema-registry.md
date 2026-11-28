# Schema Registry and compatibility

**Level:** SDE2 · [Project lab](../README.md)

```text
writer v1 → schema ID + payload → reader v2
BACKWARD: new reads old · FORWARD: old reads new
```

Schema Registry versions schemas per subject and validates compatibility against the latest version, or against all previous versions with a transitive mode. For Avro backward compatibility, a new reader must read old data; adding a field with a default can work, while adding one without a default fails the example. Forward means an old reader can read new writes; full means both. Compatibility does not prove the meaning of fields stayed the same. The optional service checks actual schema compatibility over HTTP.

<!-- snippet: 07-ecosystem/registry-demo.py#registry-compatibility -->

[Open registry-demo.py on GitHub (lines 27–34)](../registry-demo.py#L27-L34)

```python
request(f"/config/{SUBJECT}", {"compatibility": "BACKWARD"}, method="PUT")
request(f"/subjects/{SUBJECT}/versions", schema([]))
optional = schema([{"name": "currency", "type": "string", "default": "USD"}])
required = schema([{"name": "currency", "type": "string"}])
path = f"/compatibility/subjects/{SUBJECT}/versions/latest"
assert request(path, optional)["is_compatible"]
assert not request(path, required)["is_compatible"]
print("BACKWARD: adding currency with a default passes; adding it without one fails")
```

<!-- /snippet -->

**Try it:** Decide whether a long-retention topic needs transitive compatibility and what contract tests complement it.
