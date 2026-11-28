# TLS, SASL and ACLs

**Level:** SDE2 · [Project lab](../README.md)

```text
client ──TLS (transport)──> broker ──SASL (identity)──> ACLs (authorization)
```

TLS encrypts transport and verifies the server; mTLS can also authenticate clients. SASL mechanisms such as SCRAM supply authentication, while authorization is a separate ACL check on topics, groups and other resources. Give each workload its own principal, enable hostname verification and inject credentials rather than committing them. The default Docker lab is loopback-only PLAINTEXT; the examples are for a separate secured cluster with the authorizer enabled.

<!-- snippet: 06-performance-and-ops/client-security.properties#tls-sasl -->

[Open client-security.properties on GitHub (lines 2–7)](../client-security.properties#L2-L7)

```properties
security.protocol=SASL_SSL
ssl.endpoint.identification.algorithm=https
ssl.truststore.type=PEM
ssl.truststore.location=/path/to/ca.pem
sasl.mechanism=SCRAM-SHA-512
# Supply sasl.jaas.config at runtime through your secrets mechanism.
```

<!-- /snippet -->

<!-- snippet: 06-performance-and-ops/grant-read.sh#consumer-acls -->

[Open grant-read.sh on GitHub (lines 8–9)](../grant-read.sh#L8-L9)

```bash
"$KAFKA_ACLS" --bootstrap-server "$KAFKA_BOOTSTRAP" --command-config "$KAFKA_ADMIN_CONFIG" \
  --add --allow-principal User:fulfillment --consumer --topic orders --group fulfillment
```

<!-- /snippet -->

**Try it:** What can you infer if TLS succeeds but a request is rejected with a topic-authorization error?
