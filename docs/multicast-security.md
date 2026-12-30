# Protect image multicast

Use the [mTLS setup](containerd-image.md#run-a-persistent-agent-with-mtls)
with `-encrypt-multicast` on the daemon and `-require-encryption` on every
agent. The daemon certificate needs a DNS or IP SAN matching the coordinator
URL and an Ed25519, ECDSA or RSA signing key. Use separate certificates for
the operator and each receiver. Configure the [fleet policy](fleet.md) for
explicit node grants.

```sh
couch daemon -listen 192.0.2.10:8443 -interface eth0 -fec \
  -encrypt-multicast -registry-hosts registry.example \
  -tls-cert daemon.pem -tls-key daemon-key.pem -tls-ca fleet-ca.pem

couch agent -follow -id worker-a -coordinator https://192.0.2.10:8443 \
  -interface eth0 -containerd-namespace k8s.io -require-encryption \
  -tls-cert worker-a.pem -tls-key worker-a-key.pem -tls-ca fleet-ca.pem
```

Submit and inspect the job with the operator certificate. Each transfer has
`encrypted: true` in `couch status`. Check the multicast byte counters to see
whether the sender actually cast that blob. A missed probe still selects
authenticated HTTPS fallback. Use the coordinator for repair.

The daemon flag works with serial jobs, the Kubernetes and etcd journals, and shared
delivery. Agents understand both manifest versions by default. Update
agents before enabling protected delivery. The requirement flag rejects
plaintext jobs before joining the group. The standalone file commands use
v1 and require a trusted network.

## What the session protects

- Each blob gets a fresh random 256-bit key. The daemon signs the v2 manifest,
  key and job deadline with the TLS key for the agent's connection. A renewed
  certificate can sign a grant for the same transfer. Only an authenticated
  target of that transfer can obtain the grant. Shared jobs check the
  receiver's subscription for each blob.
- The agent verifies the signature against the verified TLS peer and
  compares the whole manifest to its image plan. A new attempt gets new
  transfer IDs and keys. The journal and status contain no keys. Keep the
  clocks synchronized so both ends enforce the job deadline.
- Markers 4 and 5 carry protected data and parity. AES-256-GCM authenticates
  the 21-byte header and encrypts the shard. A random 12-byte nonce and
  16-byte tag leave 1,151 bytes for the shard within the 1,200-byte limit.
  The byte counters include this overhead.
- Invalid packets count as missing. Reed–Solomon reconstructs missing
  plaintext shards from authenticated packets. HTTPS repair fetches the
  remaining byte ranges. The receiver checks the complete SHA-256 digest
  from the signed manifest before publishing or registering content.

Group members share the key and can forge packets for that transfer. The
signed digest prevents a forged blob from being published. A canceled
receiver can retain a key already delivered until the session expires.
Use a trusted fleet. Observers can still see the group, packet sizes, timing,
transfer IDs and probe traffic.
