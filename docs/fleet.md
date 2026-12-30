# Track a multicast fleet

Use the [mTLS image setup](containerd-image.md) with a daemon server
certificate that has the HTTPS host SAN and the URI SAN
`spiffe://couch/distributor/store-a`. Give the receiver its usual
`spiffe://couch/agent/worker-a` client identity.
See [certificate generation](certificates.md) for both roles.

Save the grants below as `fleet.json` on the daemon host. Roles are opt-in
when `-fleet-policy` is set. Only the operator can supply placement hints.

```json
{
  "store-a": {
    "roles": {"acquire": true, "cast": true, "seed": true},
    "placement": {"site": "east", "host": "host-a", "resource_group": "uplink-a"}
  },
  "worker-a": {
    "roles": {"receive": true},
    "placement": {"site": "east", "host": "host-b", "resource_group": "uplink-b"}
  }
}
```

```sh
couch daemon -listen 192.0.2.10:8443 -interface eth0 -network workers \
  -fleet-policy fleet.json -ingress-bps 1000000000 \
  -tls-cert daemon.pem -tls-key daemon-key.pem -tls-ca fleet-ca.pem

couch agent -follow -id worker-a -coordinator https://192.0.2.10:8443 \
  -interface eth1 -network workers -ingress-bps 1000000000 \
  -tls-cert worker.pem -tls-key worker-key.pem -tls-ca fleet-ca.pem
```

Grant `acquire` for registry pulls, `cast` for probes and multicast, and
`seed` for HTTP repair. A distributor without `cast` uses HTTP fallback
when authorized to seed. The daemon reports its configured cast rate and
one slot. Set `-ingress-bps` to advertise capacity for planning. Zero
disables new planner assignments that need that capacity.

Inspect the live view with the operator certificate.

```sh
curl --cacert fleet-ca.pem --cert operator.pem --key operator-key.pem \
  https://192.0.2.10:8443/v1/fleet
```

The agent refreshes `PUT /v1/nodes/worker-a` every five seconds, including
during a transfer. Reports expire after 20 seconds. A change of interface,
network, role, capacity or `-no-multicast` clears the affected paths. Use an
explicit interface on both sides to record a path.

One node ID can have both receiver and distributor grants. The agent and
distributor use their respective certificate roles and renew independently.
The fleet view includes the receiver's interface and expiry under `receiver`
when both roles are active.

Submit an image missing on the receiver to exercise a probe. Each joined
receiver gets a positive or negative observation for that sender, multicast
address and port, interface pair and network. Cached receivers and disabled
probes produce no evidence. A sender can emit three probes per second with
a burst of three. Observations last up to 30 seconds. Each job still needs
a fresh confirmation before casting.

The [fleet snapshot](../internal/fleet/snapshot.go) projects positive paths
into the planner. The daemon records its local multicast probes. The view
is in memory and expires independently of the durable job journal.
