# Couch node certificates

Give each node a distinct identity and private key. Use the same ID as
`couch agent -id` or the distributor entry in the [fleet policy](fleet.md).
A node that serves both roles needs separate credentials for each role.

## Standalone lab

Create a dedicated CA on the signing machine. Each command requires a
new output directory. The CA lasts a year by default and leaf certificates
last 24 hours. Use `-duration` to change the lifetime.

```sh
couch cert ca -out ca
couch cert issue -ca ca -out worker-a -role agent -id worker-a
couch cert issue -ca ca -out store-a -role distributor -id store-a -ip 192.0.2.10
couch cert issue -ca ca -out deployer -role operator -id deployer
```

The distributor certificate includes `spiffe://couch/distributor/store-a`
and the server IP. Use `-dns` for a DNS endpoint. A distributor that only
connects as a client can omit both addresses. For a coordinator without
fleet policy use `-role coordinator -dns coordinator.example` instead.

Install each leaf directory on its intended machine. Keep `ca/ca.key` on
the signing machine. Point `-tls-cert`, `-tls-key` and `-tls-ca` at
`tls.crt`, `tls.key` and `ca.crt` in the leaf directory. For a rotation,
issue into a new directory and switch the mounted files together.

## Kubernetes

With the [Couch issuer](kubernetes.md#issue-the-coordinator-certificate-with-cert-manager),
generate a cert-manager Certificate for each node. The command writes a
Kubernetes JSON manifest to stdout. The name identifies the Certificate
and its Secret in `couch-system`. Use `-namespace`, `-issuer` and
`-issuer-kind` for other installations.

```sh
couch cert request -role agent -id worker-a -name couch-worker-a | kubectl apply -f -
couch cert request -role distributor -id store-a -name couch-store-a \
  -dns store-a.example | kubectl apply -f -
kubectl -n couch-system wait --for=condition=Ready certificate/couch-worker-a --timeout=90s
```

cert-manager creates and renews the keys. Deliver `tls.crt` and `tls.key`
from each Secret only to its corresponding node. Supply the trusted CA
bundle separately. The [agent DaemonSet](../deploy/kubernetes/agent.yaml)
reads the node's files from `/etc/couch/agent`. Your provisioning system
must propagate renewed Secrets to that directory. Restrict permission to
request identities and read the Secrets.
