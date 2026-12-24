# p2p Service

This service uses libp2p (via `go-p2p-message-bus`) for peer communication.

- Peer discovery via bootstrap peers, optional static peers and, unless `p2p_dht_mode` is `off`, the message bus library's own DHT (not the public IPFS DHT)
- Custom gossip-based message propagation for blocks and subtrees
- Persists Ed25519 private key for peer identity and encryption

Connects to other peers and listens to the blockchain service via Kafka and gRPC.
