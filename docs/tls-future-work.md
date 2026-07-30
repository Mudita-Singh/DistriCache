# TLS Architecture & Future Encryption Design

This document outlines the technical design, architectural options, and effort estimate for adding **TLS / mTLS Encryption** to DistriCache in production environments.

---

## 1. Security Objectives & Threat Model

In production environments, unencrypted HTTP traffic exposes DistriCache to:
1. **Man-in-the-Middle (MitM) Attacks**: Eavesdropping on key-value payloads or JWT tokens over internal network links.
2. **Node Impersonation**: Malicious rogue processes registering as cache nodes or spoofing internal write replication (`POST /replicate`).

TLS provides **data confidentiality in transit**, **data integrity**, and **mutual cryptographic node authentication (mTLS)**.

---

## 2. Architecture & Termination Strategies

We evaluate two distinct approaches for TLS implementation:

### Option A: Native Node.js HTTPS / TLS Module (Application Level)
- **Implementation**: Replace Express `http.createServer` with `https.createServer({ key, cert, ca, requestCert: true })`.
- **Client-to-Node**: Clients present signed TLS client certificates or validate server certificates against an internal Certificate Authority (CA).
- **Node-to-Node (mTLS)**: Inter-node communication (`POST /replicate`, `POST /heartbeat`) uses Mutual TLS (mTLS) where both sender and receiver validate client and server certificates against the internal CA.

#### Trade-offs:
- **Pros**: Zero external dependencies; standalone deployment.
- **Cons**: Increases Node.js single-thread event loop overhead due to V8 C++ OpenSSL binding context switching during TLS handshakes and symmetric encryption framing.

---

### Option B: Reverse Proxy TLS Termination (Envoy / NGINX / Traefik - Recommended)
- **Implementation**: Deploy an Envoy or NGINX sidecar container alongside each DistriCache node container.
- **Client-to-Proxy**: TLS 1.3 terminated at the Envoy sidecar. Envoy forwards decrypted plaintext HTTP/1.1 traffic to the local DistriCache Node process over `127.0.0.1`.
- **Node-to-Node (mTLS)**: Envoy proxies use SPIFFE/SPIRE or X.509 SVID certificates to establish transparent mTLS tunnels between physical nodes.

#### Trade-offs:
- **Pros**: Offloads cryptographic encryption overhead from V8 JavaScript event loop to multi-threaded C++ proxy binaries (e.g. BoringSSL); transparent cert rotation.
- **Cons**: Adds sidecar container infrastructure complexity.

---

## 3. Certificate Authority (CA) & PKI Infrastructure

1. **Private CA Hierarchy**:
   - **Root CA**: Offline Root Certificate Authority.
   - **Intermediate CA**: Issues short-lived X.509 SVID certificates to nodes and clients.
2. **Automated Cert Rotation**:
   - Integrate with HashiCorp Vault or cert-manager to automatically rotate node certificates every 30 days without service restarts.

---

## 4. Technical Effort Estimate

| Task | Component | Estimated Effort |
| :--- | :--- | :--- |
| **mTLS Node-to-Node Replication** | `node/replication.js` & `node/server.js` | 2 Days |
| **Envoy Sidecar Docker Integration** | `docker-compose.yml` & Envoy Config | 3 Days |
| **Automated Vault PKI Integration** | Certificate rotation scripts | 2 Days |
| **Performance Overhead Testing** | Benchmark Suite update | 1 Day |
| **Total Estimated Effort** | | **8 Engineering Days** |
