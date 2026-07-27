# Reliable Transport Over UDP

A connection-oriented, reliable byte-stream protocol built from scratch on top of UDP in C++, with its own three-way handshake, its own sliding window, its own retransmission logic, designed to move files intact across a link that drops packets, adds latency, and offers no guarantees of its own.

## The Story

UDP gives you almost nothing: send a datagram, and it either arrives or it doesn't, in whatever order the network feels like delivering it. TCP is the usual answer to that problem, but building it yourself, deliberately, is the fastest way to actually understand what it's doing and why every one of its mechanisms exists. This project is that exercise: design a protocol from a blank page, specify its header formats and state machine before writing a line of implementation, and then make it actually work, not against an idealized link, but against one with an unspecified packet loss rate, a fixed transmission speed, and a constant latency, all of which the protocol has to adapt to without being told what they are in advance.

The result is a small transport layer that a client and a server can sit on top of to exchange files (text and binary alike) with a three-way handshake to establish each connection, a sliding window on both the sending and receiving side to keep the link as full as bandwidth and round-trip time allow, cumulative acknowledgments to keep control traffic light, and a background thread on each side so that the protocol keeps working whether or not the application happens to be calling into it at that exact moment. It supports up to 32 simultaneous connections, each with its own socket, its own window state, and its own retransmission timer, all synchronized so that a slow or bursty application never blocks the underlying network logic from making progress.

The implementation grew directly out of earlier networking labs: UDP socket fundamentals and basic retransmission from one lab, the sliding-window and circular-buffer mechanics of Go-Back-N from another, and the `poll`-based event loop tying sockets and timers together from a third, combined and extended here into a single working selective-repeat protocol.

## Protocol Design

### Header Formats
Two segment types share a common prefix: a protocol identifier (fixed at 42), a connection identifier, and a type field, before diverging:
- **Data segments** (`poli_tcp_data_hdr`) carry a sequence number and a payload length ahead of the actual data.
- **Control segments** (`poli_tcp_ctrl_hdr`) carry a cumulative acknowledgment number and a receiver window size instead of a payload.

No checksum is included in either header, since UDP already discards corrupted datagrams before they ever reach the protocol.

### Connection Establishment
Each connection begins with a three-way handshake. The client sends a `SYN` to the server's well-known port; the server responds with a `SYN-ACK` whose payload carries a freshly chosen, randomly assigned port dedicated to that client, freeing the well-known port to keep accepting new connections; the client completes the handshake with a final `ACK` sent to that new port, and all further data for the connection flows there. This mirrors `listen`/`accept` in spirit: one socket dedicated to greeting new connections, one dedicated socket per established client, and is what allows multiple connections to be served concurrently.

### Sliding Window and Selective Repeat
Both sender and receiver maintain their own window state:
- The **sender** tracks `send_base` (the oldest unacknowledged sequence number), `next_seq` (the next sequence number available to send), and a `window_size` derived from the measured bandwidth-delay product of the connection, computed once at setup using the connection's round-trip time. Outstanding segments are held in per-slot buffers alongside their length and acknowledgment status until they're confirmed.
- The **receiver** tracks `recv_base` and a maximum receive window, buffering out-of-order segments as they arrive rather than discarding them, and sliding its window forward, delivering a contiguous run of newly-complete data to the application, as soon as the segment at the base of the window arrives.

Retransmission is per-connection rather than per-segment: a single timer per connection is armed after every transmission and reset on acknowledgment progress. On expiry, every segment currently in flight between `send_base` and `next_seq` is retransmitted, which keeps the implementation simple while still recovering promptly from loss under the selective-repeat model.

### Flow Control
The receiver's advertised window size travels in every acknowledgment segment, letting it signal a full buffer by advertising a window of zero and pause the sender without dropping data it has no room to store.

### Threading Model
Each connection runs a dedicated sender thread and receiver thread in the background, independent of whether the owning application is actively calling `send_data` or `recv_data` at that moment. The receiver thread pulls newly delivered, in-order bytes into an application-facing buffer and signals a condition variable to wake any blocked `recv_data` call; the sender thread watches for incoming acknowledgments and connection timeouts via a shared polling mechanism, advancing the send window or retransmitting as needed. A per-connection mutex guards all shared state between these background threads and the application-facing API calls.

## API

The protocol exposes a small, connection-oriented interface, deliberately similar in shape to the standard sockets API:

- `init_sender` / `init_receiver`: initialize the transmitting or receiving side of the protocol, given link characteristics (speed, delay) or the receiver's internal buffer capacity.
- `setup_connection`: the client-side equivalent of `connect`: performs the three-way handshake and returns once the connection is established.
- `wait4connect`: the server-side equivalent of `listen` + `accept`: blocks until a new client completes its handshake and returns a connection identifier.
- `send_data`: non-blocking; hands data to the protocol's internal send buffer, returning `-1` if there is currently no room.
- `recv_data`: blocking; returns once in-order bytes are available for the given connection.

## Design Notes

- **Specification before implementation.** The header layout, handshake sequence, and window mechanics were worked out as a specification before any code was written, in line with the assignment's emphasis on designing a protocol rather than implementing a given one.
- **Correctness is measured end to end.** A transfer is considered correct only if the received file is byte-for-byte identical to the one sent, verified with `diff`: not by any intermediate protocol-level check, since UDP already guarantees that corrupted datagrams never arrive at all.
- **One retransmission timer per connection, not per segment.** This keeps the retransmission logic considerably simpler at the cost of occasionally re-sending segments that were already in flight and about to be acknowledged: a deliberate trade-off favored by the assignment itself.
- **The protocol doesn't know or need to know the link's loss rate, latency, or speed in advance.** Window sizing is derived from measured round-trip time and configured link speed at connection setup, and the retransmission timer adapts the same way to whatever conditions the link presents.
- **Background threads decouple protocol correctness from application timing.** Because the sender and receiver each run continuously regardless of when the application calls `send_data` or `recv_data`, the protocol keeps making progress in the background: filling the window, acknowledging arrivals, retransmitting on timeout, rather than only reacting when the application happens to be paying attention.

## Testing

The protocol is exercised inside a virtual network built with Mininet, connecting a client and server through an intermediate router, with configurable bandwidth, latency, and loss injected on each link (for example, 8 Mb/s, 1 ms latency, 5% loss on either side of the router). The server runs and writes the received file to disk; the client sends a file given as an argument; correctness is verified with `diff` between the two.

Multiple concurrent connections are tested by starting the server with a target connection count and launching several clients against it simultaneously.

An automated checker suite covers:
- **`corruption_text`**: repeatedly transmits several text files (books) and verifies they arrive intact.
- **`corruption_image`**: repeatedly transmits several binary image files and verifies they arrive intact.
- **`connection_and_multiconnection`**: establishes the three-way handshake and starts multiple simultaneous clients transferring different files, verifying every transfer succeeds.

Each test reports both the transfer's cutoff time and the actual time taken, which can differ from the link's nominal parameters due to overhead from the router, file I/O, and the Mininet infrastructure itself.

## Background

This project was built as coursework for a computer networking course, following an assignment that asked for an original reliable transport protocol over UDP rather than an implementation of an existing specification like TCP. The solution builds directly on socket handling, sliding-window mechanics, and event-driven I/O introduced across three prior labs, combined here into a single selective-repeat protocol capable of reliably transferring arbitrary files (text and binary alike) over a lossy, latent, bandwidth-limited link, with support for multiple simultaneous connections.
