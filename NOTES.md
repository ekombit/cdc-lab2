# Implementation notes

**Team:** Aral Yeldar, Ayat Abay.

**Running the image.** Build with `docker build -t lab2-node .` and run
`./test.sh` in the repository. The supplied Compose file creates three
instances, assigns each its `NODE_ID` and `PEERS`, and exposes their HTTP
interfaces on separate host ports. The image itself listens on port 8000.

**Design decision.** Each peer has an independent FIFO transmission queue.
An HTTP request updates local state under a lock and returns before network
delivery; a worker retries the oldest queued event after a partition. This
preserves the order of transfers and snapshot markers on each channel, which
the Chandy–Lamport algorithm requires. Chat messages additionally carry a
Lamport timestamp, a vector timestamp, and the sender's delivered-message
counts. A receiver waits until these causal predecessors are visible before
delivering a message. Key-value versions use per-key vector clocks: a version
strictly dominated by another is discarded, while incomparable versions
remain as explicit conflicts.

**Defect and verification.** I found a duplicate-credit defect by tracing
the timeout and acknowledgement path: a retry may occur after the receiver
processes a transfer but before its acknowledgement reaches the sender.
Without an identifier, this would credit the destination twice and violate
conservation of the snapshot total. Transfers now carry unique identifiers,
and the receiver records processed identifiers before changing its balance.
The local integration check covers causal delivery to a late-starting node,
version conflicts and their merge, and the invariant that recorded balances
plus transfers in flight equal 3000. The commit that introduced the
deduplication fix: [6c93cb0](https://github.com/ekombit/cdc-lab2/commit/6c93cb00787e1f12f47c95df3ab63dabad699120).
