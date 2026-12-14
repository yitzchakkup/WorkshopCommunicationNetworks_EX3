# Exercise 3 – Ring All-Reduce over RDMA: Eager vs. Rendezvous

## 1. Overview

This exercise implements a distributed All-Reduce collective over InfiniBand using the Verbs API. Data from all participating nodes (at least 2, tested with 2, 3 and 4) is combined with a reduction operation (SUM, MAX or MIN) over integer, float or double arrays, and every node gets the same result. All-Reduce is decomposed into **Reduce-Scatter** followed by **All-Gather** on a logical ring.

The implementation compares two ways of moving data between neighbors. Both run on **one segmented, pipelined ring engine** and differ only in how a single piece of data reaches the right neighbor:

| | Eager | Rendezvous |
|---|---|---|
| Sender | `IBV_WR_SEND` straight from the user's buffer, once it holds a **credit** (a free bounce slot at the receiver) | waits for a **CTS** ("clear to send") from the receiver, then `IBV_WR_RDMA_WRITE_WITH_IMM` straight from the user's buffer |
| Where the data lands | one of the receiver's 8 pre-posted, registered bounce slots | its **final place in the receiver's `recvbuf`**, at the address given in the CTS |
| Receiver, Reduce-Scatter | `recvbuf = sendbuf OP slot` | `recvbuf = sendbuf OP recvbuf` (in place) |
| Receiver, All-Gather | copies slot → `recvbuf` | nothing: the data is already in place |
| Control traffic | one zero-byte SEND (credit) back per piece | one 16-byte inline SEND (CTS) back per piece |

The protocol is chosen per run (`./rdma_allreduce ... [eager|rndv]`, default `rndv`), and all ranks must use the same one.

---

## 2. Ring Topology Design

Each node gets an integer rank (0 through N−1) and connects to two neighbors:

- **Right neighbor**: rank `(my_rank + 1) % N`. Data is sent to this node.
- **Left neighbor**: rank `(my_rank - 1 + N) % N`. Data is received from this node.

Data flows in one direction (left → right). **Control messages (eager credits, rendezvous CTSs) flow the other way (right → left) over the same RC connections.** RC queue pairs are bidirectional, so this needs no extra QPs.

| QP | Send queue | Receive queue |
|----|-----------|---------|
| `left_qp`  | credits / CTSs to the left neighbor | 8 data slots (eager data; for rendezvous, only the immediate of each write) |
| `right_qp` | data to the right neighbor | 8 control slots (credits / CTSs from the right neighbor) |

Both QPs share one Completion Queue (CQ). Every work request carries its kind in `wr_id` (`WR_DATA_RECV`, `WR_CTRL_RECV`, `WR_DATA_SEND`, `WR_CTRL_SEND`), and completions are dispatched on it.

---

## 3. Connection Establishment

An RDMA Reliable Connection (RC) needs QP numbers, LIDs and PSNs from both sides before the QPs can reach the Ready-to-Send state. RDMA has no bootstrapping layer of its own, so this exchange is done out-of-band (OOB) over TCP.

### 3.1 RDMA Resources Allocated

Each node allocates, in order:

1. **IB device and active port**: the first port in `IBV_PORT_ACTIVE` state.
2. **Protection Domain (PD)**.
3. **Memory Region (MR)**: a small internal buffer of 8 × 64 KB data slots plus 8 × 16 B control slots (about 512 KB), registered with `LOCAL_WRITE | REMOTE_WRITE | REMOTE_READ`. Unlike the previous version, its size does **not** depend on the message size, and the user's data is no longer copied into it (see Section 6).
4. **Completion Queue (CQ)**: depth 200, shared by both QPs.
5. **Two QPs** (`left_qp`, `right_qp`) in `IBV_QPT_RC` mode, with `max_inline_data = sizeof(struct cts)` so CTSs can be sent inline.

### 3.2 Out-of-Band (TCP) Coordinate Exchange

The struct exchanged over TCP is:

```c
struct rdma_dest {
    uint64_t vaddr;  // Buffer virtual address
    uint32_t rkey;   // Remote key for RDMA access
    uint32_t qpn;    // Queue Pair Number
    uint32_t psn;    // Packet Sequence Number
    uint16_t lid;    // InfiniBand LID
};
```

All fields are sent in network byte order. Each node does two pairwise exchanges:

- **With the left neighbor** (`exchange_with_left`): the node is the **TCP server**. It reads the left neighbor's `rdma_dest`, then sends its own (advertising `left_qp`).
- **With the right neighbor** (`exchange_with_right`): the node is the **TCP client**. It sends its own `rdma_dest` (advertising `right_qp`), then reads the right neighbor's.

The rendezvous protocol does not use the exchanged `vaddr`/`rkey`: every CTS carries the address and key of the receiver's `recvbuf` for that call.

### 3.3 Deadlock Avoidance

If every node listened before connecting, all nodes would block in `accept()`. Roles are interleaved by **rank parity**:

- **Even ranks**: listen for the left neighbor first, then connect to the right.
- **Odd ranks**: connect to the right neighbor first, then listen for the left.

### 3.4 QP State Transitions

Each QP goes through `RESET → INIT → RTR → RTS`:

- **INIT**: port number, pkey index, access flags.
- **RTR**: remote QPN, LID, path MTU (1024), receive PSN, `min_rnr_timer = 1`.
- **RTS**: send PSN, timeout, retry count and RNR retry count (7).

### 3.5 Pre-Posted Receives and the Hardware-Ready Barrier

**Before** the barrier, each node posts all its receives: 8 data receives on `left_qp` and 8 control receives on `right_qp`. A neighbor's first message therefore always finds a posted receive. In the previous version, receives were posted just in time and a SEND could arrive before them, which forced an RNR back-off (Section 9.5).

Then each node sends a 1-byte `READY` to both neighbors over TCP and waits for both neighbors' `READY`. No node starts RDMA traffic before the whole ring is in RTS with its receives posted.

---

## 4. Pipelined Ring Schedule

### 4.1 Algorithm

The `count` elements are split into `N` chunks of `count / N` elements. One call runs **2(N−1) steps**. At step `s`, rank `r`:

- sends chunk `(r − s) mod N` to the right (step 0 from `sendbuf`, later steps from `recvbuf`);
- receives chunk `(r − s − 1) mod N` from the left.

The first N−1 steps are **Reduce-Scatter**: what arrives is reduced as `recvbuf[c] = sendbuf[c] OP incoming`. After them, rank `r` holds chunk `(r + 1) mod N` fully reduced. The last N−1 steps are **All-Gather**: what arrives is final and only has to end up in `recvbuf`. Both phases use the same loop and the same protocol.

### 4.2 Segment Pipelining

Each chunk is cut into pieces of at most `SEG_SIZE` = 64 KB, so a chunk is `nseg = ⌈chunk_bytes / 64 KB⌉` pieces, and the loop runs over `2(N−1) × nseg` (step, piece) pairs. For each piece:

1. **Send window**: wait until fewer than `nseg` of our own sends are still incomplete (at most one step's worth in flight).
2. **Flow control**: wait for a credit (eager) or a CTS (rendezvous) from the right neighbor (Section 5).
3. **Send** the piece from the user's buffer, with no staging copy.
4. **Wait** for the same piece of this step from the left neighbor.
5. **Reduce** it (Reduce-Scatter), or for eager copy it out of the bounce slot (All-Gather).
6. **Free the slot**: repost its receive and, for eager, return a credit to the left neighbor.
7. **Rendezvous only**: send the CTS for the piece one step ahead.

Piece `j` of step `s+1` leaves as soon as piece `j` of step `s` has been reduced, while piece `j+1` is still arriving. Communication and reduction therefore overlap at piece granularity rather than chunk granularity. The old code instead reduced a whole chunk before posting the next send.

The send window (step 1) also protects `recvbuf`: a region we sent from comes back to us at least two steps later. With at most one step of sends in flight, our send from it has completed before we let the neighbor overwrite it (CTS) or overwrite it ourselves.

Before returning, `pg_all_reduce` waits for all its sends to complete, because the NIC reads the user's buffers directly.

### 4.3 Progress Engine

All waiting goes through `progress()`. It polls up to 16 completions at a time and updates six counters (`data_recvd/used`, `ctrl_recvd/used`, `sends_posted/done`). Receive queues are FIFO, so each counter also says which slot comes next (`slot = counter mod 8`). Completion detection is still busy-polling.

---

## 5. Eager and Rendezvous Protocols

### 5.1 Eager with Credit-Based Flow Control

**A credit is one posted receive slot at the receiver.** Each node starts with 8 credits toward its right neighbor (its 8 pre-posted data slots), and may post a data SEND only while `sends_posted − credits_returned < 8`.

When the receiver has finished with a slot (reduced from it, or copied it to `recvbuf`), it reposts the slot's receive and sends a **zero-byte SEND** back on `left_qp`: one credit. The sender's `progress()` reposts the control receive as soon as the credit arrives, since a credit carries no data.

As a result, an eager data SEND never arrives at an empty receive queue. There are at most 8 credits in flight per link, which matches the 8 control receives.

Eager's one unavoidable copy is in All-Gather: the data lands in a bounce slot and has to be moved into `recvbuf`. In Reduce-Scatter the reduction reads straight from the slot, so it costs no extra copy.

### 5.2 Rendezvous with Receiver-Initiated CTS

In MPI point-to-point, a rendezvous starts with an RTS from the sender because the receiver doesn't know the message size. In a collective, the receiver already knows exactly which piece comes next, how large it is, and where it belongs. So the **receiver** opens the handshake:

```c
struct cts { uint64_t addr; uint32_t rkey; uint32_t pad; };
```

- On entering the call, each node sends `nseg` CTSs to its left neighbor, one step's worth. Each points to the **final position of that piece in its own `recvbuf`**.
- The left neighbor writes the piece with `RDMA_WRITE_WITH_IMM` to that address. The immediate consumes one data receive at the receiver, which is how the receiver learns the piece has arrived. The receive has no payload; the data is already in `recvbuf`.
- In Reduce-Scatter the receiver reduces in place (`recvbuf = sendbuf OP recvbuf`). In All-Gather it has nothing to do.
- Once piece `k` is done, the receiver sends the CTS for piece `k + nseg`. CTSs therefore stay one step ahead, and for large chunks the sender never waits for a CTS round trip between pieces.
- CTSs are 16 bytes and sent inline. The sender reposts a control receive once it has used a CTS.

Because the data is written straight into `recvbuf`, rendezvous requires `sendbuf != recvbuf`, and the call checks this.

### 5.3 Registering the User's Buffers

Both protocols send directly from the user's buffers, and rendezvous also writes directly into `recvbuf`, so these buffers must be registered. `ibv_reg_mr` costs far more than a small all-reduce, so registrations are kept in an **8-entry cache** (`mr_cache`) of the most recent buffers. A hit means the cached region contains the requested range. On a miss the next entry is replaced round-robin, except the send buffer's MR that the same call still needs. The cache assumes that a cached buffer is not freed and its address reused while the handle is open. All cached MRs are deregistered in `pg_close`.

---

## 6. Buffer Memory Layout

The internal registered buffer (`handle->buf`) holds only slots, never the message:

```
Offset 0:
┌──────────┬──────────┬─────┬──────────┬────────┬────────┬─────┬────────┐
│ slot 0   │ slot 1   │ ... │ slot 7   │ ctrl 0 │ ctrl 1 │ ... │ ctrl 7 │
│ 64 KB    │ 64 KB    │     │ 64 KB    │ 16 B   │ 16 B   │     │ 16 B   │
└──────────┴──────────┴─────┴──────────┴────────┴────────┴─────┴────────┘
  eager data slots (receive queue of left_qp)   credits / CTSs (receive queue of right_qp)
```

The previous version copied the message into a 4 MB registered buffer (`memcpy` in, then `memcpy` out to `recvbuf`), which also capped the message at about 1–2 MB. Now:

- No copy into or out of an internal buffer on the send side or at the end of the call.
- Eager copies only in All-Gather (slot → `recvbuf`); rendezvous never copies.
- The largest message is set by `MAX_MSG_SIZE` = 1 MB, so that on 2 nodes a chunk (512 KB = 8 pieces) fits the 8 control slots that hold one step of CTSs.

---

## 7. API Design

| Function | Description |
|----------|-------------|
| `connect_process_group(servername, rank, num_nodes, pg_handle, oob_port, rndv)` | Allocates RDMA resources, connects the ring via the TCP OOB exchange, brings the QPs to RTS, posts all receives, and synchronizes the nodes. `rndv` selects rendezvous (1) or eager (0). |
| `pg_all_reduce(sendbuf, recvbuf, count, datatype, op, pg_handle)` | Runs the pipelined 2(N−1)-step ring with the selected protocol. `count` must be divisible by N, and the message is at most 1 MB. |
| `pg_close(pg_handle)` | Deregisters the cached user MRs, destroys the QPs, CQ, MR, PD and device context, and frees all memory. |

`connect_process_group` takes `rank`, `num_nodes` and `oob_port` in addition to the PDF's arguments, because the ring needs every rank to know its position and a fixed TCP port. It also takes `rndv` to select the protocol. The opaque `pg_handle` is a `struct pg_handle_t` that callers treat as `void *`.

The test program is `./rdma_allreduce <rank> <right_ip> <num_nodes> [oob_port] [max_bytes] [csv_path] [eager|rndv]`.

---

## 8. Summary of Key Design Decisions

| Decision | Choice Made | Rationale |
|----------|-------------|-----------|
| Ring QP model | Two RC QPs per node; data left → right, control right → left on the same QPs | No extra QPs; RC is bidirectional |
| OOB bootstrap | TCP with rank-parity ordering | Simple, reliable; parity interleaving prevents deadlock |
| Receives | All posted before the READY barrier, reposted as soon as a slot is freed | A first message never meets an empty receive queue |
| Eager flow control | Credits = free bounce slots, returned with zero-byte SENDs | Bounded memory; no RNR back-off |
| Rendezvous | Receiver-initiated CTS + `RDMA_WRITE_WITH_IMM` into `recvbuf` | Zero copy; the immediate signals arrival; a collective needs no RTS |
| CTS window | One step's worth (`nseg`) ahead | Hides the CTS round trip between pieces of large chunks |
| Pipelining | 64 KB pieces, one loop over (step, piece) for both phases | Overlaps transfer and reduction at piece granularity |
| User memory | Sent from / written to directly; MRs kept in an 8-entry cache | No staging copies; registration cost paid once per buffer |
| Completion detection | Busy-poll, batched (16), dispatched by `wr_id` | Lowest latency; correct with mixed completions on one CQ |
| Supported types | INT, FLOAT, DOUBLE × SUM, MAX, MIN | Matches the exercise's `DATATYPE` and `OPERATION` enums |

---

## 9. Performance Evaluation

### 9.1 Setup and Methodology

`run_benchmark.sh <N>` builds the program on the nodes and runs a ring of N nodes on `mlx-stud-01` … `mlx-stud-0N` (rank *i* on `mlx-stud-0(i+1)`). For every ring size it runs the full sweep twice, as two separate launches: first **eager**, then **rendezvous**. It then plots both into `throughput.png`. The numbers below come from these runs (10 Dec):

| Ring | Results folder |
|---|---|
| 2 nodes | `results/2nodes_20261210_105718/` |
| 3 nodes | `results/3nodes_20261210_104607/` |
| 4 nodes | `results/4nodes_20261210_131911/` |

The 4-node run used the final build of the code in this branch. The 2- and 3-node runs were made earlier the same day, with an earlier build of the same eager/rendezvous engine. The other `results/*_20261210_*` folders are repeat 4-node runs from the same session. Two of them, `101853` and `102108`, still have the old single-protocol CSV format.

- **Operation**: `TYPE_INT`, `OP_SUM`.
- **Message sizes**: powers of two from 4 B to 1 MB, rounded down to a multiple of N integers so every node gets an equal chunk. For example, the "16 B" row of the 3-node ring is really 12 B, and its "1 MB" row is 1,048,572 B.
- **Timing**: first, 20 warm-up calls at the largest size, which pay one-time costs such as page faults and registering the buffers. Then, per size, 10 warm-up calls and a timed loop sized to about 0.5 s (100–1000 iterations). The reported time is the **slowest rank's** average, gathered with an `OP_MAX` all-reduce.
- **Throughput**: `message bytes / time per all-reduce`, in MB/s (MB = 2²⁰ bytes). For per-link traffic, multiply by 2(N−1)/N: each link carries that fraction of the message in a ring all-reduce.
- **Correctness**: every node fills `sendbuf[i] = rank + (i mod 1000)` and checks after every size that `recvbuf[i] = N(N−1)/2 + N·(i mod 1000)`. **Every size, on every ring size and with both protocols, passed with 0 wrong elements.**

### 9.2 Throughput

![Eager vs rendezvous throughput, 2 nodes](results/2nodes_20261210_105718/throughput.png)

*Figure 1 – 2 nodes: throughput against message size, eager (orange) and rendezvous (blue).*

![Eager vs rendezvous throughput, 3 nodes](results/3nodes_20261210_104607/throughput.png)

*Figure 2 – 3 nodes.*

![Eager vs rendezvous throughput, 4 nodes](results/4nodes_20261210_131911/throughput.png)

*Figure 3 – 4 nodes.*

Peak throughput (at 512 KB–1 MB):

| Ring | Eager (MB/s) | Rendezvous (MB/s) | Rendezvous per-link (Gb/s) |
|---|---:|---:|---:|
| 2 nodes | 1,590 | 1,717 | 14.4 |
| 3 nodes | 1,206 | 1,443 | 16.1 |
| 4 nodes | 1,006 | 1,172 | 14.7 |

### 9.3 Latency

Small-message time per call (16 B, slowest rank):

| Ring | Previous version (main) | Eager | Rendezvous |
|---|---:|---:|---:|
| 2 nodes | 9.3 µs | **6.2 µs** | 10.2 µs |
| 3 nodes | 1,516.6 µs | **13.0 µs** | 21.1 µs |
| 4 nodes | 1,236.3 µs | **18.6 µs** | 28.7 µs |

### 9.4 Results Table

| Size | 2 nodes: eager / rndv (µs) | rndv/eager | 3 nodes: eager / rndv (µs) | rndv/eager | 4 nodes: eager / rndv (µs) | rndv/eager |
|---:|---:|---:|---:|---:|---:|---:|
| 16 B | 6.2 / 10.2 | 1.64 | 13.0 / 21.1 | 1.63 | 18.6 / 28.7 | 1.55 |
| 64 B | 6.2 / 10.3 | 1.65 | 12.9 / 21.1 | 1.64 | 18.6 / 28.7 | 1.54 |
| 256 B | 7.0 / 10.5 | 1.50 | 14.6 / 21.5 | 1.47 | 21.1 / 29.4 | 1.39 |
| 1 KB | 7.4 / 10.9 | 1.46 | 15.3 / 21.8 | 1.43 | 22.5 / 30.3 | 1.35 |
| 4 KB | 9.8 / 12.2 | 1.25 | 21.1 / 24.2 | 1.14 | 25.1 / 33.2 | 1.32 |
| 16 KB | 17.3 / 18.4 | 1.07 | 34.4 / **32.8** | 0.95 | 38.1 / 42.8 | 1.13 |
| 32 KB | 27.3 / **25.2** | 0.92 | 48.0 / **42.3** | 0.88 | 58.9 / **56.9** | 0.97 |
| 64 KB | 46.0 / **39.7** | 0.86 | 74.9 / **62.8** | 0.84 | 89.2 / **80.9** | 0.91 |
| 256 KB | 159.0 / **146.0** | 0.92 | 220.9 / **191.8** | 0.87 | 256.8 / **230.3** | 0.90 |
| 1 MB | 628.9 / **584.2** | 0.93 | 829.3 / **692.8** | 0.84 | 993.7 / **853.4** | 0.86 |

*Table 1 – Average time per call (slowest rank). A ratio below 1 means rendezvous is faster; bold marks the faster protocol where rendezvous wins. The full sweep, including iteration counts and throughput, is in `eager.csv` / `rndv.csv` in each results folder.*

### 9.5 Observations

1. **The millisecond stalls of the previous version are gone.** On 3 and 4 nodes, small messages used to take 0.3–3.6 ms, with erratic jumps between neighboring sizes. They now take 13–19 µs (eager), and the time grows smoothly with message size. The previous report suspected RNR back-offs: with three or more nodes, a SEND could arrive before the matching receive was posted. Now every receive is posted before the barrier and reposted as soon as its slot is free, and eager sends only with a credit. A data message therefore never meets an empty receive queue, which fits the stalls disappearing. Eager small-message time grows by about 3.1 µs per ring hop: 6.2 / 13.0 / 18.6 µs for 2 / 4 / 6 sequential hops.

2. **Small messages: eager wins by 1.4–1.65×.** Up to 1 KB, rendezvous costs +4.0 µs on 2 nodes, +8.1 µs on 3 and +10.2 µs on 4. With one piece per chunk, the CTS for step s+1 can only be sent after the receiver has processed step s, and the left neighbor cannot send step s+1 before that CTS arrives. Each step thus waits for a data-then-CTS round trip instead of a one-way transfer. Eager also returns credits, but with 8 slots per link a small call never runs out of credits, so credits are not on the critical path.

3. **Crossover between 16 KB and 32 KB total.** Rendezvous is faster from 32 KB on every ring size, and on 3 nodes already from 16 KB. There a chunk is several KB, so the transfer time outweighs the CTS round trip, and eager's All-Gather copy out of the bounce slots starts to cost more than rendezvous's control traffic.

4. **Large messages: rendezvous wins by 7–20%** (1 MB: 7% on 2 nodes, 20% on 3, 16% on 4). Eager copies the received All-Gather data slot → `recvbuf`, which is (N−1)/N of the message per call: ½ on 2 nodes, ⅔ on 3 and ¾ on 4. This matches the gap being smallest on 2 nodes. Rendezvous moves no bytes with the CPU except the reduction itself.

5. **Compared with the previous version, large messages are 2.5–4.5× faster.** At 1 MB the old code took 1,580 / 2,761 / 3,852 µs on 2 / 3 / 4 nodes; rendezvous now takes 584 / 693 / 853 µs. The gains come from piece-level pipelining, no `memcpy` into and out of a staging buffer, and the stalls being gone. Per-link throughput rises from at most 8.1 Gb/s to 14.4–16.1 Gb/s. The path MTU is still 1024; a larger MTU is a likely next step for large messages.

6. **The curves are flat at 512 KB–1 MB**, so 1 MB is close to the plateau for this configuration. Messages are capped at 1 MB by design (Section 6). Larger messages would need the CTS window to stop being tied to the number of control slots.

7. **The repeat runs agree.** The two other complete 4-node runs (`4nodes_20261210_105403`, `..._112806`) give 18.8–19.0 µs (eager) and 30.2 µs (rendezvous) at 16 B. At 1 MB they give 991–1,003 µs (eager) and 913–917 µs (rendezvous), against 994 / 853 µs in the run reported above. The rendezvous large-message result in the final 4-node run is therefore about 7% better than in the repeats; the ranking and the crossover are the same in all runs.
