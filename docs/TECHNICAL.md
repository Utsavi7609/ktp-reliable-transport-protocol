# KTP Socket Library — Technical Documentation

A reliable, message-oriented transport protocol built from scratch on top of raw UDP sockets — CS39006 Networks Laboratory, Assignment 4. This documents the fixed, verified implementation: what each concept means from zero, how the real code implements it, and the two protocol bugs that were found and fixed after the original submission.

---

## Part A — Foundational concepts

### Why build a reliability layer on top of UDP at all

TCP already does exactly this — reliable, in-order, flow-controlled delivery — but the assignment's whole point is to build that mechanism yourself rather than use it as a black box. UDP gives you the opposite of TCP's guarantees: `sendto()` fires a packet and never tells you if it arrived, packets can arrive out of order or not at all, and there's no flow control. **KTP (KGP Transport Protocol)** is a from-scratch protocol layered on top of UDP that adds exactly the guarantees TCP has — reliable, in-order delivery — while staying **message-oriented** (like UDP: each `k_sendto`/`k_recvfrom` call is one discrete 512-byte message, never a byte stream that gets split or merged).

### Sliding window flow control, the concept

Rather than sending one message and waiting for its acknowledgment before sending the next (slow — one round-trip per message), a **sliding window** lets multiple messages be "in flight" (sent, unacknowledged) simultaneously, up to a **window size**. The sender tracks a **send window (swnd)**: which sequence numbers have been sent but not yet acknowledged. The receiver tracks a **receive window (rwnd)**: which sequence numbers it's willing to accept, bounded by how much free space is left in its buffer. As acknowledgments arrive, the sender's window slides forward, opening room to send more.

### Go-Back-N ARQ, specifically

This is one of two classic ways to handle loss in a windowed protocol. **Go-Back-N**: on a timeout, retransmit *every* unacknowledged message in the window, even ones that might have actually arrived fine — simple, but wasteful under loss. **Selective Repeat**: retransmit only the specific message(s) confirmed lost — more efficient, but needs per-message acknowledgment tracking. This implementation is Go-Back-N: a single cumulative ACK carries "the last in-order sequence number received," and a timeout retransmits the whole outstanding window. That's why the assignment's "average transmissions per message" metric matters — it's directly measuring how much Go-Back-N's retransmit-the-whole-window strategy costs under a given loss rate.

### Why System V shared memory + semaphores, not something higher-level

Multiple independent processes (`user1`, `user2`, potentially many more) each create their own KTP sockets, but the actual protocol machinery — the send/receive buffers, window state, timers — has to live somewhere all of them (plus the two background threads doing the real work) can see and mutate safely. **System V shared memory** (`shmget`/`shmat`) is the classic Unix mechanism for exactly this: a block of memory mapped into multiple unrelated processes' address spaces. Because multiple processes and threads touch the same memory concurrently, every access needs **mutual exclusion** — System V **semaphores** (`semget`/`semop`) provide the classic P()/V() (wait/signal) operations for that: `P(sem)` decrements and blocks if it would go negative, `V(sem)` increments and wakes a waiter.

### Why two background threads (R and S), and why `select()`

A single init process (`initksocket`) runs two long-lived threads for every active KTP socket at once, rather than one thread per socket:
- **Thread R** waits for incoming UDP packets (across *all* active sockets at once) and reacts to them — new data, or an ACK.
- **Thread S** wakes up periodically and handles everything time-based — checking for timeouts, retransmitting, and sending newly-buffered messages that fit in the current window.

`select()` is the classic Unix mechanism for "block until any one of these file descriptors is ready," which is exactly what thread R needs: rather than a thread per socket (wasteful) or busy-polling (wasteful), it blocks efficiently until *any* UDP socket has data, with a timeout so it can periodically re-check for new sockets and do window-recovery bookkeeping even with nothing incoming.

### Why a garbage collector process/thread

If a process holding a KTP socket crashes or is killed without calling `k_close()`, its entry in shared memory would sit allocated forever, permanently consuming one of the `N` available socket slots. Thread G periodically checks whether the process that owns each allocated entry is still alive (`kill(pid, 0)` — signal 0 doesn't actually send a signal, it just checks whether the process exists) and reclaims the slot if not.

---

## Part B — The real architecture

### Files, mapped to responsibility

| File | Responsibility |
|---|---|
| `ksocket.h` | All shared type definitions, constants (`T`, `p`, `N`, message/buffer sizes), and the five public function prototypes |
| `ksocket.c` | The library itself: `k_socket`, `k_bind`, `k_sendto`, `k_recvfrom`, `k_close`, `dropMessage`, and the shared-memory attach helper |
| `initksocket.c` | The long-running init process: creates the shared memory and semaphores, starts threads R, S, and G, and services `k_socket`/`k_bind` requests from client processes |
| `user1.c` / `user2.c` | The test applications — one reads a file and sends it via `k_sendto`, the other receives via `k_recvfrom` and writes it back out |

### The shared memory layout

One `struct SM_entry` per potential KTP socket (`N = 25` slots), each holding: whether the slot is free, the owning process's PID, the underlying UDP socket descriptor, the peer's IP/port, a 10-message send buffer and a 10-message receive buffer, the send and receive window state (`struct window`, holding an array mapping sequence numbers to buffer slots, a size, and a start sequence number), and a `nospace` flag plus per-sequence-number last-send timestamps.

A separate, much smaller shared memory block (`SOCK_INFO`) is used only as a one-shot request/response channel between a client process and the init process, for the two operations only the init process can actually perform (creating the real UDP socket, binding it) — guarded by a pair of semaphores (`sem1`/`sem2`) that hand control back and forth so only one request is in flight at a time.

### The message format

Every packet is a small, fixed, hand-encoded header followed by up to 512 bytes of payload — deliberately simple, bit-by-bit encoding rather than a packed C struct, so the exact wire format is fully explicit:

```
Byte 0:        '1' = DATA message, '0' = ACK message
Bytes 1-8:     8-bit sequence number, one bit per byte, as ASCII '0'/'1'
DATA only:
  Bytes 9-19:  11-bit payload length (up to 2048, plenty for 512)
  Byte 20+:    the actual message payload
ACK only:
  Bytes 9-16:  8-bit piggybacked receive-window size
```

### What each library function actually does

- **`k_socket`**: asks the init process (via the `SOCK_INFO` handshake) to open a real UDP socket, finds a free slot in shared memory, and initializes that slot's windows, buffers, and bookkeeping fields.
- **`k_bind`**: takes source and destination IP/port, asks the init process to `bind()` the underlying UDP socket to the source address, and records the destination address in the socket's shared-memory entry — the destination is checked on every later `k_sendto` call.
- **`k_sendto`**: validates the destination matches what was bound (else `ENOTBOUND`), checks the send buffer has room (else `ENOSPACE`), finds a free sequence number and buffer slot, and copies the message in. It does **not** transmit anything itself — it only buffers the message; the actual UDP `sendto()` happens later, in thread S.
- **`k_recvfrom`**: checks whether the buffer slot at the receiver's current read pointer holds a valid, already-received message; if so, copies it out, frees the slot, and slides the receive window's mapping forward to reuse that slot for a future sequence number. Returns `ENOMESSAGE` if nothing's ready yet.
- **`k_close`**: marks the shared-memory slot free.
- **`dropMessage`**: the required loss simulator — generates a random float, returns 1 (drop) with probability `p`.

---

## Part C — Tracing one message end to end

1. The application calls `k_sendto()`. This buffers the message (finds a free sequence number, copies the 512 bytes into the send buffer) and returns immediately — no network I/O happens here.
2. Up to `T/2` seconds later, thread S wakes up, sees this sequence number is within the current send-window size and hasn't been transmitted yet (`lastSendTime == -1`), encodes the header, and calls the real UDP `sendto()`. It records the send timestamp and increments the transmission counter.
3. On the receiving machine, thread R's `select()` call returns because that UDP socket now has data. It calls `recvfrom()` to actually read the packet, then immediately calls `dropMessage()` — if it returns 1, the message is silently discarded right here (simulating loss), and R goes back to waiting.
4. If not dropped: R decodes the header. If the sequence number matches the receiver's expected next sequence number exactly, it's stored in-order — copied into the receive buffer, marked valid, and the receive window advances (checking whether any already-buffered out-of-order messages are now the new in-order boundary too). If the sequence number is within the window but not the very next expected one, it's buffered (holding the out-of-order message for later) but **no ACK is sent** for it, per the protocol. If it's a duplicate or outside the window, it's silently discarded.
5. After processing (whether in-order or out-of-order-but-buffered), R sends an ACK back — the cumulative "last in-order sequence number" plus the current receive-window size.
6. That ACK travels back to the sender's machine, where thread R (same code, same thread, just handling the other socket's traffic) receives it, again subject to `dropMessage()`. If it survives, the sender slides its send window forward past every sequence number up through the acknowledged one, freeing those buffer slots, and updates its window size to the piggybacked receive-window value.
7. Eventually, `k_recvfrom()` on the application side notices the message is sitting validly in the receive buffer at the current read pointer and returns it to the application.

---

## Part D — Two real protocol bugs, found and fixed

The original submission scored 40/80. Both of these are correctness bugs in the flow-control/reliability logic itself — not typos, not style issues — and both were things a real transfer under actual packet loss would eventually trigger.

### Bug 1: a shrinking window could permanently strand already-sent messages

Thread S's timeout-check and retransmit logic both scanned only the range `[start_seq, start_seq + swnd.size)`. But `swnd.size` is the *receiver's currently-advertised* window, and it shrinks whenever the receiver's buffer fills up. If messages had already been sent earlier under a *larger* window, and the window later shrank, those already-sent sequence numbers fell **outside** the new scan range — meaning if one of them was lost, thread S would never notice it had timed out, and would never retransmit it. The receiver would then wait forever for a sequence number that was permanently stuck in limbo, hanging the transfer.

**Fix**: separated the two concerns that had been conflated into one loop bound. "Which new messages am I allowed to send" is correctly bounded by `swnd.size` (that's what flow control means). "Which already-sent messages need timeout-checking and retransmission" is *not* — it needs to cover the full send-buffer capacity (`SEND_BUFFER_SIZE`, 10 messages), scanning for any slot that's actually occupied (`wndw[j] != -1`), regardless of what the current window size has shrunk to.

### Bug 2: the exact deadlock the assignment PDF explicitly warned about

Quoting the spec directly: *"it sends a duplicate ACK message with the last acknowledged sequence number... and resets the flag (there might be a problem here – try to find it out and resolve!)"*. The original code cleared the `nospace` recovery flag the instant it *attempted* to send the recovery ACK — not once it was confirmed received. Since that ACK is subject to `dropMessage()` like any other packet, if it was lost, the flag was already cleared and the recovery branch would never fire again. The sender's window would be stuck at 0 forever with no mechanism left to un-stick it.

**Fix**: stopped treating a single send attempt as success. The `nospace` flag now stays set (and the recovery ACK keeps being re-sent every timeout cycle) until real evidence of resumed communication is observed — specifically, until a new DATA message actually arrives from the sender, which is direct proof it has resumed transmitting.

### Verified, not just reasoned about

Both fixes were validated with a real 150KB file transfer over loopback UDP, with the required 5% packet-loss simulation (`p = 0.05`) actively engaged:

| Metric | Result |
|---|---|
| Transfer completed | Yes — no hang, no crash |
| Output matches input | Byte-for-byte identical (`md5sum` match: `11b1acab7dd428f814083db5df6124bd`) |
| Messages transferred | 295 (294 × 512B + 1 partial 288B + EOF marker) |
| Average transmissions per message | 1.27 |
| Shared memory / semaphores after shutdown | Fully cleaned up — zero leftover IPC resources |

---

## Part E — Known limitations

- **Fixed `N = 25` maximum concurrent sockets**, set at compile time — not dynamically resizable.
- **Go-Back-N, not Selective Repeat** — a single lost message forces retransmission of the entire outstanding window, not just that message. Simpler to implement correctly, but less bandwidth-efficient under loss.
- **`get_shared_resources()` originally re-attached shared memory on every single library call** (also fixed this pass, with a plain per-process guard flag) — a correctness-neutral but wasteful pattern that would have accumulated unnecessary memory mappings over a long-running transfer.
- **Message headers are ASCII-bit-encoded** (one byte per bit) rather than packed into real bits — simple and explicit, but roughly 20 bytes of header overhead per message where a packed binary header would need 3-4 bytes.
- **`k_sendto`/`k_recvfrom` use O(256) or O(N) linear scans** to find free sequence numbers and buffer slots — fine at this scale (10-message windows, 25 sockets), would not scale to a large number of concurrent high-throughput sockets.

---

## Part F — Build order: how you'd construct this from nothing

1. **Get the shared memory and semaphores working first, in isolation.** Write a tiny test program that just creates the segments, attaches, and does a P()/V() from two processes — before writing any protocol logic at all. IPC setup bugs are much easier to debug without a protocol on top of them.
2. **Implement `k_socket`/`k_bind` against a stub `initksocket`** that does nothing but service the create/bind handshake — get a real UDP socket created and bound end-to-end before worrying about reliability.
3. **Get raw, unreliable send/receive working** — `k_sendto` buffers a message, a trivial version of thread S sends it immediately (no window logic yet), thread R receives and hands it straight to the receive buffer. Confirm a single message can cross the wire.
4. **Add the sliding window and cumulative ACKs**, still with no simulated loss — confirm a full file transfers correctly over a lossless channel first.
5. **Add `dropMessage()` and watch it break** — this is genuinely the right order: seeing your own protocol stall or corrupt data under real simulated loss is what surfaces bugs like the two described in Part D. Building the retry/timeout logic *before* you can watch it fail under loss means you're debugging blind.
6. **Add the garbage collector last** — it's an orthogonal concern (process lifecycle, not protocol correctness) and easiest to verify once the core transfer logic is already solid.
