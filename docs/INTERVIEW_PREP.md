# KTP Socket Library — Interview & CV Prep

A reliable transport protocol built from scratch on raw UDP — sliding-window flow control, Go-Back-N retransmission, System V shared memory/semaphores, and a real bug-hunt story with two genuine protocol-correctness fixes, verified under actual simulated packet loss.

---

## Candidate CV entry, in your CV's own style

Matched to your current résumé's format (verb-led, bolded metrics/technical terms, one line per bullet). Fill in the actual instructor's name — not guessed here.

> **KTP: Reliable Transport Protocol over UDP** | Networks Laboratory | Prof. \_\_\_\_\_\_\_\_\_\_ · Feb 2025

- Engineered a **reliable, message-oriented transport protocol** from scratch over raw **UDP** sockets, implementing **Go-Back-N** sliding-window flow control with cumulative ACKs and 8-bit sequence numbering
- Built the protocol as a **multi-process C library** using **System V shared memory** and **semaphores** for cross-process state, with two **pthreads** (`select()`-driven receiver, timer-driven retransmitter) and a **garbage-collector** process reclaiming sockets from crashed clients
- Identified and fixed **two live protocol-correctness bugs** — a window-shrink condition that could permanently stall a transfer, and a one-shot recovery-ACK race that could deadlock the sender's window at zero — both reproducible only under real packet loss
- Validated the fix with a **150KB** end-to-end file transfer under **5%** simulated packet loss, achieving byte-for-byte correctness (checksum-verified) at **1.27** average transmissions per message

---

## The one-breath pitch

> This is a from-scratch implementation of a reliable transport protocol — think "build the reliable part of TCP yourself" — sitting on top of raw UDP sockets, which give you no guarantees at all: no ordering, no delivery confirmation, no flow control. I implemented sliding-window flow control with Go-Back-N retransmission: the sender and receiver each track a window of in-flight sequence numbers, the receiver cumulatively acknowledges the last in-order message it's seen and piggybacks its available buffer space, and a background thread retransmits the whole outstanding window on timeout. The whole thing runs as a multi-process C library — System V shared memory holds the protocol state so multiple independent client processes can each have their own reliable socket, protected by semaphores since two background threads and however many client processes are all touching that memory concurrently. The part I'd actually lead with in an interview: I went back after grading and found two real, live protocol bugs that only show up under actual packet loss — one could permanently stall a transfer, the other was the exact deadlock scenario the assignment spec explicitly warned students to find and fix. I fixed both and verified it with a real 150KB transfer under 5% simulated loss, byte-for-byte correct.

---

## Architecture, at a glance

```
User process (user1.c)                    User process (user2.c)
   │ k_sendto() -- buffers only               │ k_recvfrom() -- reads buffer
   ▼                                            ▲
┌─────────────────────────┐            ┌─────────────────────────┐
│  Shared memory (SM[i])   │            │  Shared memory (SM[i])   │
│  send buffer, swnd       │            │  recv buffer, rwnd       │
└─────────────────────────┘            └─────────────────────────┘
   ▲              │                            │              ▲
   │  Thread S     │ UDP sendto()   UDP recvfrom()│      Thread R
   │ (timer, GBN   │  ──────────────────────────▶│  (select(),
   │  retransmit)  │  ◀── ACK (cumulative seq,    │   dropMessage(),
   └───────────────┘       piggybacked rwnd) ─────┘   window update)

initksocket: creates shared memory + semaphores, starts threads
             R / S / G, services k_socket()/k_bind() requests
Thread G: periodically reclaims sockets whose owning process died
```

**Stack:** C · UDP sockets · System V IPC (shared memory, semaphores) · POSIX threads · `select()`

---

## Decisions worth explaining, not just naming

| Decision | Why |
|---|---|
| Go-Back-N over Selective Repeat | Simpler correctness story — one cumulative ACK, retransmit the whole window on timeout. Costs bandwidth under loss (retransmits messages that may have actually arrived), but is far easier to reason about and get right than per-message selective retransmission with a receive-side reorder buffer. |
| System V shared memory over, say, a Unix socket or pipe between processes | Multiple independent client processes need to share live, mutable protocol state (windows, buffers, timers) with two background threads — that's inherently a shared-memory problem, not a message-passing one. A pipe would mean constantly serializing/deserializing state on every access. |
| `select()` in a single thread over one thread per socket | One thread blocking on `select()` across all active UDP sockets scales to `N=25` sockets without `N` OS threads context-switching. The tradeoff is a global lock around shared memory during processing, which is fine at this scale and load. |
| Separating "send new" (bounded by receiver's window) from "retransmit on timeout" (bounded by the full send buffer) | This is literally the bug fix — conflating them into one loop bound was the root cause of the window-shrink stall. Worth explaining as the concrete lesson: flow control (how much *new* stuff to send) and reliability (which *already-sent* stuff needs retrying) are two different concerns that happen to share a data structure, and bounding both by the same shrinking number was the mistake. |
| Keep retrying the recovery ACK until observed resumption, not until attempted | The naive fix would be "just don't drop this specific packet type" — but that's not available to you (loss simulation applies uniformly, and should). The real fix is making the recovery mechanism self-healing: keep re-announcing until you have positive evidence it worked, not until you've merely tried once. |

---

## Questions to expect, and how to answer them

### "Walk me through what happens when a message is sent."
Use the trace in the technical doc: `k_sendto()` only buffers the message and returns immediately — it's thread S, waking up every T/2 seconds, that actually calls UDP `sendto()`, and only for messages within the current window that haven't been sent yet. Being able to say precisely *where* buffering ends and real transmission begins is the detail that separates a real answer from a paraphrase.

### "Tell me about a bug you found and fixed." (your best story here — use it)
Walk through the window-shrink bug plainly:
1. **What it was**: thread S's timeout-check and retransmit loops were bounded by the receiver's *current* advertised window size, not by what had actually already been sent.
2. **How you found it**: reasoning about what happens when the window shrinks after messages are already in flight under a larger window — those messages fall outside the new scan range.
3. **Why it happened**: the code conflated two different concerns — "how much new data can I send" (correctly bounded by the current window) and "which already-sent data needs retry tracking" (incorrectly bounded by the same number) — into a single loop range.
4. **The fix**: separated them. New sends stay bounded by the current window size; timeout-checking and retransmission scan the full send-buffer capacity instead.
5. **The lesson**: a "window size" can mean two different things depending on which side of a not-yet-drained buffer you're looking from, and using one number for both is exactly the kind of bug that's invisible until the window actually shrinks mid-transfer under real conditions.

### "What was the second bug — the one the assignment specifically warned about?"
"The receiver has a recovery mechanism: if its buffer was full and a sender's window got stuck at zero, it periodically re-announces its window state once space frees up. The bug: the code cleared the 'needs to re-announce' flag the moment it *attempted* to send that recovery message, not once it was confirmed received. Since that message is just as subject to simulated packet loss as anything else, if it got dropped, the flag was already cleared and the recovery branch would never fire again — permanent deadlock. The fix: don't clear the flag on attempt, clear it only once you see real evidence the sender resumed — specifically, when a new DATA message actually arrives. That turns a fragile one-shot notification into a self-healing periodic retry." Knowing this is a distributed-systems classic (roughly analogous to TCP's persist-timer problem for a zero-window deadlock) is a strong thing to mention if asked why this pattern matters beyond this one assignment.

### "How did you verify the fix actually worked, not just that it compiled?"
"I didn't trust a static read-through for a concurrency/timing bug like this — I actually ran it. Built the library and both test programs, ran the init process and both user programs for real, transferred a 150KB file over loopback UDP with the required 5% packet-loss simulation genuinely active, and confirmed the received file was byte-for-byte identical to the original via checksum. The transfer completed without stalling despite both bug conditions being live during the run, and the shared memory and semaphores were fully cleaned up on shutdown — that combination is what tells you the fix is real, not just plausible."

### "Why Go-Back-N specifically, and what would you change for a slower or lossier link?"
"Go-Back-N trades bandwidth efficiency for implementation simplicity — one cumulative ACK, no need to track which specific messages within a window succeeded. Under low loss that's a fine trade. Under high loss or a long, slow link, retransmitting the whole window for one lost message gets expensive fast, and that's exactly where Selective Repeat earns its complexity — acknowledging and retransmitting individual messages instead of the whole window."

### "What would you improve if you kept working on this?"
Selective Repeat instead of Go-Back-N for better behavior under high loss; a packed binary header instead of the current one-byte-per-bit ASCII encoding, to cut per-message overhead; and moving the `O(256)`/`O(N)` linear scans in `k_sendto`/`k_recvfrom` to something that doesn't degrade if window or socket counts grew significantly.

---

## Limitations to acknowledge confidently

- **Go-Back-N, not Selective Repeat** — a deliberate simplicity/efficiency tradeoff, not an oversight; say so plainly if asked.
- **Fixed `N = 25` socket limit**, compile-time constant, not dynamically resizable.
- **Header encoding is intentionally simple** (one byte per bit) rather than a packed binary format — explicit and easy to debug, at the cost of overhead per message.
- **Linear scans for free sequence numbers/buffer slots** — correct and fine at this scale, would need real data-structure work to scale further.
