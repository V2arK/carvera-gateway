# carvera-gateway design

## Problem

The Makera Carvera Air (stock firmware v1.0.8, `makera` framed protocol) talks to one
controller at a time. The owner is one person with several devices: a Raspberry Pi 5 with a
7" touchscreen next to the machine, a laptop, and an Android phone. He wants every device's
controller app connected at the same time, seeing live state, and able to operate the
machine, switching devices without disconnecting anything.

## Goals

- G1. One process on the Pi owns the only machine link (USB FTDI serial).
- G2. Any number of controller clients connect at once: the Pi's local Carvera Community
  Controller (`127.0.0.1:2222`) and remote Community / official Makera controllers
  (desktop and Android) over TCP 2222, found through UDP 3333 discovery.
- G3. Every client shows live status at all times, and shows "no communication" when the
  machine is not reachable.
- G4. All clients are equal: any client can send any command at any time, and the gateway
  never disconnects a responsive client (see Clients). There is no notion of an active or main client.
- G5. Hold, resume, halt, and the job Pause/Resume/Stop buttons from any client reach the
  machine without waiting behind other clients' commands.
- G6. File upload and download of any size work from any client.
- G7. No permission differences between clients (owner's decision).
- G8. Runs as a systemd service; survives client crashes, client reconnects, and USB unplug.

## Non-goals

- Multiple people operating at once; conflict resolution beyond first-come-first-served.
- Changing the firmware or the controller apps.
- A web UI. (Phone access is through the Android controller apps.)
- Wi-Fi link to the machine. The machine's own Wi-Fi is turned off
  (`config-set sd wifi.enable false`).
- Caching replies or files to save machine round trips. (The one exception is a fallback copy of `/sd/config.txt`; see Config file.)

## Facts the design rests on

Protocol details, with sources, are in [protocol.md](protocol.md). The load-bearing ones:

- Machine replies carry no request id; a reply belongs to whatever was asked last.
- Clients poll `?` about every 0.2 s (Community) / 0.3 s (official). Community shows
  "Waiting on Comms" after 1.5 s without status; official disconnects after 10 s and
  reconnects. Both reconnect when the socket closes.
- The firmware answers `?` from its idle loop independently of its command queue, as an
  81 frame that cannot be confused with command output.
- The serial receiver drops frames whose LEN exceeds 513 and A2 text that does not fit its
  255-byte ring buffer; it has no software buffer (16-byte UART FIFO, polled from the idle
  loop) and never reports dropped frames.
- TCP clients transfer files in 8192-byte packets; serial transfers use 128-byte packets.
  During an upload the client waits at most 40 s for any frame; during a download it sends
  B6 after 5 s of silence and gives up after 50 errors.
- While the firmware is in a file transfer it processes neither status queries nor halt.
  On a host B5 it leaves the transfer at once (sending no B5 back), keeps serving its idle
  loop, and prints an error text about 1 s later.
- `abort`, `suspend` and `resume` (the job Stop/Pause/Resume buttons) are A2 text lines.
- `$J` prints nothing on success; `$X` prints only when halted; `$H`, `G28`, `G38.x`, `M6`
  print `ok` only after the motion finishes.
- Error output arrives as several 90 frames (`error:`, reason, `Entering Alarm/Halt state\n`).
- A new client sends a raw `echo echo` probe and must receive nothing until it sends its
  first valid frame, or it selects the wrong protocol.
- The official controller treats every 90/81/82 frame as one line, so machine frames are
  relayed byte-for-byte, never merged or split.

## Architecture

```
  clients (TCP 2222)                 gateway (Go, one process)                 machine
 ┌──────────────┐   frames   ┌──────────────────────────────────────┐  serial ┌───────────┐
 │ Pi HMI (lo)  │──────────▶ │ server ─▶ route ─▶ machine.Link       │ ──────▶ │ Carvera   │
 │ laptop       │◀────────── │    ▲         │      ▲     │           │ ◀────── │ Air       │
 │ phone        │            │    │   status.Cache  files (relay)    │         └───────────┘
 └──────────────┘            │  discovery (UDP 3333)                 │
                             └──────────────────────────────────────┘
```

| Component | Responsibility |
|---|---|
| `frame` | Encode/decode/scan makera frames; CRC-16/XMODEM; size limits. |
| `proto` | Classify client frames; per-command end rules; broadcast-class text. |
| `status` | Latest 0x81 payload and its age. |
| `machine.Link` | Owns the serial port. Single writer with pacing; 200 ms status ticker; transaction queue; priority lines; realtime bytes with halt confirmation; exclusive transfer sessions; reopen after errors. |
| `files` | Streaming relay of client uploads/downloads between 8192-byte client packets and 128-byte machine packets. |
| `server` | TCP accept, per-client read/write loops, probe silence, routing, broadcast. |
| `discovery` | Machine-style UDP 3333 advertisement. |
| `gateway` | `Run(ctx, Config, Opener, net.Listener, *slog.Logger)`: wires everything; used by `cmd/carvera-gateway` and end-to-end tests. |
| `fakemachine` (tests) | Firmware 1.0.8 model built from protocol.md. |

## Behaviour

### Serial writes
- One goroutine writes. After each frame it waits a pacing gap (default 5 ms) before the
  next. The gap is a config value because the safe minimum is only known on hardware.
- The firmware has no receive interrupt and no software receive buffer: input waits in
  the LPC1768's 16-byte UART FIFO and is read only in `on_idle`, one frame per pass, which
  alternates with running one queued console line (`SerialConsole.cpp:55-61,333-372`,
  `main.cpp:315-321`). Transmit blocks (`serial_putc` spins), so a pass is delayed by any
  reply being sent (an 81 takes about 19 ms) and by any handler that does not pump
  `ON_IDLE` (e.g. `config-set` rewriting `config.txt`); motion, `M6` and `safe_delay` waits
  do pump it. Only the first 16 bytes written between two passes survive; a truncated frame
  also swallows the head of the next one while the parser waits up to 100 ms for it.
  Verified on hardware: a `?` followed 5 ms later by an A2 or B0 loses the second frame
  (protocol.md "Lost frames when writing during a status reply").
- Rule: never have more than one unconsumed frame outstanding. The Run loop keeps one
  gate record:
  - the unanswered `?` (its sequence number; cleared when its 81 has been received in full,
    or after 1 s — one expiry, also used for status-age bookkeeping);
  - the in-flight transaction (cleared by its end rule, as before);
  - the time of the last out-of-band frame: any A1 byte, priority line or B5.
  Writes are gated, not slept: the Run loop defers a write and re-evaluates it when an 81
  completes, a transaction ends, or a timer fires; neither the Run loop nor the writer
  goroutine sleeps waiting for the machine (the post-cancel 50 ms gap is a timer too).
  - A poll tick never stacks a second `?`: if a `?` is unanswered the tick is dropped
    (the next tick retries); if an out-of-band frame was written less than 40 ms ago the
    `?` is deferred until 40 ms after it, not dropped, so a 200 ms halt re-send can never
    starve polling. A deferred `?` is written no later than 40 ms after the first
    out-of-band frame that deferred it, and, when that 40 ms deferral ends, goes out before
    any later out-of-band frame except a halt or feed-hold byte (`0x18`, `!`), so a client streaming the 0x1A jog keepalive cannot postpone it. Polling continues during transactions (one `?` fits in the FIFO and
    long waits answer it).
  - An A2 line or a B0 is written only when no `?` is unanswered, no transaction is in
    flight, at least 50 ms have passed since a transfer session ended (the firmware
    prints its download/upload text then), and at least 40 ms have passed since the first
    out-of-band frame that held it (its handler may be busy or still printing, e.g.
    `abort`'s reply); later out-of-band frames do not extend that hold, so a stream of
    keepalive bytes cannot starve lines. A priority line restarts the hold each time it
    is written, counted from the later of the write and the hold still running: the
    firmware runs back-to-back priority lines one after another, each busy with its
    handler and reply (they are re-sent at most every 2.5 s, so they cannot starve
    lines). After an unanswered `?`
    expires, lines and B0 also wait until the next 81 arrives plus 100 ms: a firmware
    deaf for longer than the expiry may hold that `?` and a truncated next one in its
    FIFO, and its parser swallows whatever arrives in the following 100 ms.
    After a halt-loop B5 the 50 ms gap before its 0x18 also holds polls back, so that
    deferral lasts 50 ms rather than 40 ms.
  - An out-of-band frame (A1 byte, priority line, B5) is written at once if no `?` is
    unanswered; otherwise as soon as that 81 arrives, but never later than 100 ms after it
    was queued (a moving machine answers in about 35 ms; a `?` that is never answered, e.g.
    while the firmware is stuck in an untracked transfer, must not hold a halt). Whenever
    the unanswered-`?` gate opens (its 81 arrives or it expires), pending out-of-band
    frames are written before any `?`. The halt loop's B5 and its 0x18 50 ms later
    each follow this rule.
  - Inside a transfer session the protocol is lock-step and polls are paused, as before.
- The host sees machine output in chunks about 16 ms apart (observed; inferred to be the
  FTDI latency timer), so no rule relies on timing gaps between received bytes.
- A2 text is trimmed of trailing CR/LF; empty lines are dropped; lines longer than
  254 bytes are rejected (logged, the sender gets 90 `error: line too long\n`).

### Status (G3)
- The gateway sends `?` every 200 ms except while a transfer session holds the link,
  and stores each 0x81 reply in `status.Cache` with its arrival time. 81 frames never go
  to clients directly and never count as command output.
- A client's `?` is answered from the cache with an 0x81 frame if the cached status is
  younger than 1.5 s, or if a transfer session is running (the machine is deaf then; the
  last status is served unchanged). Otherwise the client gets no reply, so its UI shows
  that communication is lost.

### Realtime and priority (G5)
- A1 `!`, `~`, `0x18` from any client are written ahead of everything queued.
- If a transfer session holds the link, `machine.Link` itself (the only writer) cancels it:
  it writes B5 to the machine, marks the session cancelled (the session owner's pending and
  later `Send`/`Recv` return `ErrCancelled` at once), waits 50 ms, then writes the byte.
  The client of the cancelled transfer receives B5.
- Halt confirmation: after `0x18` has been written the link watches for the firmware's
  halt text (`ALARM: Abort during cycle` or `HALTED`) or a status whose state is `Alarm`
  from a `?` written after the `0x18`; halt text that arrives before the `0x18` went out
  says nothing about it. While the confirmation loop runs, `Open` returns `ErrBusy`.
  The loop also stops when any client sends `$X` or `M999` (the operator has seen the halt
  and is unlocking), and concurrent halts share one loop. Until one
  arrives it writes `0x18` again every 200 ms, for at most 30 s, and every 1 s it writes B5
  first and that tick's `0x18` 50 ms after it. The B5 is written whether or not the link
  knows of a transfer: after a gateway restart, a port drop mid-transfer or a lost machine
  reply the firmware may still be in a transfer nobody tracks, deaf to `0x18`, and outside
  a transfer it ignores B5. (A cancelled firmware may ignore the first B5 and stay deaf for
  up to 29 s; status may show `Tool`/`Pause` instead of `Alarm`.)
- A2 lines `abort`, `suspend`, `resume` are priority lines: written ahead of the queue
  (cancelling a transfer session first, like realtime bytes), without waiting for the
  in-flight transaction to end. Their output is broadcast. Each is confirmed by its reply
  text and re-sent every 2.5 s, at most 3 writes in total, until confirmed (on hardware the
  firmware printed `Suspending …` and `Aborted …` about 2 s after the line while the
  machine moved, because it runs console lines between queued moves; a 500 ms re-send only
  produced repeated `Already suspended!` / `Not currently playing` replies):

| Line | Confirmed by 90 text starting with |
|---|---|
| `abort` | `Aborted`, `Not currently playing` |
| `suspend` | `Suspending`, `Suspended,`, `Already suspended` |
| `resume` | `Resuming`, `Playing file resumed`, `Not suspended` |

- Only the newest priority line is re-sent: a new one drops the pending re-sends of the
  earlier ones, because the last operator intent wins (an unconfirmed `resume` must not be
  re-sent after a `suspend`, nor anything after an `abort`).
- Pending re-sends of a priority line are dropped as soon as any client queues `play`.
- Only the halt byte stops the machine immediately: the firmware runs `abort`, `suspend`
  and `resume` only after a blocking command in progress (`$H`, `G28`, `G38.*`) finishes.
- Other A1 bytes (e.g. the 0x1A jog keepalive) are forwarded when no transfer session runs,
  dropped otherwise.
- Every realtime byte (except the 0x1A keepalive), priority line and B5 written to the
  machine is logged at Info with its origin: the client id and remote address, or
  `gateway` for halt-loop and session-cancel frames. (On hardware a feed hold `!` appeared
  whose sender could not be identified.)

### Command queue and reply routing (G4)
- All other A2 lines from all clients go into one FIFO and are sent one at a time. A
  line is never held for long, because a jog, spindle or `play` line that runs long after
  it was sent moves the machine when the operator no longer expects it. A line is refused
  with 90 `error: Machine is busy.\r\n` (the firmware's own text, which the controllers
  already show) instead of queued:
  - while a transfer session holds the link and the machine has not yet ended the
    transfer (sent B4 or B5); after that the session only relays closing text, and the
    transfer's own client may already send its next line, so lines queue again;
  - when its client already has 32 lines queued, except `$X` and `M999` (the operator
    clearing a halt), which are still refused during a transfer.
- A query identical to one its client already has queued (`version`, `model`, `ftype`,
  `time` without an argument; repeated polls while the machine is slow) is
  dropped without a reply. No other line is ever deduplicated: a macro arrives as one
  frame per line, and its repeated motion lines must all run.
- A queued line that waited more than 10 s is removed and refused with the same busy
  error. Time spent behind a blocking (120 s) command does not count, so lines queued
  after `$H` or `M6` run when it finishes.
- When the 32-line limit or the 10 s rule refuses one of a client's lines, every line of
  that client still in the queue (not yet written to the machine) is refused with it,
  each with the busy error, so a macro sent as a burst never runs half-way. Lines already
  written are not affected.
- A transaction is one line plus the machine output until its end rule:

| Command | Ends on | Time limit |
|---|---|---|
| `ls`, `rm`, `mv`, `mkdir` | an 84 or 85 frame | 5 s |
| `diagnose` | not a client transaction: answered by the diagnose cache (see "Switch state (diagnose)") | — |
| `version`, `model`, `ftype`, `time` | a 90 frame starting with `version = ` / `model = ` / `ftype = ` / `time = ` | 5 s |
| `$H`, and G-code lines with a `G28`, `G38.*`, `M6` or `M490`–`M499` word anywhere (see below) | a complete line `ok` or `error...` | 120 s |
| `$J ...`, `$X`, `time <n>`, `play`, `goto`, `progress`, `config-*`, `echo`, `cat`, anything not listed | the end marker (below) | 5 s |
| other G/M/T/S lines and `$` lines | a complete line `ok` or `error...` | 5 s |
| `buffer <G-code>` | the end marker | 120 s if its G-code is a blocking line as above, else 5 s |

- Blocking words are found by scanning every word of a G-code line (one whose first word
  is a G/M/T/S word), so `T3 M6` counts. Words may be glued (`M6T3`, `M6T-1` are `M6` and
  `T3`/`T-1`) and zero-padded (`M06`, `G028`); a `.<subcode>` is ignored (`G38.2`,
  `M490.1`), and the number must match exactly, so `M600`, `M61` and `M60` are not `M6`.
  Comments (`(...)`, `; ...`) are skipped. `buffer` hands its argument to the firmware's
  G-code parser, so its G-code words decide the limit; what `buffer` prints back is not
  documented, so the end marker ends it.

- End marker: for commands whose output has no recognisable end, the link sends the
  command and `echo gw<N>` (N = a counter modulo 1000) in one A2 frame, `"<cmd>\necho gw<N>"`; the
  firmware splits stored text at `\n` and runs the two lines in order (one frame, so no
  extra receive-buffer pressure). The gateway is the firmware's only stream, so the
  90 `echo: gw<N>\r\n` reply marks the end of the command's output exactly. That reply is
  swallowed; any other `echo: gw…` reply (a stale marker) is swallowed too. The 254-byte
  limit applies to the combined payload.

- "Complete line" means the 90 payloads received in this transaction, concatenated, contain
  a line (ending in `\n`) equal to `ok` or starting with `ok ` or `error`; for `error`, the
  transaction continues until `Entering Alarm/Halt state` or 150 ms of quiet.
- Repeated `0x18` and priority lines may print repeated ALARM or status lines on every
  client; this is accepted.
- Output inside a transaction goes to the requesting client only, except broadcast-class
  90 text (starts with `ALARM`, `ERROR`, `HALTED`, `echo:`, `Done ATC`, `Done printing`,
  `[PRB:`, `Aborted`, `Not currently playing`, `Suspend`, `Playing file resumed`,
  `Job restarted`, `Resuming`, `Not suspended`, `Already suspended`), which goes to all
  clients. The list covers every priority-line confirmation, so replies to re-sends are
  broadcast too.
- Output outside any transaction is broadcast, except a stray 90 `ok\r\n`/`ok\n`, which is
  dropped (it belongs to a transaction that already timed out).
- Raw (unframed) machine bytes go to the requester inside a transaction and are discarded
  outside one.
- B-frames from a client that has no transfer running are dropped.

### Files (G6)
Transfers are relayed while they happen; nothing is buffered beyond one client packet.
Only one transfer runs at a time. A client sending B0 while another transfer runs, or
while a 120 s-limit command is in flight, or while a priority line is still being re-sent
(the re-send must not land inside the transfer; until the line is confirmed or its
third write at 5 s has waited its 2.5 s, i.e. up to 7.5 s after a Pause/Stop press), or when the link cannot be had within
5 s, gets
B5 and 90 `error: Machine is busy.\r\n`. Each transfer runs in its own goroutine, fed with
the client's B-frames by the connection's read loop (which keeps routing `?` and realtime).
The follow-up route (below) is set only for a transfer whose B0 reached the machine; a
refused transfer, or one that failed before its machine B0, leaves later text broadcast,
because the firmware prints nothing about it.

Upload (client → machine):
1. Client B0 `upload <path>` + B1 md5. Gateway opens a transfer session, sends machine
   B0, waits 200 ms (the firmware is creating files on the SD card and is not reading),
   sends the client's B1 unchanged; replies client B2 `ok\r\n`.
2. Client B2 `total,P`. If `total` is 0 the client gets B5 and 90 `error: empty file\r\n`.
   Otherwise the gateway requests client packet `total` (B3 seq=total) to learn the exact
   size: `size = (total-1)*P + len(last)`.
3. Machine B2 `ok\r\n` → gateway sends machine B2 `ceil(size/128),128`.
4. Machine B3 seq k → gateway serves bytes `[(k-1)*128, min(k*128,size))`, requesting client
   packet `((k-1)*128)/P + 1` when it is not the one held (clients seek on any seq).
5. Machine B4 `ok\r\n` → client B4 `ok\r\n`; session released. The machine's following 90
   text (`#Info: decompart`, `Info: upload success`, errors) goes to the uploader until
   5 s pass with no such text (the link's follow-up route).
6. Machine B5 or client B5 or client disconnect → B5 to the other side; release.
7. Machine retries: machine B6 → resend the last frame sent to the machine; machine B1
   (a re-request for the MD5) → resend the client's B1; a repeated machine B2 `ok\r\n` →
   resend the machine B2 view (or, before the size is known, keep waiting for it).

Download (machine → client):
1. Client B0 `download <path>`. Gateway opens a session, sends machine B0.
2. Machine B1 md5 → relayed to the client immediately.
3. Client B5 (its cached MD5 matched) → machine B5; release. Client B2 → machine B2 empty.
4. Machine B2 `total,128` → client B2 `ceil(total/64),8192`.
5. Client B3 seq n → gateway requests machine packets `(n-1)*64+1 … min(n*64,total)`,
   concatenates, sends client B3 n.
6. After the last machine packet the gateway sends machine B4; machine B4 `ok\r\n` and the
   client's B4 → client B4 `ok\r\n`; release. Following `Info: download success` text goes
   to the downloader until 5 s pass with no such text (the link's follow-up route).
7. Client B6 → resend the last client frame. Machine B6 → resend the last frame sent to
   the machine. Machine or client B5 / disconnect → B5 to the other side; release.

### Config file
Every controller downloads `/sd/config.txt` when it connects, gated on seeing `Idle` and
not playing (Community `main.py:6101-6114`, official `makera.py:3832`). Both keep a local
copy and cancel with B5 right after the machine's B1 when the MD5 matches. The firmware
refuses any download unless its motion queue is idle (`Player.cpp:1515`: B5 +
`error: Machine is busy.`), and the gateway refuses a transfer while another one runs. The
owner sees repeated "config download failed" errors when connecting during a job; the
exact moment the app attempts the download is not established. So the gateway keeps a
fallback copy and uses it only when a config download would otherwise be refused.

- For `config.txt` the firmware computes the real MD5 of the file for B1 (it is not the
  `.md5` side file, which covers only `gcodes/`), so B1 identifies the content exactly.
- Remember: on every relayed download of `/sd/config.txt`:
  - if the machine's B1 differs from the stored MD5, the stored copy is forgotten;
  - if the client completes the download, the bytes and B1 are remembered;
  - if the client cancels with B5 after B1 and the gateway holds no bytes for that MD5,
    the gateway keeps the session and downloads the rest itself (the machine is idle and
    the link is already held; about 1-2 s, only at connect), then remembers it. If that
    pull fails, nothing is remembered. From the machine's B1 on (so also during the pull) client
    lines are queued, not refused (the client sends `time`/`ftype`/`diagnose` or `time`/`model`/`version` right
    after its B5); they run when the pull ends. The pull sets no follow-up route, and its
    `Info: download success` text is dropped (the client asked to cancel).
  A remember is dropped if a forget happened after that download's B0 (the forget
  generation is captured before B0 is sent to the machine). A zero-length
  file is never remembered.
- Persist: one file `<state dir>/config.txt.copy` holding the MD5 line, a newline and the
  bytes, written to a temp file, fsynced, renamed, and the directory fsynced. On load the
  bytes' MD5 must equal the header, else the file is ignored. State dir from `-state-dir`
  (default `/var/lib/carvera-gateway`); if it cannot be used the gateway logs a warning and
  keeps the copy in memory only.
- Fallback: a client `download` whose unescaped path is exactly `/sd/config.txt` is first
  relayed normally. It falls back when the gateway cannot open a session (busy), or when the
  machine answers B5 before its B1 followed by the text `error: Machine is busy.` (a B5
  for other reasons, e.g. a missing file, reaches the client as today). In a fallback the
  client has received nothing yet; the machine's refusal text is not forwarded, no
  follow-up route is set, and, if a copy exists, the client is served from it without the
  link (client B1 = stored MD5; client B5 ends it; B2 → `ceil(len/8192),8192`; B3 seq n →
  bytes `[(n-1)*8192, min(n*8192,len))`; client B4 → B4 `ok\r\n` and 90
  `Info: download success: /sd/config.txt.\r\n`; client B6 → resend the last frame). With
  no copy the client gets B5 + `error: Machine is busy.\r\n` as today.
- Forget: the copy (memory and disk; memory even if the disk delete fails, logged) is
  dropped when a client line is accepted for the machine whose first word
  (case-insensitive) is `config-set`, `config-restore`, `enable_4th_hd` or
  `disable_4th_hd`, or that is an `mv`/`rm` line containing `config.txt` (dropped again
  when that line's transaction ends, so a download that ran before the line executed
  cannot restore the old file); and when an
  upload B0's path, unescaped and with a trailing `.lz` removed, is `/sd/config.txt`
  (dropped at B0 and again when that upload ends, because the firmware decompresses after
  B4). `config-default` writes only `config.default` and does not forget. The gateway never
  starts a transfer on its own except the pull above, inside a session a client opened.

### Switch state (diagnose)
Switch and sensor state (light, vacuum/power fan, spindle fan, tool-sensor power, probe
charger, external output, endstops, e-stop) exists only in the firmware's `diagnose`
reply, an 82 frame `{S:..|L:..|V:..|F:..|G:..|T:..|C:..|E:..|P:..|I:..}`
(`SimpleShell.cpp:931-1074`). Each app asks for it once at connect and every 0.5 s while
its diagnose popup is open, so a switch changed from one device stays stale on the
others. The gateway keeps one copy and shares it.

- Cache: the last 82 wire frame, its arrival time, and a dirty flag set at the moment of
  any trigger below. A read clears it only if the read was written after the latest
  trigger. A machine 82 frame never goes to clients directly; it updates the cache (also
  when it arrives late, or during a session) and answers waiting clients.
- One outstanding read: the gateway writes `diagnose` itself as an internal transaction
  (client id 0, never refused as busy, outside every client's queue limits), only when no
  client line is queued, no session, halt loop or pending priority re-send exists, and no
  earlier gateway `diagnose` is still unanswered. A read that gets no 82 within 500 ms ends
  as a transaction (the queue moves on) but stays outstanding: no further `diagnose` is
  written until its 82 arrives, the link reopens, a halt is confirmed, or 60 s pass. The
  firmware keeps unrun console lines in a 255-byte ring and drops new ones when it is full
  (`SerialConsole.cpp:196-202`), and it runs no console lines during a G4 dwell, `$H`, a
  tool change or probing, so stacked reads would push out `abort`/`suspend`.
- Client `diagnose`: one pending request per client; a duplicate while one is pending is
  dropped without reply (Community parses exactly one 82 per request and logs any extra,
  `Controller.py:2064-2069`). The request is answered only after every line that client
  sent before it has ended, so the reply includes the client's own switch changes. It is
  answered from the cache if the cache is clean and younger than 400 ms (the popup polls
  every 0.5 s to watch endstops, probe, cover and e-stop inputs, which change without any
  trigger), otherwise with the next read's reply; during a transfer session, or if no
  reply comes within 2 s of the request (counted from the request, also when it waits
  behind the client's own long line such as `$H`), with the last cached frame (no reply
  if there is none).
- With `-sync-clients` off (default) the gateway reads only for client requests. With it
  on, it also reads when dirty and on a slow refresh, and pushes:
  - Triggers: the end of any client line with, on any of its `\n` lines, an M or S word,
    `$H`, `G38.*`, `$X`, `M999`, `play`, `abort`, `suspend`, `resume`; a halt or
    priority-line confirmation; a session end; a link reopen; a change between
    consecutive 81 frames in state name, `H:` present or not, spindle target zero or
    not, tool number, `L:` fields, vacuum/ext-out mode flags. A triggered read waits 150 ms after the trigger.
  - Slow refresh: every 10 s while at least one client is connected and no session runs.
  - While the last 81 frame carries `P:` (a job is playing) only the slow refresh and
    client requests read.
  - Push: after each read, a client whose last received 82 differs from the new one in any
    field except `RSSI` gets the new frame unsolicited. Stock Community Controller logs
    unsolicited diagnose lines instead of parsing them, so the flag is meant for the
    patched app (see "Controller patch"); the official app parses every diagnose line.

### Downloads while a job runs
The firmware's only download check is an idle motion queue (`Player.cpp:1515`), which is
true at moments inside a job (hardware: status `Idle` with `P:` during a job). An accepted
download leaves the firmware deaf to new G-code and to halt for the whole transfer, and a
refused one still blocks it for 1 s (`safe_delay_ms(1000)`, `Player.cpp:1515-1527`).
So while a job may be active, no download (config or otherwise) is relayed to the
machine. "Job may be active" holds when the last 81 frame carries `P:` or its state is not
`Idle`, when there is no 81 younger than 1.5 s, and from the moment a `play` line is
written (or a `Playing /` text is seen) until an 81 answering a `?` written after that
moment shows `Idle` without `P:` (the first 81 after `play` can be up to 200 ms away, and
the patched app downloads the announced file at once). Only `play` and `Playing /` mark a
job at once; a job started otherwise (e.g. `M32`) is caught by the next 81 with `P:`.
While a job may be active, the download
is served from a stored copy if one exists, otherwise refused at once with B5 +
`error: Machine is busy.\r\n`. Status polls stop during a transfer session, so a
download that arrives straight after a long transfer is refused as busy until the next
81 arrives (about 200 ms later); the client's retry then goes through.

### Files uploaded through the gateway
An app that did not start a job has no copy of the playing file, so it cannot show the
job's G-code or follow its progress, and the machine cannot be asked for it while it runs.

- Keep: while an upload is relayed, its bytes are written by offset (clients seek) into a
  temp file under `<state dir>/files/`. When the machine confirms with
  `Info: upload success` (decompression of `.lz` runs after B4 and can fail,
  `Player.cpp:1446-1455`), the temp file is renamed into place with an index record:
  normalised remote path, the client's B1 MD5 (the MD5 of the uncompressed file, which the
  firmware also stores and serves, `Player.cpp:1186-1190,1531-1541`), and a SHA-256 of the
  stored bytes for integrity. The stored bytes are what was uploaded (the `.lz` form when
  the client compressed it, which is what the firmware serves for that path). Total size
  is capped at 200 MiB, oldest evicted first; a larger file is not kept. Files are served
  from disk, not memory. An entry whose bytes fail the SHA-256 check on load is dropped.
- Paths: remote paths are normalised (client escapes `\x01` space, `\x02` `?`, `\x04` `!`,
  `\x05` `~` decoded; `.lz` suffix of an upload removed) before matching, and matched
  ignoring case, as the SD card's FAT file system does (a false match only forgets more).
  A path containing `\x03` is never kept: Community means `&` by it and the official
  controller `*`.
- Serve: a download of a stored path is relayed normally when allowed (see "Downloads
  while a job runs"); on a refusal, or when relaying is not allowed, it is served from the
  copy with the stored MD5, like the config fallback.
- Forget: an upload B0 for the same path (the firmware truncates the file then); an
  `mv`/`rm` line naming the path, or a parent directory, or any relative path with the
  same base name (a relative name is matched as a file base name only, never as a
  directory), when the line is accepted and again when its transaction ends (an upload
  granted the link ahead of the queued line is kept after the first forget); a relayed
  download whose machine B1 differs from the stored MD5. The link losing the port drops
  the playing announcement (no status says when that job ends) but not the job mark.
- Shutdown does not wait for keeping a confirmed upload (it runs off the link goroutine),
  so an upload confirmed at the last instant may lose its copy; the index is replaced
  atomically and the next load deletes every file it does not list.
- Playing announcement (flag `-sync-clients`): when a line's output contains the
  firmware's `Playing /<path>` text (`Player.cpp:375`; not `Playing file resumed`), the
  gateway remembers that path while 81 frames carry `P:` and sends that 90 frame to every
  other client, and to any client that sends its first valid frame while the job plays.
  The patched app opens that file (its download is served from the copy).

### Controller patch
Stock Community Controller cannot follow another device (it parses a diagnose line only
right after its own request; it never learns which file another device is playing). A
small patch set, kept on branch `gateway-sync` of a fork of Carvera_Controller, adds two
settings, both off by default:
- accept unsolicited diagnose frames (`{X:` lines) and apply them through the existing
  `updateDiagnose` path, which already ignores a switch for 2–3 s after the user's own
  toggle;
- follow a job started elsewhere: on `Playing /<path>` that is not the app's own selected
  file, select that remote file and download it in the background (served by the
  gateway's copy during the job); a failed background download writes an MDI line instead
  of a popup.
The patched app runs from source in a Python venv (the AppImage and macOS bundle are
PyInstaller builds whose code cannot be patched in place).

### Serial trace
- Flag `-trace <file>` (off by default) appends one line per frame written to or read from
  the machine: RFC 3339 nanosecond time, direction, origin (client id, `gateway` or
  `machine`), frame type, length, and the payload as escaped text (hex for every B-frame
  payload). The file is created mode 0600 (it can contain config values). A slow disk never
  blocks the link: lines go through a bounded channel and are dropped and counted when it
  is full.
  Unframed bytes are logged as `RAW`. The file rotates at 50 MiB, keeping one old file.
  It replaces the external `socat` tap used to find the frame-loss bug.

### Discovery (G2)
- Every 1 s, broadcast `<name>,<ip>,2222,0` to UDP port 3333 on every IPv4 broadcast
  address of the up, non-loopback interfaces. Name default `Carvera Air (Pi)`, deliberately
  different from the machine's own name.
- A new client receives nothing until its first valid frame; bytes that are not part of a
  valid frame (the raw `echo echo` probe) are discarded.

### Clients
- Each client has a bounded send queue (256 frames). If it is full, further non-transfer
  frames for that client are dropped and logged; the connection stays open. Transfer frames
  are written synchronously.
- Every socket write has a 40 s deadline. A client that does not read for that long (e.g. a
  suspended app) is disconnected so it cannot hold a transfer session or the command queue;
  its app reconnects when it resumes. This is the only case where the gateway closes a
  client connection.

### Failure handling (G8)
- Client disconnect: its queued lines are removed; output of its in-flight transaction is
  discarded; its transfer is cancelled.
- The serial port is opened once and kept open; it is reopened only after a read/write
  error, every 2 s until it succeeds. The library's default modem lines are used
  (DTR/RTS asserted, as pyserial and the Community Controller do). Whether opening the
  port resets the machine is checked on hardware before the service is enabled
  (see Testing); if it does, the service must not use `Restart=always`.
- Every time the port opens, the first frame written is B5, followed by a 50 ms gap: the
  firmware may still be in a transfer begun before the gateway (re)started or before the
  port dropped, and then it answers neither status nor halt. Outside a transfer the
  firmware ignores B5.
- On link loss: one 90 `ALARM: gateway lost machine link\n` is broadcast, the in-flight
  transaction and transfer end, clients stay connected and stop getting status (G3). If a
  transfer held the link, one B5 is attempted on the failing port first (best effort), so
  a firmware that can still hear it does not stay in the transfer; the same is done when
  the gateway shuts down during a transfer.
- While the link is down, every A2 line, priority lines included, is answered to its
  sender with 90 `error: gateway lost machine link\n` instead of being written, so no
  button looks accepted.

## Configuration

Flags: `-serial` (default `/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_A50285BI-if00-port0`),
`-baud` (115200), `-listen` (`:2222`), `-name` (`Carvera Air (Pi)`), `-pace` (5ms),
`-log-level` (info), `-state-dir` (`/var/lib/carvera-gateway`), `-sync-clients` (false),
`-trace` (empty: off).

## Known limitations

- Community computes local time with daylight saving, official without; if both connect
  while their clocks differ by more than 10 s they may each reset the machine clock on
  connect. Harmless for machining.
- During a transfer the machine is deaf; a halt first cancels the transfer.
- After a gateway restart in the middle of a job the playing file is unknown, so it is not
  announced to clients that connect later.

## Testing

- Unit tests per package against byte-level fixtures from protocol.md.
- `fakemachine` speaks the serial side over an in-memory pipe; integration tests run the
  gateway against it with several simulated clients.
- Hardware gate before enabling the service, in order: (1) start and stop the gateway
  three times with the machine idle and confirm it does not reset; (2) two real Community
  Controllers (Pi + laptop) plus the Android app see live status; (3) jog, MDI, upload,
  download, halt during an upload; spindle off, no tool, Z raised; (4) run `config-set`,
  `play` and `cat` and watch the journal for `transaction timed out` and `machine stopped
  answering` (a lost frame); (5) a config download during a job is served from the copy;
  (6) two controllers connecting at once lose no line.

## Deployment

Static `linux/arm64` binary at `/usr/local/bin/carvera-gateway`, systemd unit running as
system user `carvera-gw` with `SupplementaryGroups=dialout plugdev` (Raspberry Pi OS's openocd udev rule puts the FTDI adapter in `plugdev`). The unit is ordered only
`After=network.target`, not on `network-online.target`: discovery re-reads the interfaces
every second, and the Pi's own Controller must not wait for the network at boot. The Pi's Controller connects to
`127.0.0.1`. ufw already allows 2222/tcp from the LAN and tailscale0; UDP 3333 broadcast is
outbound.
