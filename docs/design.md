# carvera-gateway design

## Problem

The Makera Carvera Air (stock firmware v1.0.8 or Carvera Community Firmware 2.3.0c or
2.2.0c, all speaking the `makera` framed protocol) talks to one controller at a time. The use case is one person with several devices: a Raspberry Pi 5 with a
7" touchscreen next to the machine, a laptop, and an Android phone, with every device's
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
- Changing the firmware, or needing a patched controller app: unpatched apps work. The
  optional Community Controller fork ("Controller patch") adds settings to follow other
  devices and fixes for using the machine through the gateway; no gateway rule depends on
  it.
- A web UI. (Phone access is through the Android controller apps.)
- Wi-Fi link to the machine. The machine's own Wi-Fi is turned off
  (`config-set sd wifi.enable false`).
- Caching replies or files to save machine round trips. (The one exception is a fallback copy of `/sd/config.txt`; see Config file.)

## Facts the design rests on

Protocol details, with sources, are in [protocol.md](protocol.md). The load-bearing ones
below are for stock firmware 1.0.8; where Community Firmware differs, "Community Firmware
support" says so and wins:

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
| `fakemachine` (tests) | Firmware model built from protocol.md: stock 1.0.8 (default), Community Firmware 2.2.0c or 2.3.0c. |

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
- The gateway sends `?` every 200 ms except while a transfer session holds the link or
  the machine decompresses an upload (the decompress state, "Files", upload step 5),
  and stores each 0x81 reply in `status.Cache` with its arrival time. 81 frames never go
  to clients directly and never count as command output. During a decompression
  Community Firmware would lose a `?` (or let it fill the FIFO ahead of a halt), and on
  stock a reply adds nothing while nothing moves. A state started at the B4 has no `?`
  outstanding (polls pause during the session), so none expires and the firmware kind is
  kept; a state started by text can still expire a `?` written before it (Known
  limitations).
- A client's `?` is answered from the cache with an 0x81 frame if the cached status is
  younger than 1.5 s, or if a transfer session is running or the decompress state is on
  (the link does not poll then; the last status is served unchanged). Otherwise the
  client gets no reply, so its UI shows that communication is lost.

### Realtime and priority (G5)
- A1 `!`, `~`, `0x18` from any client are written ahead of everything queued.
- If a transfer session holds the link, `machine.Link` itself (the only writer) cancels it:
  it writes B5 to the machine, marks the session cancelled (the session owner's pending and
  later `Send`/`Recv` return `ErrCancelled` at once), waits 50 ms, then writes the byte.
  The client of the cancelled transfer receives B5.
- Halt confirmation: after `0x18` has been written the link watches for the firmware's
  halt text (`ALARM: Abort during cycle` or `HALTED`; Community Firmware prints
  `ERROR: Abort during cycle`) or a status whose state is `Alarm`
  from a `?` written after the `0x18`; halt text that arrives before the `0x18` went out
  says nothing about it. While the confirmation loop runs, `OpenIdle` returns `ErrBusy`.
  The loop also stops when any client sends `$X` or `M999` (the operator has seen the halt
  and is unlocking), and concurrent halts share one loop. Until one
  arrives it writes `0x18` again every 200 ms, for at most 30 s, and every 1 s it writes B5
  first and that tick's `0x18` 50 ms after it. Time while the decompress state is on
  ("Files", upload step 5) does not count towards the 30 s: Community Firmware decodes
  nothing until the decompression ends, and the halt is then confirmed by its text as
  usual. The re-sends go on meanwhile. The upload's session normally stays open through
  the decompression (its relay holds it until 200 ms pass without machine text, and the
  progress texts normally come closer together), so a halt pressed then cancels it first:
  the B5 reaches the 16-byte FIFO ahead of the `0x18`, which may be lost, and the first
  re-send written after the decompression acts (on the fake firmwares the halt was
  confirmed about 180 ms after the success text). Only once the session has ended (progress
  texts more than 200 ms apart) does the first `0x18` wait in the FIFO with nothing ahead
  of it (no `?` is written) and act when the decompression ends; a client's `!`/`~` sent
  before it has the same effect as the B5. Nothing moves then. The
  B5 is written whether or not the link knows of a transfer: after a gateway restart, a
  port drop mid-transfer or a lost machine reply the firmware may still be in a transfer
  nobody tracks, deaf to `0x18`, and outside a transfer it ignores B5. (A cancelled
  firmware may ignore the first B5 and stay deaf for up to 29 s; status may show
  `Tool`/`Pause` instead of `Alarm`.)
- **Extractor off after a stock halt** (`-stock-halt-ext-off`, `Config.StockHaltExtOff`,
  default off because unverified on hardware). Stock's halt sets every switch to its
  failsafe state but keeps writing the PWM duty of a hwpwm switch
  (`FW/modules/tools/switch/Switch.cpp:64-80`); the Air's external output (EXT) is
  `switch.extendout`, hwpwm, so an extractor on EXT keeps running. `M852` is refused
  while halted (`error:Alarm lock`, `FW/modules/communication/GcodeDispatch.cpp:165-185`);
  `switch extendout off` is not gated by halt
  (`FW/modules/utils/simpleshell/SimpleShell.cpp:1710-1759`). With the flag, the link
  writes one gateway-owned console line `switch extendout off` (origin `gateway`, logged
  at Info) per **halt episode**:
  - An episode starts when a halt is confirmed: the halt confirmation above, or a status
    turning `Alarm` (a limit or motor alarm the machine raised itself; the first status
    after a port open counts as turning). A status while a client's `$X`, `M999`, `$H` or
    `reset` is in flight does not count: it may still show the halt that line clears (the
    firmware has not run it yet, or a `Tool`/`Wait` state that outranked `Alarm` ended
    first), and an episode opened then would stay open on the unlocked machine. It ends when a client's `$X`, `M999`, `$H` (the
    firmware clears the halt for it too, `FW/.../SimpleShell.cpp:337-338`) or `reset` is
    written, and at link loss, so a reopen onto a machine still in `Alarm` starts a new one.
    A second halt within an episode writes no second line.
  - The line is the next A2 after the confirmation, ahead of the client queue and any
    transfer grant, with the stock end marker and a 500 ms limit (the command answers at
    once while halted), so a lost line holds a following `$X` for at most 500 ms. Its
    output up to the marker reaches no client (Debug log); broadcast-class text in that
    time is broadcast as usual. When it reaches its limit, it leaves a late record for
    `switch extendout set to: off` with no client: that text, arriving later, is dropped
    (Debug log), also while a client line is in flight ("Command queue and reply
    routing").
  - It is deferred while the firmware kind is unknown or the decompress state is on, and
    written once the kind is stock and the state is off, within the same episode. It is
    never written on Community Firmware, whose halt writes duty 0 to such an output
    (`22/modules/tools/switch/Switch.cpp:64-80`).
  - Its end is a switch-state trigger ("Switch state (diagnose)").
- A2 lines `abort`, `suspend`, `resume` are priority lines: written ahead of the queue
  (cancelling a transfer session first, like realtime bytes), without waiting for the
  in-flight transaction to end. Their output is broadcast. Each is confirmed by its reply
  text. On stock 1.0.8 an unconfirmed line is re-sent every 2.5 s, at most 3 writes in
  total; on Community Firmware, and while the firmware kind is unknown, re-sends follow
  "Community Firmware support" (rule 5). While a job moves, the firmware takes up a
  console line only between queued moves (on hardware `Suspending …` came about 2 s after
  the line; a 500 ms re-send only produced repeated `Already suspended!` /
  `Not currently playing` replies). `abort` then prints nothing until it has finished.
  Stock 1.0.8 and CFW 2.2.0c close the file, set state `Wait`, wait for every move already
  in the motion queue and only then print `Aborted …` (`FW/modules/utils/player/Player.cpp:504-556`,
  `22/modules/utils/player/Player.cpp:734-806`). On hardware (2026-11-20) the drain was
  estimated at about 12 s for a shallow queue of 3 s moves; a halt ended it after 11 s, so
  the text itself was never seen. Long slow moves make it longer. CFW 2.3.0c flushes the
  queue instead: queued motion stops at once, with no `Wait` and no text when the abort is
  taken (`cfw23/Player.cpp:962-966,1083-1130`). On both CFW releases the abort then runs
  `M5`, whose spindle-off dwell (`G4P3` with the default `spindle.delay_s`) blocks the
  main loop, and prints `Aborted playing or paused file.` after it, about 3 s after the
  abort on 2.3.0c (`22/.../Player.cpp:785-803`, `cfw23/Player.cpp:968-993,1224-1230`). An
  `abort` that 2.3.0c decodes while one is still finishing gets `Abort already pending`
  (`cfw23/Player.cpp:1085-1087`).
  - **Abort acceptance (taken).** An `abort` is also taken by a status that answers a `?`
    written after the abort's first write and shows either:
    - state `Wait`, unless the cached state just before that write was `Wait` or `Pause`,
      or the abort replaced a pending `suspend` or came less than 2.5 s after a `suspend`
      was written (in each of those cases the `Wait` may be the suspend's drain); or
    - on Community Firmware and while the kind is unknown, `is_playing` `0` where the last
      status before the write showed `1` ("a job is playing", rule 3 of "Community
      Firmware support"): 2.2.0c and 2.3.0c both clear it inside the abort handler
      (`22/.../Player.cpp:744-756`, `cfw23/Player.cpp:1116-1124`), and 2.3.0c never sets
      `Wait` for an abort. Stock is unchanged: its `P:` disappears only after the drain.

    An `Abort already pending` reply also means one of the abort's writes was taken.
    Taking stops the re-sends and is logged at Info with what took it, not as "not
    confirmed". The gateway never turns an unconfirmed abort into a halt, which is the
    operator's decision.
  - **Draining.** From taking, the abort stays pending as "draining": no re-send, and
    transfer grants and the gateway's own A2 `diagnose` wait as for any pending priority
    line (a B0 or A2 written now is useless on stock and freezes halt on Community
    Firmware). On Community Firmware, and while the kind is unknown, the drain also holds
    every client line and priority line (`drain hold` of "Community Firmware support"),
    `Wait` or not, until one of:
    - an `Aborted …` text;
    - a confirmed halt;
    - `AbortDrainMax` (a `Config` field, default 8 s: the 3 s dwell plus margin) after the
      later of "abort taken" and the last status showing `Wait`; this end is logged at
      Warn.

    Leaving `Wait` does not end it there: on 2.2.0c the `M5` dwell follows the `Wait`, and
    on 2.3.0c the whole drain is that dwell, so the drain's own hold covers it and no
    second `abort` or client line is decoded while the main loop is blocked.
    `Abort already pending` does not end the drain. On stock the drain ends as before:
    also when a status answering a later `?` leaves `Wait`.
  - **Duplicates and a draining abort.** On both firmwares a client `abort` while an abort
    is pending (unconfirmed or draining), a client `suspend` while a suspend is pending,
    and any `suspend` or `resume` while an abort is pending, is not written and does not
    replace the pending record: on stock a repeat only prints `Not currently playing` /
    `Already suspended!` after the drain, the abort makes `suspend`/`resume` pointless,
    and on Community Firmware a second line would freeze halt for the rest of the drain.
    The sender gets 90 `<word> already in progress; halt stops at once\n` (`<word>` is the
    pending line's first word), and it is logged at Info. (On 2026-11-20 one client sent five `abort` lines in 1.7 s.)
  - **One priority line at the firmware (Community Firmware, and while the kind is
    unknown).** While a written priority line is neither confirmed (its text, or `Wait`
    for an abort) nor dropped, a different one is not written: it is held (a newer one
    replaces a held one), and its sender gets 90 `<word> queued until the previous
    <word> is taken up; halt stops at once\n` at once. A held `abort` is never replaced
    (while an abort is held, pending or draining, every later priority line gets the
    "already in progress" text), and the sender of a held line that a newer one replaces
    gets 90 `<word> not sent: replaced by a later <word>; halt stops at once\n`. When the
    pending line is confirmed or dropped, the held one is written, subject to the holds
    of "Community Firmware support"; no held line waits behind a pending abort, since
    every line that comes while one is pending gets the "already in progress" text. Two
    different priority lines written back to back would otherwise sit at the firmware
    together, and the second, decoded while the first drains, freezes halt (a `suspend`,
    then an `abort` pressed one second later while the machine still shows `Run`). On
    stock a new line still replaces a pending one, as below, except that it never
    replaces an abort.
  - **A halt clears priority lines.** A confirmed halt drops the pending and any held
    priority line without a warning: after a halt the firmware ignores console lines
    (`22/modules/utils/player/Player.cpp:521`, stock `Player.cpp:278`). For the same reason,
    on both firmwares a priority line that arrives while the last fresh status shows
    `Alarm` is not written; its sender gets 90
    `<word> not sent: the machine is halted; unlock with $X first\n`.
  - `suspend` needs no acceptance rule: it prints `Suspending …` before it waits (state
    `Wait`, then `Pause`). While the firmware drains, a status shows the last planned
    position, not the live one (`FW/libs/Kernel.cpp:325-330`).

| Line | Confirmed by 90 text starting with |
|---|---|
| `abort` | `Aborted`, `Not currently playing`, `Abort already pending` (2.3.0c; confirms only the repeated write: the abort is taken and keeps draining), or a status, rule above |
| `suspend` | `Suspending`, `Suspended,`, `Already suspended`, `Can not suspend` |
| `resume` | `Resuming`, `Playing file resumed`, `Not suspended` |

- On stock 1.0.8 only the newest priority line is re-sent: a new one drops the pending
  re-sends of the earlier ones, because the last operator intent wins (an unconfirmed
  `resume` must not be re-sent after a `suspend`); a pending abort is never replaced
  (duplicates rule above). On Community Firmware the one-line rule above applies instead.
- Pending re-sends of a priority line are dropped as soon as any client queues `play`.
- Only the halt byte stops the machine immediately: the firmware runs `abort`, `suspend`
  and `resume` only after a blocking command in progress (`$H`, `G28`, `G38.*`) finishes.
- Other A1 bytes are forwarded when no transfer session runs, dropped otherwise, with
  these continuous-jog rules (both firmwares):
  - the stop byte 0x19 is urgent like `!` (it ends a jog) and is forwarded from any client,
    but only while a `$J -c` is in flight or within 1 s after one ended: with no jog
    running it only sets the firmware's stop flag, which makes the next `$J` of any client
    within 500 ms print `ok` and not move (`22/libs/MakeraControl.cpp:11-17`,
    `22/modules/utils/simpleshell/SimpleShell.cpp:2797-2806`). It removes the sender's
    queued, not yet written `$J -c`, and then is not written unless a `$J -c` is in flight
    or the sender's own last jog ended less than 1 s ago without the firmware's `^Y` (it
    was that press's release; a quick tap right after a jog would otherwise swallow the
    next press); and when the sender has no `$J -c` queued or in flight, the link
    remembers it, and a `$J -c` from that client that arrives within 1 s after it is
    refused and never written.
    A quick tap sends `$J -c` and 0x19 a few ms apart, and the link runs realtime bytes
    before queued requests, so the release can reach the link before its own press
    (`internal/machine/link.go` `Run`, `CC/Controller.py:1820-1834`); written late, the
    jog would start after the release;
  - the keepalive 0x1A is forwarded only from the client whose `$J -c` is in flight and
    dropped otherwise, so another device's keepalive cannot keep a jog alive whose owner
    has gone.
- Every realtime byte (except the 0x1A keepalive), priority line and B5 written to the
  machine is logged at Info with its origin: the client id and remote address, or
  `gateway` for halt-loop and session-cancel frames. (On hardware a feed hold `!` appeared
  whose sender could not be identified.)

### Command queue and reply routing (G4)
- All other A2 lines from all clients go into one FIFO and are sent one at a time. A
  line is never held for long, because a jog, spindle or `play` line that runs long after
  it was sent moves the machine when the operator no longer expects it. A line is refused
  with the gateway's **busy refusal** instead of queued:
  - while a transfer session holds the link and the machine has not yet ended the
    transfer (sent B4 or B5); after that the session only relays closing text, and the
    transfer's own client may already send its next line, so lines queue again (reason
    `transfer running`);
  - when its client already has 32 lines queued, except `$X` and `M999` (the operator
    clearing a halt), which are still refused during a transfer (reason `queue wait`);
  - while the machine decompresses an upload (the decompress state, "Files", upload
    step 5): every line, `$X`, `M999` and priority lines included (reason
    `upload decompressing`). When the state starts, every line already queued is refused
    the same way: a line queued before the upload's grant would otherwise be written right
    after the B4, into the decompression.
- The busy refusal is 90 `error: Machine is busy. (<reason>)\r\n`: the firmware's own
  text, which the controllers already show, with the reason the gateway refused the line
  or transfer. The reasons are `transfer running`; `upload decompressing`; `waiting for a
  slow reply` (a line in flight has not answered); the name of the hold that kept the line
  or grant waiting (`input-blackout hold`, `drain hold`, `priority-line hold`,
  `blocking-line hold`; "Community Firmware support", "Holds"); for a transfer, `job
  running` (a job may be active) and `halt pending` (a halt is being confirmed); and
  `queue wait` for every other wait (the 32-line limit, a continuous jog's limits below,
  another client's continuous jog in flight). The firmware's own `error: Machine is
  busy.\r\n` is matched exactly in the config fallback and by its prefix in the
  input-blackout hold, and reaches a client unchanged only for a download the machine
  itself refused when no stored copy serves it.
- A query identical to one its client already has queued (`version`, `model`, `ftype`,
  `time` without an argument; repeated polls while the machine is slow) is
  dropped without a reply. No other line is ever deduplicated: a macro arrives as one
  frame per line, and its repeated motion lines must all run.
- A queued line that waited more than 10 s is removed and refused busy. Its reason is the
  first that applies: `transfer running` while a transfer session holds the link,
  `halt pending` while a halt is being confirmed, the hold's name when a hold keeps lines
  back, `waiting for a slow reply` when a line other than a continuous jog is in flight,
  else `queue wait`.
  Time spent behind a blocking (120 s) command does not count, so lines queued after `$H`
  or `M6` run when it finishes. A continuous jog is not a blocking command for this rule:
  a line another client sends while someone holds a jog button is refused after 10 s
  rather than run when the button is released.
- A `$J -c` (continuous jog) waits in the queue at most 400 ms (the firmware's keepalive
  window); after that it is refused busy (`queue wait`), so a press that could not be
  written promptly never starts motion after the operator has let go (the firmware would
  start it even after the stop byte if the line came more than 500 ms later,
  `22/modules/utils/simpleshell/SimpleShell.cpp:2797-2806`). It is also written only while
  the last status is younger than 1.5 s, shows `Idle` and answers a `?` written after the
  link's last line write: a jog line the firmware would
  hold behind a step it is running would start when that step ends, shortly before the
  release byte queued behind it is read. (So continuous jog is refused with the spindle
  on, which CFW reports as `Run`, `22/libs/Kernel.cpp:273-276`, and in `Home` after `$X` on
  a latched hard limit; step jog and `$H` work there, Known limitations.)
- Every `$J -c` the gateway refuses or removes without writing it (400 ms queue limit,
  not `Idle`, the 0x19 memory, removal by the sender's 0x19), and every `$J -c`
  transaction that ends without the firmware's `^Y` (on `ok`, on an error, on its limit),
  ends for its requester only with the error text where there is one
  (the busy refusal with reason `queue wait` for a gateway refusal) and then a 90 `^Y\n`.
  The firmware ends its own refused continuous jogs the same way (`error:…` then `^Y`,
  `22/.../SimpleShell.cpp:2838-2839,2882-2898`), and Community Controller re-enables its
  continuous jog only on a `^Y` line (`CC/Controller.py:1802-1810,2083-2095`); without it a
  refused quick tap would leave that device unable to jog until it reconnects.
- When the 32-line limit or the 10 s rule refuses one of a client's lines, every line of
  that client still in the queue (not yet written to the machine) is refused with it,
  each with the same busy refusal, so a macro sent as a burst never runs half-way. Lines
  already written are not affected.
- A transaction is one line plus the machine output until its end rule:

| Command | Ends on | Time limit |
|---|---|---|
| `ls`, `rm`, `mv`, `mkdir` | an 84 or 85 frame | 5 s |
| `diagnose` | not a client transaction: answered by the diagnose cache (see "Switch state (diagnose)") | — |
| `version`, `model`, `ftype`, `time` | a 90 frame starting with `version = ` / `model = ` / `ftype = ` / `time = ` | 5 s |
| `$H`, and G-code lines with a `G4`, `G28`, `G38.*`, `M6`, `M400`, `M460`–`M469` or `M490`–`M499` word anywhere (see below) | a complete line `ok` or `error...` | 120 s |
| `$J` with a `-c` option (continuous jog) | a complete line `^Y`, `ok` or `error...` (no end marker, no status end) | 120 s, not counted as blocking |
| every other `$` line (`$J ...`, `$X`, `$F`, `$O`, `$G`, `$I`, ...), `time <n>`, `play`, `goto`, `progress`, `config-*`, `echo`, anything not listed | stock: the end marker; Community Firmware: the status end (both below) | 5 s |
| `cat` | stock: the end marker; Community Firmware: 300 ms without output after the line was written, or `<s>` s + 300 ms with `-d <s>` (`cat` pumps the idle loop every 190 characters, and `-d` waits first, `22/.../SimpleShell.cpp:778-781,796-814`, so a status end would cut it short) | 5 s, or `<s>` s + 5 s with `-d <s>` |
| other G/M/T/S lines | a complete line `ok` or `error...` | 5 s |
| `buffer <G-code>` | as "anything not listed" | 120 s if its G-code is a blocking line as above, else 5 s |

- The 5 s limit (`ShortLimit`, a `Config` field) becomes 30 s (`JobLimit`, a `Config`
  field) for a transaction started while a job is playing (the "a job is playing" rule of
  "Community Firmware support", row 3, on a status younger than 1.5 s; so not in `Alarm`
  or `Home`, nor on a stale status). Stock runs a console line only between file lines
  and `M5` waits for the motion queue to drain, so during a job replies took 5.2-17 s on
  the machine; at 5 s they timed out and arrived late. The 120 s limits are unchanged,
  and the job limit is not a blocking limit: lines queued behind it are still refused
  after 10 s (the queue rule above), so a line never runs long after it was pressed.
- When a client's transaction reaches its limit, the requester gets 90
  `gateway: no reply within <N> s; the line may still run\r\n`, N the limit used in whole
  seconds, and the queue moves on. It starts `gateway:`, not `error:`, because unpatched
  Community Controllers raise an alarm from any line starting `ERROR:` in any case
  (`CC/Controller.py:2082-2085`); there it shows as an ordinary MDI line. A continuous
  jog gets it before its `^Y`. A requester that has left gets nothing, and the gateway's
  own diagnose read gets no notice.

- Blocking words are found by scanning every word of a G-code line (one whose first word
  is a G/M/T/S word), so `T3 M6` counts. Words may be glued (`M6T3`, `M6T-1` are `M6` and
  `T3`/`T-1`) and zero-padded (`M06`, `G028`); a `.<subcode>` is ignored (`G38.2`,
  `M490.1`), and the number must match exactly, so `M600`, `M61` and `M60` are not `M6`.
  Comments (`(...)`, `; ...`) are skipped. `buffer` hands its argument to the firmware's
  G-code parser, so its G-code words decide the limit. It only queues the line for the
  next `play` and answers `Command buffered: …` at once on both firmwares
  (`FW/modules/utils/player/Player.cpp:320-324`, `22/modules/utils/player/Player.cpp:564-568`);
  it is still ended like any line not listed (see "Parked" in "Community Firmware support").

- `$` lines other than `$H` and a continuous jog have no recognisable end because several
  print nothing on success (`$J`, `$F`, `$O`) or a line without `ok` (`$I` prints the
  state line); one that prints `ok` (`$G`) still ends correctly, after its `ok`.
  Community Controller sends `$F S<n>` / `$O S<n>` (instant feed and spindle override) on
  Community Firmware 2.1.0 and later (`CC/Controller.py:472-490`), which print nothing
  (`22/modules/utils/simpleshell/SimpleShell.cpp:439-445,3072-3140`).
- A continuous jog (`$J -c <axis> ...`) runs in its console handler for as long as the
  client sends the 0x1A keepalive and ends with the text `^Y` (Community Firmware,
  `22/.../SimpleShell.cpp:2998-3016`; an acceleration or soft-limit error prints `error:…`
  then `^Y`); it may also end on `ok` (a stop byte 0x19 that arrived first) or an error
  (stock 1.0.8 has no `-c` option and answers `error:bad axis -`). It gets neither an end
  marker nor the status end: the jog answers status while it runs, and a marker frame
  waiting behind it would stop the firmware reading the keepalive. A jog held past 120 s
  ends its transaction; its keepalive is then dropped (no `$J -c` in flight) and the jog
  stops within 400 ms (the safe direction).
- M460–M469 are Community Firmware probing and calibration codes (`ZProbe.cpp:632-760`,
  `ATCHandler.cpp:2455-2475`; Community Controller sends `M466 Z-200 S2` for the pendant
  probe); like M490–M499 they run automation and may print `ok` only when done. On stock
  1.0.8 they do nothing and answer `ok` at once, so the long limit costs nothing there.
- `G4` (dwell) and `M400` (wait for the motion queue) print `ok` only when done
  (`22/modules/robot/Robot.cpp:615-640`, `22/modules/communication/GcodeDispatch.cpp:366-370`;
  stock dwells the same way, protocol.md hardware notes). With the 5 s limit a longer dwell
  timed out and the next line was written into it, which on Community Firmware freezes
  halt for the rest of the dwell.
- Commands whose output has no recognisable end are ended per firmware:
  - stock 1.0.8, the end marker: the link sends the command and `echo gw<N>` (N = a
    counter modulo 1000) in one A2 frame, `"<cmd>\necho gw<N>"`; the firmware splits
    stored text at `\n` and runs the two lines in order (one frame, so no extra pressure
    on its 16-byte receive FIFO; a second frame would be lost while a handler such as
    `config-set` is deaf, see "Serial writes"). The gateway is the firmware's only stream,
    so the 90 `echo: gw<N>\r\n` reply marks the end of the command's output exactly. That
    reply is swallowed; any other `echo: gw…` reply (a stale marker) is swallowed too. The
    254-byte limit applies to the combined payload.
  - Community Firmware, the status end: the link sends the command alone and a `?` right
    after it (only the pacing gap between them); the transaction ends on the first 81 that
    answers a `?` written after the command. The firmware decodes that `?` only once it has
    taken up the command (the decoder stops behind every A2 until the main loop has run
    it, `22/modules/communication/SerialConsole.cpp:196-204,259-270`), and a handler that
    does not wait has returned and printed its output before the idle loop answers the
    `?`, so the 81 follows the output. Nothing but the client's own line is written as an
    A2, so this adds no freeze (rule 2 of "Community Firmware support"). The end is exact
    only for handlers that do not pump the idle loop. One that does (a `$J` shortened at a
    soft limit, `play` while its buffered `M495` runs; `cat` has its own rule) ends at its
    first status; output it prints later is routed as output outside a transaction. A
    line lost on the wire (CRC mismatch, ring overflow) also ends at its status, silently,
    where the stock marker would have timed out with a warning.
  - not known yet: a line that needs either is not started; it waits at the head of the
    queue until the firmware kind is known (two status replies, about 400 ms), subject to
    the usual 10 s queue limit.
  The 243-byte limit for these lines (`NormalizeA2`) stays the same on both firmwares,
  because a client's line is checked before the firmware is known.

- "Complete line" means the 90 payloads received in this transaction, concatenated, contain
  a line (ending in `\n`) equal to `ok` or starting with `ok ` or `error`; for `error`, the
  transaction continues until `Entering Alarm/Halt state` or 150 ms of quiet. (Community
  Firmware never prints that text; its error report ends with
  `ERROR: error in gcode. See MDI for more details`, broadcast like every `ERROR` line, and
  the 150 ms quiet ends the transaction.)
- Repeated `0x18` and priority lines may print repeated ALARM or status lines on every
  client; this is accepted.
- Output inside a transaction goes to the requesting client only, except broadcast-class
  90 text (starts with `ALARM`, `ERROR`, `HALTED`, `echo:`, `Done ATC`, `Done printing`,
  `[PRB:`, `Aborted`, `Not currently playing`, `Suspend`, `Playing file resumed`,
  `Job restarted`, `Resuming`, `Not suspended`, `Already suspended`, `Can not suspend`,
  `Abort already pending`), which goes to all
  clients. The list covers every priority-line confirmation, so replies to re-sends are
  broadcast too.
- Output outside any transaction is broadcast, except a stray 90 `ok\r\n`/`ok\n`, which is
  dropped (it belongs to a transaction that already timed out), and a late reply (below).
- A client transaction ended by a text prefix (`version = `, `model = `, `ftype = `,
  `time = `) that reaches its limit, its requester told by the timeout notice above,
  leaves a **late record**: its client and prefix, one record per prefix. The first later
  90 frame with a line starting with that prefix goes to that client and clears the
  record, also while another line is in flight (a line of another prefix cannot end on
  it); it is dropped (Debug log) if the client has left, before or after the timeout.
  Without the record the late reply ended the next transaction (the wrong owner) or was
  broadcast: a departed app's `version = 1.0.8` made every Community Controller re-run its
  firmware detection.
  - A record is also cleared by a confirmed halt, link loss, 120 s (`LongLimit`) after
    the timeout, and the start of a later transaction with the same prefix, from any
    client. That transaction takes whichever same-prefix reply comes first, and the record
    becomes a one-shot **drop**: the next same-prefix frame that arrives outside any
    transaction within 120 s is dropped (Debug log), not broadcast, because when the late
    line was not lost it is the second of two replies. Each record turned so adds one
    drop; halt and link loss clear drops too. So a late reply never shifts every later
    reply by one.
  - Lines ended by the end marker, `ok`, an 84/85 frame, the status end, `cat`'s quiet or
    `^Y` leave no record; their late output keeps the routing of output outside a
    transaction, or goes to the requester of the line in flight. It cannot be told from
    the next line's output, and lines are lost on the wire, so a lost line's record would
    take the following lines' replies. With `JobLimit` most of them no longer time out;
    behind the end-of-file `M5` drain a marked line ran 53 s late, and such output (a late
    `ls` listing included) still reaches the wrong client or every client.
  - Order for a machine 90 frame: a transfer session's text, then decompress texts while
    the decompress state is on ("Files", upload step 5), then broadcast-class text,
    then late records, then a client's transaction in flight; otherwise drops, then
    the follow-up route of a finished transfer, then the rules for output outside one. A
    late `version = ` is never transfer text, so taking it before the follow-up route is
    safe.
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
B5 and the busy refusal: reason `transfer running` while another transfer runs,
`blocking-line hold` behind a 120 s-limit command, `priority-line hold` while a priority
line is pending, `halt pending` while a halt is being confirmed, `upload decompressing`
while the machine decompresses an upload (upload step 5), `job running` while a
job may be active ("Downloads while a job runs"), and after the 5 s wait the
reason a queued line would get, with the same precedence ("Command queue and reply
routing"), except that a pending or held priority line, which holds back only grants,
gives `priority-line hold` after the holds and before `waiting for a slow reply`. Each
transfer runs in its own goroutine, fed with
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
   text (`Info: upload success`, errors) goes to the uploader until 5 s pass with no such
   text (the link's follow-up route).
   - **Decompress state.** After the B4 of an upload whose raw B0 path contains `.lz`
     anywhere (the firmware's `filename.find(".lz")`), the firmware decompresses the file
     inside the upload handler (stock 1.0.9 `Player.cpp:1050-1124,1443-1459`,
     `22/.../Player.cpp:1497-1595,2044-2065`). It cannot be cancelled, and a halt does not
     end it. Stock runs no console line meanwhile and serves `?` and `0x18` only where it
     prints its progress (every 11 blocks); lines wait in its 255-byte ring and run after it
     (an `M851` sent then ran late). Community Firmware 2.2.0c and 2.3.0c detach the serial
     receive interrupt for the whole upload, decompression included
     (`cfw23/Player.cpp:2059-2062`, re-attached at `:2470-2485`): nothing is decoded, `?`
     and `0x18` included, received bytes wait in the 16-byte UART FIFO and later ones are
     lost; output still works. Nothing moves on either firmware: stock disables the motion
     timers until the end, and uploads are refused while a job may be active. The link
     keeps a decompress state:
     - **Start**: at the machine's B4 of such an upload, or at any decompress text
       (`#Info: decompart`, or an error text `decompress!`, `Error: failed to create
       file [`, `Error: decompress file error,`, `Error: decompress file sum check
       error.`) while the state is off: a gateway restart, a port reopen or a lost B4 hid
       the start. A state started by text has no owner.
     - **End**: `Info: upload success:` or `error: error in decompressing file!` (exactly
       one ends every decompression; the failure text comes 1 s after an error text), link
       loss, or `DecompressQuiet` (a `Config` field, default 15 s) after the state started
       or after the last decompress text, each of which restarts it. A terminal text that
       comes later starts nothing. 15 s is a judgment call: above the 1 s failure delay
       plus one progress gap, and above Community Controller's 8 s no-progress fallback
       (v2.3.0 `main.py:4350-4356,7147-7159`); the hardware gate records the largest
       progress gap.
     - **While on**: every client A2 is refused busy (reason `upload decompressing`; "Command
       queue and reply routing"), priority lines and `$X`/`M999` included: the check comes
       before the unlock handling and before a priority line cancels a transfer, so a
       refused `$X` never ends the halt loop and a refused priority line cancels nothing.
       At the start every queued client line, a held priority line and a waiting grant are
       refused the same way. B0 grants are refused (a config download falls back to the
       stored copy). The link writes no `?` and no diagnose read of its own ("Status"); the
       halt loop's give-up waits ("Realtime and priority").
     - **Routing**: while the state is on and owned by a connected client, decompress texts
       (progress, errors, the terminal text) go to that client only, however long the
       follow-up route's quiet. If that client has left, or the state started from text,
       they are broadcast, so every app sees why its lines are refused. A transfer
       session's own text still goes to it first: the upload's relay keeps the session
       until 200 ms pass without machine text, which with progress texts closer together
       than that is the whole decompression and 200 ms after the success text.
     Community Controller sends its post-upload `ls`, or a batch's next B0 (2.3.0 uploads
     several files in one batch, each `.lz`), about 0.1 s after the final
     `#Info: decompart` (or after 8 s without progress). The final progress text and the
     success text are printed back to back, so a `decompressing` refusal there is unlikely
     (inferred, not measured). The status is stale by then, though: no `?` went out during
     the session or the decompression. A B0 whose only obstacle is that stale status (the
     last one showed `Idle` with no job playing, no job is marked, and polls resumed less
     than 1.5 s ago) waits, within the
     5 s an Open may wait, for the next status, polled at once, and is granted only if that
     status still shows no job ("Downloads while a job runs"). Refused at once instead, the
     batch's next file got `job running` until the first `?` after the session, about
     0.35 s after the success text (measured on the fake firmwares), and the batch stopped.
6. Machine B5 or client B5 or client disconnect → B5 to the other side; release.
7. Machine retries: machine B6 → resend the last frame sent to the machine; machine B1
   (a re-request for the MD5) → resend the client's B1; a repeated machine B2 `ok\r\n` →
   resend the machine B2 view (or, before the size is known, keep waiting for it).

Download (machine → client):
1. Client B0 `download <path>`. Gateway opens a session, sends machine B0.
2. Machine B1 md5 → relayed to the client immediately. The gateway waits up to
   `FirstMD5Wait` (a `Config` field, default 120 s) for it, and 30 s for every later
   machine frame: Community Firmware 2.3.0c hashes a file that has no usable `.md5`
   sidecar in full before its B1, reading no input meanwhile
   (`cfw23/Player.cpp:2581,2609-2629,2651`). Files the controllers upload get a sidecar,
   so the hash hits files put on the card another way. Nothing moves: downloads are never
   relayed while a job may be active ("Downloads while a job runs").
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

- For `config.txt` B1 identifies the content only while no `.md5` sidecar exists for it.
  Without one the firmware computes the real MD5 of the file. An upload of `config.txt`
  writes a sidecar (stock 1.0.8 and CFW 2.2.0c `.md5/nfig.txt`, 2.3.0c
  `.md5/config.txt`), which the firmware then advertises instead, and `config-set` never
  updates it, so after such an upload a changed file can keep its old B1 (protocol.md §3
  download step 2). On 2.3.0c a sidecar that is not 32 hex digits is ignored.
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
  no copy the client gets B5 and the busy refusal with the gateway's reason, or the
  machine's own `error: Machine is busy.\r\n` when the machine refused.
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
  tool change or probing, so stacked reads would push out `abort`/`suspend`. On Community
  Firmware a read is the A1 byte `*` instead (rule 4 of "Community Firmware support"),
  written through the gate like `?` (but, like the A2 read, not while a priority line is
  pending or held), with the same one-outstanding-read rule; an
  unanswered `*` stops blocking the next read after 1 s instead of 60 s, because `*` only
  sets a flag and takes no ring space (`22/.../SerialConsole.cpp:379`), so a lost one must
  not hide endstop and e-stop changes for a minute. While the firmware kind
  is unknown no read is written.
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
    priority-line confirmation; the end of the gateway's extractor-off line ("Realtime
    and priority"); a session end; a link reopen; a change between
    consecutive 81 frames in state name, `H:` present or not, spindle target zero or
    not, tool number, `L:` fields, vacuum/ext-out mode flags. A triggered read waits 150 ms after the trigger.
  - Slow refresh: every 10 s while at least one client is connected and no session runs.
  - While the last 81 frame shows a job playing (`P:` present on stock 1.0.8; its 4th
    value `1` on Community Firmware, see "Community Firmware support") triggers do not
    read. On Community Firmware the slow refresh and client requests read. On stock only
    client requests read (a client asking after its own switch change still gets a fresh
    frame) and the slow refresh is paused until the job ends: on hardware every status
    loss while cutting came 40-100 ms after an A2 write, and the 17-byte `diagnose` frame
    exceeds the firmware's 16-byte receive FIFO (that this is what the busy firmware drops
    is inferred). A stock read that expires while a job plays is logged at Info with the
    last 81's `P:` field instead of Warn, and nothing re-issues it: the next client request
    reads again, or the triggered read 150 ms after the first 81 that shows the job over
    (its state name changes). This rule is stock-only and tested only against the fake
    firmware.
  - Join: a client that connects gets the cached 82, if any, without a read. The patched
    app sends its first `diagnose` only after its config load, which waits for `Idle`, so
    a client joining mid-job would otherwise see no switch state until the job ends on
    stock, or until the next slow refresh on Community Firmware.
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
machine. "Job may be active" holds when the last 81 frame shows a job playing (`P:`
present on stock 1.0.8, its 4th value `1` on Community Firmware) or its state is not
`Idle`, when there is no 81 younger than 1.5 s, and from the moment a `play` line is
written (or a `Playing /` text is seen) until an 81 answering a `?` written after that
moment shows `Idle` and no job playing (the first 81 after `play` can be up to 200 ms away, and
the patched app downloads the announced file at once). Only `play` and `Playing /` mark a
job at once; a job started otherwise (e.g. `M32`) is caught by the next 81 that shows it playing.
While a job may be active, the download
is served from a stored copy if one exists, otherwise refused at once with B5 and the
busy refusal with reason `job running`. Status polls stop during a transfer session and
during a decompression, so a transfer that arrives straight after one meets a stale
status. When that is the only sign of a job (the last 81 showed `Idle` with no job
playing, no job is marked, no `?` went unanswered, and polls resumed less than 1.5 s
ago), the request is not refused at once: the link polls at once and the request waits, within the 5 s an Open may wait, for an 81 younger than
1.5 s. It is granted only when that 81 shows no job, and refused with `job running` as
soon as an 81 shows one (or when the wait ends without a fresh 81). A fresh 81 that shows
a job, a marked job, or a status stale for any other reason (a machine that does not
answer) still refuses at once. Another transfer or a decompression is
named first: `transfer running` and `upload decompressing` come before `job running`.

An upload B0 while a job may be active (as for downloads: any state other than `Idle`,
including `Alarm`, `Pause` and `Sleep`, a job playing or marked, or no fresh status) is
refused at the gateway, on both firmwares, with
B5 and the busy refusal with reason `job running`, and never written: the firmware refuses
an upload unless its motion queue is idle anyway (`FW/modules/utils/player/Player.cpp` `upload_command`,
`22/modules/utils/player/Player.cpp:1644-1658`), at moments inside a job it would accept
one and be deaf for the whole transfer, and on Community Firmware a B0 is held like an A2
(`22/modules/communication/SerialConsole.cpp:386-392`) and a refusal leaves the firmware
dropping all input for 1 s (rule 5 of "Community Firmware support").

### Files uploaded through the gateway
An app that did not start a job has no copy of the playing file, so it cannot show the
job's G-code or follow its progress, and the machine cannot be asked for it while it runs.

- Keep: while an upload is relayed, its bytes are written by offset (clients seek) into a
  temp file under `<state dir>/files/`. When the machine confirms with
  `Info: upload success` (decompression of `.lz` runs after B4 and can fail,
  `Player.cpp:1446-1455`; the temp file waits for it up to `DecompressQuiet` after the
  last packet or `#Info: decompart`, as long as the decompress state can last, and is
  deleted after that), the temp file is renamed into place with an index record:
  normalised remote path, the client's B1 MD5 (the MD5 of the uncompressed file, which the
  firmware also stores and serves, `Player.cpp:1186-1190,1531-1541`), and a SHA-256 of the
  stored bytes for integrity. The stored bytes are what was uploaded (the `.lz` form when
  the client compressed it, which is what the firmware serves for that path). The path in
  the firmware's success text is read with trailing CR/LF removed: Community Controller
  ends every B0 with `\n`, the gateway relays it unchanged, and Community Firmware, which
  does not split at `\n`, echoes an uncompressed upload's path with it
  (`Info: upload success: <path>\n.`, `22/modules/utils/player/Player.cpp:2045-2065`; the
  download success text, `:2458`, has the same shape; stock splits the line, so its texts
  have no `\n`). Total size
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
  gateway remembers that path while 81 frames show the job playing and sends that 90 frame to every
  other client, and to any client that sends its first valid frame while the job plays.
  The patched app opens that file (its download is served from the copy).

### Controller patch
Stock Community Controller cannot follow another device (it parses a diagnose line only
right after its own request; it never learns which file another device is playing). A
small patch set, kept on branch `gateway-sync-2.3` of a fork of Carvera_Controller (based
on Community Controller 2.3.0, version `2.3.0+gw`; branch `gateway-sync`, based on 2.2.0,
is kept for rollback), adds two settings, both off by default:
- accept unsolicited diagnose frames (`{X:` lines) and apply them through the existing
  `updateDiagnose` path, which already ignores a switch for 2–3 s after the user's own
  toggle;
- follow a job started elsewhere: on `Playing /<path>` that is not the app's own selected
  file, select that remote file and download it in the background (served by the
  gateway's copy during the job); a failed background download writes an MDI line instead
  of a popup.

The branch also carries fixes that are not settings:
- the gateway's notices (texts starting `error: Machine is busy`, `gateway:` or
  `error: not allowed through the gateway`) show for 4 s in a banner that takes no
  touches, drawn above any open popup, instead of setting the alarm message; the MDI line
  stays;
- a motor-driver alarm (halt reasons 22-24) offers "Unlock and Stay in Position" with a
  warning that the position may be lost, and Reset, instead of Reset only; the safe-Z
  unlock is hidden there, because it moves on possibly wrong coordinates;
- a USB port another program holds (a serial gateway, another controller) gives a message
  that says so, instead of a generic failure;
- the halt and unlock popups open again after one was dismissed while it faded in.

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

### Community Firmware support
The machine runs Carvera Community Firmware (CFW) 2.3.0c, the stable release of
2026-12-08 (before 2026-12-09 it ran stock 1.0.8). The gateway supports stock 1.0.8, CFW
2.2.0c and CFW 2.3.0c, and tells stock from CFW at run time; nothing is configured.
Sources: an audit of the CFW source against the gateway and two independent reviews of
this section (not published; their findings are folded in below), the CFW 2.2.0c source
(tag `v2.2.0c`, commit `2c97111c`, cited `22/` = its `src/`), an audit of the 2.3.0c
changes against it (cited `cfw23/`, as in protocol.md) and the stock 1.0.8 source (`FW/`,
as in protocol.md). Framing, CRC, the diagnose frame layout, file transfer packets and
the machine's busy refusal are the same on all three. 2.3.0c differs from 2.2.0c in the
status frame (`S:` gains a value, `PWM:` is gone; the diagnose triggers, "Telling the
firmware apart" below), the abort ("Realtime and priority") and the download's first MD5
("Files", download step 2). Both CFW releases detach the serial receive interrupt for a
whole upload, its decompression included (`cfw23/Player.cpp:2059-2062`, re-attached at
`:2470-2485`): nothing is decoded then, `?` and `0x18` included ("Files", upload step 5,
the decompress state).

The central CFW hazard (rule 2): once the firmware has decoded an A2 or B0, it decodes
nothing more, A1 included, until its main loop has run that line. Any step that waits while
pumping only the idle loop (the job player waiting for room in a full motion queue, a
buffered `M495` run at the start of a job, `$H`, `M6`, `G4`, probing, an abort or suspend
draining the queue, a continuous jog) keeps the main loop from running it, so status, the
halt byte 0x18, feed hold and the jog keepalive all wait until that step ends. The gateway
therefore never writes an A2 or B0 of its own on CFW, and holds client lines where it
knows a step is running.

What differs, and the rule for each:

| # | CFW behaviour (2.2.0c source; 2.3.0c the same unless noted) | Gateway rule |
|---|---|---|
| 1 | An A2 payload is one console line: no split at `\n` (`22/modules/communication/SerialConsole.cpp:259-270`). `cmd\necho gw<N>` runs `cmd` with junk arguments (`$J ... gw3` fails with `error:bad axis G`; `config-set sd k v\necho gw1` would write a value holding a newline) and never echoes | no end marker on CFW: lines without a recognisable end use the status end ("Command queue and reply routing"); `$J -c` has its own rule |
| 2 | Receive path: an interrupt fills a 1024-byte ring (`:119-136`); frames are decoded in the idle loop only while no A2/B0 is waiting (`:196-204`); an A2 or B0 sets the wait (`:386-392`), which only the main loop clears when it runs the line (`:259-270`). Blocking steps pump only the idle loop (`22/modules/robot/Conveyor.cpp:130-166`, `22/libs/utils.cpp:410-421`); the job player feeds one file line per main-loop pass and blocks while the queue is full, and runs `buffer`ed lines at `play` in the same way (`22/modules/utils/player/Player.cpp:881-898,1051`) | the gateway writes no A2 or B0 of its own (no marker, no `diagnose` A2, priority re-sends only on proof, rule 5); it holds client lines, B0 grants and priority lines where it knows a step is running (below); the 16-byte-FIFO write discipline ("Serial writes") is kept and helps here: a `?` that expires because A1 is frozen sets the status-loss hold, so the gateway does not stack lines behind a freeze |
| 3 | Status 81: `P:played,pct,secs,is_playing,parsed` (`22/libs/Kernel.cpp:458-466`); `is_playing` is `1` while a file plays or is suspended and `0` otherwise. After a job ends or is aborted the field stays, with `is_playing` `0`, until the next `play` or a reboot (`22/.../Player.cpp:658,749,1073,1142-1185`); an abort sets `is_playing` `0` before it drains (`:744-771`). Stock 1.0.8 prints `P:lines,pct,secs` only while a file plays (`FW/modules/utils/player/Player.cpp:803-805`), the same condition as `is_playing` | "a job is playing": with 4 or more `P:` values, the 4th is `1`; with 3, `P:` present. One rule, used by "job may be active", the playing announcement, the diagnose triggers and the job reply limit. During a CFW abort drain the state `Wait` still keeps "job may be active" true |
| 4 | The A1 byte `*` asks for diagnose out of band (`22/libs/MakeraControl.h:13-14`, `22/.../SerialConsole.cpp:234-240,376-383`); the 82 reply is built by `Kernel::get_diagnose_string` with the same fields in the same order as the console `diagnose` (`22/libs/Kernel.cpp:526-666` vs `22/modules/utils/simpleshell/SimpleShell.cpp:1170-1319`; equality inferred from the format strings, checked in the hardware gate). Stock 1.0.8 ignores `*` (`FW/modules/communication/SerialConsole.cpp:159-170`) | the gateway's reads (its own and for client requests) are A1 `*` on CFW, A2 `diagnose` on stock, none while the kind is unknown; all other diagnose rules are unchanged |
| 5 | After a transfer ends without success (upload refused while not idle, upload error or cancel, download busy, download error including a host B5), the firmware drops every received byte for 1 s (`22/.../SerialConsole.cpp:124-126`; `22/.../Player.cpp:1654-1656,2024-2026,2152-2154,2441-2443`). On the upload and download error paths the closing text (`error_msg`, e.g. `Info: Download canceled by Controller!`) is printed right after the blackout ends (`:2024-2027,2441-2444`), and a cancelled upload first closes and deletes files on the SD card (`:2003-2023`); a download refused busy prints `error: Machine is busy.` before its blackout (`:2140-2154`); a refused upload prints nothing (`:1644-1656`). A B5 outside a transfer is ignored (`22/.../SerialConsole.cpp:376-393`). Stock declares the wait but never uses it. Frames can also be lost to a CRC mismatch (`22/libs/MakeraFrame.cpp:122-124`) or ring overflow (`22/.../SerialConsole.cpp:130-131`) | **input-blackout hold**: after a transfer session ends other than by a completed B4 exchange (either side's B5, the machine's refusal, a timeout, a cancel for halt or a priority line, a client leaving), A2 lines and B frames wait until a closing text arrives or until `InputBlackout` (a `Config` field, default 1200 ms) after the session ended or after the busy text, whichever comes first. A closing text is one of the texts the firmware prints after its blackout (`Info: Upload canceled by Controller!`, `Info: Upload canceled by remote!`, `Info: Download canceled by Controller!`, `Info: Machine receive file too many retry error!`, an `Error:` line that does not end in `retry...`; `22/.../Player.cpp:1733,1811,1823,1996,2024-2027,2441-2444`), or any 90 text arriving at least 900 ms after the session ended; mid-transfer retry texts (`Error: Wrong data len:…,retry...`, `:1901-1910`) and text printed from the idle loop during the blackout do not end it. The same hold follows the B5 written at each port open while the kind is unknown, and starts at the error text of an `.lz` upload whose decompression fails after the machine's B4 (`decompress!`, `Error: failed to create file [`, `Error: decompress file error,`, `Error: decompress file sum check error.`; `22/.../Player.cpp:1505-1521,1564-1569,1585-1595,2048-2055`), which then enters the upload error path's blackout, and still applies after the failure text that ends it; a bad block or bad decompress size after the first progress text reprints the last `#Info: decompart = N` instead (`:1527-1539,1556-1559`), and the decompress state ("Files", upload step 5) refuses lines through that blackout until the failure text. A1 bytes are never held, nor is the halt loop's B5: 0x18 is written at once and the halt loop keeps re-sending it (and its B5 each second) until a halt is confirmed, so a 0x18 dropped in the blackout acts on the first re-send after it. `!`, `~` and 0x19 (no re-send loop) are written at once and written again when the hold ends, in the order first written; a `!` or `~` superseded by a later `!`/`~` is not re-written, and 0x19 is re-written only under the forwarding rule of "Realtime and priority". A `?` or `*` dropped in the blackout expires as usual (the status loss resets the kind, conservative; Known limitations). Priority lines: written once; re-sent (at most 3 writes) only on **status proof**: an 81 that answers a `?` written after the line's last write (matched by the link's write sequence), when neither the confirmation text nor, for `abort`, a status that took it ("Realtime and priority") came and the state is not `Wait`; after a status loss (an expired `?`) no reply counts until a `?` written after the first reply that follows the loss is answered, because the firmware may be answering the expired `?`. On CFW that `?` is decoded only after the line was taken up or lost, and every priority handler prints, sets `Wait` or clears `is_playing` before it waits (`22/.../Player.cpp:734-775,1311-1323,1369-1376`, `cfw23/Player.cpp:1116-1130`). No re-send on a timer. While the kind is unknown a re-send needs the status proof **and** 2.5 s since the last write (on stock a status proves nothing about a line) |
| 6 | Halt prints `ERROR: Abort during cycle` (`22/.../SerialConsole.cpp:243-249`); `ALARM: Abort during cycle` is gone | both texts confirm a halt |
| 7 | Continuous jog `$J -c` (Community Controller only offers it on CFW, `CC/Controller.py:1791-1794`), stopped by 0x19 or by 400 ms without keepalive 0x1A, ends with `^Y`; a line that comes more than 500 ms after a 0x19 jogs anyway (`22/.../SimpleShell.cpp:2797-2806,2998-3016`) | end rule and the 400 ms queue limit in "Command queue and reply routing"; 0x19 urgent, 0x1A only from the jog's owner ("Realtime and priority") |
| 8 | `baud…` (any command word starting with `baud`, the shell matches by prefix, `22/.../SimpleShell.cpp:366-371`) with an argument switches the serial rate until 15 s without received bytes (`:1666-1685`, `22/.../SerialConsole.cpp:206-211`); the gateway's polls would keep the link on the wrong rate until a power cycle. `M485.1` switches every stream to unframed output (`22/.../SimpleShell.cpp:340-347`). `config-set` of `protocol` or a `uart…` key changes the protocol or rate at the next boot (`22/config2.default:82,327`). Community Controller sends `baud` only over USB (`CC/main.py:6729-6755`) | a line whose command word starts with `baud` and has an argument, a G-code line (also as a `buffer` argument) with an `M485` word (any subcode: bare `M485` only reports the protocol and `M485.2` does nothing in framed mode), or a `config-set` whose key is `protocol` or starts with `uart` is never sent: its sender gets 90 `error: not allowed through the gateway: it would change the serial link\n`. Stock 1.0.8 knows none of these, so the rule is the same on both. Every `\n` line of a client A2 is checked |

**Holds (CFW, and while the kind is unknown).** The gateway holds writes only where it
knows the firmware's main loop is blocked, because there an A2 or B0 cannot run earlier
and would freeze status and halt for the rest of the step. A1 bytes are never held.
Each hold's name is the reason a busy refusal gives for a line or grant it kept waiting:
`input-blackout hold` (rule 5), `drain hold` (Drain), `blocking-line hold` (A blocking
line in flight) and `priority-line hold` (a pending priority line: the one-line rule of
"Realtime and priority", and on both firmwares a transfer refused while one is pending).
- **Drain:** while the last status is younger than 1.5 s and shows `Wait` (only `abort`
  and `suspend` set it, `22/.../Player.cpp:771,1323`, and both drains end on their own or
  on a halt), and while a taken abort drains ("Realtime and priority": until its text, a
  confirmed halt or `AbortDrainMax`, which covers the `M5` dwell after it), no client
  line, priority line or transfer grant is written; nor until a status answers a `?`
  written after the last `abort` or `suspend` (after a status loss, only a reply that
  counts as status proof), because CFW prints `Suspending` before it sets `Wait`
  (`22/.../Player.cpp:1321-1323`). The continuous-jog rule uses the same replies.
- **A blocking line in flight:** (bounded by that line's 120 s limit, and cleared by a
  confirmed halt) while a client's 120 s transaction (`$H`, `G28`, `M6`,
  probing, `G4`, `M400`, …) is in flight, priority lines are held too (client lines and
  grants already wait for it).
- Held client lines keep their 10 s queue limit (then refused busy, the reason naming the
  hold); a held `resume` is refused busy after 10 s too, with the name of the hold that
  still keeps it (`halt pending` while a halt is being confirmed), because it would start
  motion late; a held `abort` or `suspend` waits up to 120 s, then is dropped with a
  warning and its sender gets 90
  `<word> not sent: the machine did not become ready; halt stops at once\n`; a grant
  waits within `OpenIdle`'s 5 s. A priority line held by either hold gets the same immediate
  reply as one held by the one-line rule (`<word> queued until …; halt stops at once`),
  so the button does not look dead. A held priority line is dropped when any client
  queues `play` (like pending re-sends; its sender gets 90 `<word> not sent: a new job
  was started; halt stops at once\n`), and when its hold ends it is written before any
  queued client line. When its sender disconnects, a held `resume` is dropped (it would
  start motion for nobody) and a held `abort` or `suspend` is kept, with no reply.
- **Not held on `Home` alone.** `Home` is reported whenever the endstop module is not idle
  (`22/libs/Kernel.cpp:254-269`, `22/modules/tools/endstops/Endstops.cpp:1756-1759`),
  which includes a latched hard limit: a limit hit sets `LIMIT_TRIGGERED` and halts
  (`Endstops.cpp:600-628`), and only `on_idle` clears it once the switch is released
  (`:543-560`; stock 1.0.8 latches the same way, `FW/modules/tools/endstops/Endstops.cpp:598-620,1502-1504`).
  After `$X` the machine therefore shows `Home` while an axis rests on the
  switch, the main loop is free, and the only ways out are a jog or `$H`. Holding on
  `Home` would leave the machine unrecoverable through the gateway. Homing the gateway
  knows of is covered by the in-flight rule; homing started by a job file or the
  machine's button is not held (Known limitations).
- **Not held on `Tool`:** on the Air it is the manual tool change wait, which does not
  block the main loop and which a client ends with `M490.2`
  (`22/libs/Kernel.cpp:265,298`, `22/modules/tools/atc/ATCHandler.cpp:2652-2656`,
  `CC/Controller.py:465-470`). `Run` and `Idle` are not held: overrides must reach a
  running job, and a dwell is invisible in status.

**Telling the firmware apart.** Every CFW status carries a `G:` field (the current work
coordinate system, `22/libs/Kernel.cpp:387-392`, outside the `running` branch; same in
2.3.0c-RC2, `Kernel.cpp:453`), which stock 1.0.8's status never has
(`FW/libs/Kernel.cpp:256-493`; its only `|G:` is in the diagnose string, `:546`, an 82
frame). Only 81 frames whose CRC checks are used (the link's scanner does not verify CRC).
The kind is unknown at every port open and after every status loss (an expired `?`, which a
reboot or reflash always causes); it is set when two consecutive CRC-checked 81 frames
agree, and logged at Info with the second such 81 whenever it changes. A relayed
`version = ` reply that disagrees (a `c` suffix means CFW) is logged at Warn. Failure
directions: a future stock release with a `G:` field would be read as CFW (status end on a
16-byte-FIFO firmware: an early end, a reply routed as outside a transaction; diagnose by
`*`: no reply, so client requests get the cached frame), degraded but not corrupting; CFW
read as stock would send combined marker frames (row 1, can corrupt `config.txt`), which
the CRC check and the two-frame agreement guard against.
CFW 2.2.0c and 2.3.0c are not told apart, because no rule differs between them: the
diagnose triggers key the ext-out flag on the last two `S:` values, which hold it on
every layout (`internal/proto/diag.go` `spindleKey`), and an abort
is taken by `is_playing` and drained until its text on both ("Realtime and priority").

**While the kind is unknown** every kind-dependent rule takes its conservative branch:
lines that need an end marker or the status end wait; no gateway diagnose read; a priority
line is re-sent only on the status proof of row 5 and at least 2.5 s after its last
write; one priority line at the firmware at a time; the input-blackout hold applies to A2
and B frames; the holds above apply. On stock this costs, after each port open, about
400 ms (two status replies) before lines that need an end and up to `InputBlackout`
(1.2 s) before any A2 or B0; realtime bytes are never delayed.

Rejected alternatives:
- Separate marker frames on both firmwares: on 1.0.8 the second frame is lost whenever the
  command's handler is deaf or printing (16-byte FIFO, protocol.md "Lost frames when writing
  during a status reply"), e.g. behind `config-set`; the combined frame is verified on
  hardware.
- A separate `echo gw<N>` frame on CFW (this design's first draft): it is an A2 of the
  gateway's own, written a few ms after `play` while the buffered `M495` or the player's
  feed blocks, and after `$F`/`$O` during a job; it froze status and halt for the whole
  step (both reviews, B1).
- Writing the marker frame only when a predicate says no step is running: `Idle` does not
  rule out a dwell, and `play` starts a blocking step right after it returns.
- Learning the firmware from a `version` reply (`version = 2.2.0c`, Community Controller's
  own test, `CC/main.py:4225-4227`): it needs a client to ask, or a gateway-owned query
  whose reply must be hidden from clients, and it goes stale when the machine is reflashed
  and rebooted while the USB port stays open. It is kept as a cross-check only.
- A `-firmware` flag: wrong the moment the owner reflashes.
- Gating A2 `diagnose` reads on a status predicate (first draft): unknown kind, dwells
  that read `Idle`, and stale switches in `Pause`/`Tool`; A1 `*` has none of these.
- Never re-sending priority lines on CFW (first draft): the line written 50 ms after a
  transfer cancel falls in the 1 s input blackout and is always lost. Re-sending on a
  timer: a re-send that lands during a drain freezes status and halt for the rest of it.
- Taking a 2.3.0c abort by a 2.3-only rule (telling the releases apart first): the
  `is_playing` rule holds on both, and on 2.2.0c it also covers an abort of a paused job,
  whose `Wait` does not count.
- Ending a CFW abort drain when the machine leaves `Wait`: on 2.3.0c there is no `Wait`,
  and on both releases the `M5` dwell after it blocks the main loop, so a re-sent `abort`
  or a client line decoded then would freeze halt for up to 3 s.
- Escalating an unconfirmed `abort` to a halt: an abort is a controlled drain-and-stop; an
  automatic 0x18 leaves the machine in `Alarm` (needs `$X`) and takes the decision from the
  operator.
- Holding lines in `Tool` (review suggestion): deadlocks the manual tool change.
- Holding on the `Home` status (round-1 draft): `Home` also shows a latched hard limit
  after `$X`, when only a jog or `$H` can recover the machine (Holds above).
- Holding the post-transfer blackout for every write (round-1 draft): it delayed halt by
  1 s on stock after every port open, and on CFW whenever the firmware was not actually
  in a transfer; the halt loop already re-sends.
- Answering `version`/`model`/`ftype`/`time` from values seen earlier for a device that
  joins mid-job, so it adds no A2 (review suggestion): needs a reply cache the design
  otherwise avoids; first measure the halt latency in the hardware gate.

Parked (no change now, with reason):
- `ERROR: error in gcode` as an error tail: the 150 ms quiet already ends the transaction.
- Raising the 243/254-byte A2 limits to CFW's 535: no client sends such lines.
- `buffer <G-code>` keeps its rule, although both firmwares only queue the line and answer
  `Command buffered: …` at once.
- A file paused by `M25`/`M600` in the G-code reports `is_playing` `0` with the file open
  (`22/.../Player.cpp:1164-1175`), so downloads are relayed then: the machine does not
  move, and stock 1.0.8 behaves the same (no `P:` then).

Community Controller through the gateway on CFW (fork `V2arK/Carvera_Controller`, branch
`gateway-sync-2.3`, based on Community Controller 2.3.0; "Controller patch"): it detects
CFW from `version` (passed through unchanged), then uses `is_playing` from status for its
own job checks (`CC/main.py:6411-6418`), continuous jog (rule 7), `$F`/`$O` overrides and
M46x probing (end rules above). USB baud negotiation runs only on a direct USB connection
(rule 8). The fork's two settings parse the diagnose frame and the `Playing /<path>`
text, both unchanged on CFW. Community Controller 2.3.0 reads the ext-out flag from the
10-value `S:` of 2.3.0c; an older one reads the trailing `0` and shows Auto Ext. Out as
off, through the gateway or not, so on 2.3.0c use 2.3.0 or later. The fork's other fixes
are on the app side: the notice banner shows the gateway's busy reasons and timeout
notices without blocking the screen, motor-driver alarms can be unlocked, and a USB port
held by the gateway gets a message naming the cause. No gateway rule depends on them.

## Configuration

Flags: `-serial` (default `/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_A50285BI-if00-port0`),
`-baud` (115200), `-listen` (`:2222`), `-name` (`Carvera Air (Pi)`), `-pace` (5ms),
`-log-level` (info), `-state-dir` (`/var/lib/carvera-gateway`), `-sync-clients` (false),
`-stock-halt-ext-off` (false), `-trace` (empty: off).

## Known limitations

- Community computes local time with daylight saving, official without; if both connect
  while their clocks differ by more than 10 s they may each reset the machine clock on
  connect. Harmless for machining.
- During a transfer the machine is deaf; a halt first cancels the transfer.
- An `abort` sent within one status poll (200 ms) of `play` is not taken by `is_playing`:
  no status has shown the job playing yet ("Realtime and priority", Abort acceptance).
  On Community Firmware the gateway may then re-send it on status proof; 2.3.0c answers
  the re-send with `Abort already pending` (which takes the abort), but a re-send decoded
  during the `M5` dwell waits behind it and holds status and halt for up to 3 s.
- After a gateway restart in the middle of a job the playing file is unknown, so it is not
  announced to clients that connect later.
- On Community Firmware (2.2.0c and 2.3.0c) any A2 or B0 a client sends while the
  firmware is in a blocking step holds status, halt (0x18) and feed hold until that step
  ends ("Community Firmware support", rule 2). The gateway writes none of its own and holds
  client and priority lines during a drain (`Wait`, or a taken abort until its text) and
  behind a blocking line it sent,
  but it cannot see every step:
  - during a job the player is normally waiting for room in a full motion queue, so a line
    sent then (MDI, `M220`, `$F`/`$O` overrides, `abort`/`suspend`/`resume`, and the
    `version`/`model`/`time`/`ftype` queries of a device that connects mid-job) delays halt
    by up to the remaining time of the move being executed, tens of seconds for a long slow
    move;
  - a line sent during an automatic tool change, probing, homing or a dwell started by a
    job file, the machine's button or another means the gateway does not see (status
    `Run`, `Home` or `Idle`; `Tool` is only the manual tool-change wait, which does not
    block) delays halt until that step ends;
  - a line written after a `$J` the firmware shortened at a soft limit delays halt until
    that move ends, because the status end ends such a line when it starts.
  A single client on a direct USB connection hits the same delay with its own lines; the
  gateway makes it more likely, because several devices can send lines. For an immediate
  stop during a job press halt before sending anything else. A halt held longer than 30 s
  is logged as not confirmed, but its first 0x18 is still in the firmware's ring and acts
  when the step ends; halt re-sent throughout a long freeze can overflow the 1024-byte
  ring (`ERROR: serial receive buffer full`, broadcast).
- On Community Firmware, after a transfer that ends without success, the firmware drops all
  input for about 1 s. A halt then acts on the first halt-loop re-send after the blackout
  (within 200 ms of its end); a feed hold `!` or jog stop 0x19 sent in it acts when the
  gateway writes it again at the end of its hold, so one that falls between the firmware's
  real blackout end and the gateway's estimate (no closing text, SD card slow to delete a
  cancelled upload) may be lost. Stock 1.0.8 keeps serving its idle loop (status and halt)
  in that second ("Facts the design rests on"). After a cancelled upload the firmware's
  blackout can outlast `InputBlackout` by its SD close/delete time, so a priority line or
  realtime replay written at the hold's end may be lost; a priority line is then re-sent on
  status proof, about 1.6-2.8 s after the cancel (up to about 3.7 s after the cancel while
  the kind is unknown). Nothing moves during an upload.
- On Community Firmware a halt during an `.lz` upload's decompression is taken only when
  the decompression ends: the firmware decodes nothing until then. The upload's session is
  normally still open, so the halt writes B5 first and its `0x18` may be lost in the UART
  FIFO; the first halt-loop re-send after the decompression then acts (within about
  200 ms of its end). Only after the session has ended does the first `0x18` wait alone
  in the FIFO and act at the end ("Realtime and priority"). Nothing moves meanwhile.
- On Community Firmware 2.3.0c a halt during a download's first-MD5 hash ("Files",
  download step 2; the machine is idle) is taken only after the hash, and is lost if the
  hash outlasts the 30 s halt loop (inferred from source, not measured).
- After a gateway restart or a port reopen during a decompression the decompress state
  starts only at the next decompress text, so on stock a line written before it can still
  run late (by one progress gap at most). A `?` the link wrote before such a state started
  can still expire unanswered; the status loss then resets the firmware kind, which is
  re-detected after the decompression.
- `-stock-halt-ext-off` rests on the stock firmware source only: that the halt leaves EXT
  running and that `switch extendout off` stops it are not yet seen on hardware
  (`docs/hardware-testing.md`, stock gate).
- `DecompressQuiet` (15 s) is set before the hardware gate has measured the largest gap
  between progress texts and is revised from that measurement; a longer gap ends the state
  early, and a line written then runs late (stock) or is lost (Community Firmware).
- On Community Firmware a line lost on the wire (CRC mismatch, ring overflow) ends at its
  status without a warning, where the stock end marker would time out with one.
- On Community Firmware each transfer that ends without success usually costs a status
  loss: a `?` written into the firmware's 1 s input blackout is dropped and expires, so for
  about 1.6 s clients get no fresh status ("Waiting on Comms" after 1.5 s) and the firmware
  kind is re-detected.
- Continuous jog is written only from `Idle`. With the spindle on (status `Run`) or after
  `$X` on a latched hard limit (status `Home`), a continuous-jog press is refused with
  `^Y`; use step jog or `$H` there. Step jog and `$H` are not affected.
- The list of lines refused as taking over the serial link is partial: `dfu`, `break`, an
  `M485.1` inside a job file, or a hand-edited `config.txt` (`protocol smoothie`, a
  `uart.baud_rate`) still end the link until the SD card is fixed.

## Testing

- Unit tests per package against byte-level fixtures from protocol.md.
- `fakemachine` speaks the serial side over an in-memory pipe; integration tests run the
  gateway against it with several simulated clients. It models stock 1.0.8 by default and
  Community Firmware 2.2.0c or 2.3.0c on request; the integration tests run against all
  three (the Community Firmware-only cases against both releases), so 1.0.8 and 2.2.0c
  stay covered while the machine runs 2.3.0c and they can no longer be tested on
  hardware. A golden record of the frames the gateway writes in a canonical stock session
  (taken before the Community Firmware work) guards the stock wire behaviour; it changes
  only for the deltas listed in the Community Firmware plan. In CFW mode the fake records
  every A1 byte that waited behind a held A2 or B0 and which line held it; an end-to-end
  test fails if a frame the gateway wrote on its own held one.
- Hardware gates: `docs/hardware-testing.md` holds the basic gate before enabling the
  service, the stock 1.0.8 gate and the Community Firmware 2.3.0c gate (gateway `-trace`
  on), including the measurements that revise the judgment-call timings
  (`DecompressQuiet`, `FirstMD5Wait`, `AbortDrainMax`). Rules for stock only
  (`-stock-halt-ext-off`, the paused diagnose refresh during a job) are tested against
  the fake firmware only.

## Deployment

Static `linux/arm64` binary at `/usr/local/bin/carvera-gateway`, systemd unit running as
system user `carvera-gw` with `SupplementaryGroups=dialout plugdev` (Raspberry Pi OS's openocd udev rule puts the FTDI adapter in `plugdev`). The unit is ordered only
`After=network.target`, not on `network-online.target`: discovery re-reads the interfaces
every second, and the Pi's own Controller must not wait for the network at boot. The Pi's Controller connects to
`127.0.0.1`. A firewall on the Pi must allow 2222/tcp from the networks the remote apps use;
UDP 3333 broadcast is outbound.
