# carvera-gateway

A Raspberry Pi service designed to own a Carvera Air's only USB serial link (stock
firmware 1.0.8 or Carvera Community Firmware 2.2.0c) and let several controller apps
(Carvera Community Controller, the official Makera controllers on desktop and Android)
connect to it over TCP 2222 at the same time. It is designed so that every client sees
live status and can command, halt and transfer files, and it advertises itself on UDP 3333
like a machine so the apps can find it in their device lists.

Status: the gateway has run against a Carvera Air (firmware 1.0.8); the frame format, the
frame loss its write gate prevents and the firmware behaviour seen through it are recorded
under "Verified on hardware" in [docs/protocol.md](docs/protocol.md) and
[docs/design.md](docs/design.md). The rest is tested against a fake firmware built from
docs/protocol.md (`internal/fakemachine`). The features added since (plan Tasks 11-15:
origin logging and the priority re-send wait, the serial trace, shared diagnose reads,
downloads during a job with copies of uploaded files, and the Community Controller patch)
are not yet verified on hardware or with the real controller apps, and neither is the
Community Firmware support (plan Tasks 16-24), which is tested only against the fake
firmware's Community Firmware mode. Treat the behaviour above as intended until the
hardware gates below have passed.

Design: [docs/design.md](docs/design.md). Protocol reference: [docs/protocol.md](docs/protocol.md).

## Build

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -o carvera-gateway ./cmd/carvera-gateway
```

Tests: `go test -race ./... && go vet ./...`

## Flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `-serial` | `/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_A50285BI-if00-port0` | Machine serial port |
| `-baud` | `115200` | Serial baud rate |
| `-listen` | `:2222` | TCP address for controller apps |
| `-name` | `Carvera Air (Pi)` | Name advertised on UDP 3333 |
| `-pace` | `5ms` | Gap after every frame written to the machine |
| `-log-level` | `info` | `debug`, `info`, `warn` or `error` |
| `-trace` | empty (off) | Append one line per frame written to or read from the machine to this file (mode 0600, rotates at 50 MiB keeping one `.1` file). Columns: time, `>` written or `<` read, origin (client id, `gateway`, `machine`), frame type, payload length in bytes, payload (escaped text; hex for B-frames); `RAW` marks bytes outside a frame and a trailing `ERR` a write that failed. For the service use `/var/lib/carvera-gateway/serial.trace` (the state dir, writable by the service user); a path the gateway cannot create makes it exit at start, before it opens the serial port |
| `-sync-clients` | `false` | Read the switch state (`diagnose`) after anything that may change it and every 10 s, and push changed state to every app, and announce the playing file (`Playing /sd/...`) to the other apps and to apps joining mid-job; stock Community Controller only logs these frames, so it is meant for the patched controller |
| `-state-dir` | `/var/lib/carvera-gateway` | Where the `config.txt` fallback copy and copies of files uploaded through the gateway (`files/`, at most 200 MiB) are kept (the unit's `StateDirectory`); if unusable, the config copy is kept in memory only and no uploaded files are kept |

To change flags for the service, run `sudo systemctl edit carvera-gateway` and override
`ExecStart` (an empty `ExecStart=` line first, then the new command).

## Install on the Pi

1. Turn the machine's own Wi-Fi off, since the gateway is its only link: from any
   controller's MDI console send `config-set sd wifi.enable false`, then restart the machine.
2. Copy the binary and unit to the Pi (from the build machine, in the repository root;
   `<user>@<pi>` is your login on the Pi):

   ```sh
   scp carvera-gateway deploy/carvera-gateway.service <user>@<pi>:/tmp/
   ```

   Then install them on the Pi:

   ```sh
   id carvera-gw >/dev/null 2>&1 || sudo useradd --system --no-create-home --shell /usr/sbin/nologin carvera-gw
   sudo install -m 0755 /tmp/carvera-gateway /usr/local/bin/carvera-gateway
   sudo install -m 0644 /tmp/carvera-gateway.service /etc/systemd/system/carvera-gateway.service
   sudo systemctl daemon-reload
   ```

3. Run the hardware gate below with `sudo systemctl start carvera-gateway` and
   `sudo systemctl stop carvera-gateway`. Do **not** enable the unit yet.
4. Only after every gate step passes: `sudo systemctl enable carvera-gateway`.

Point the Pi's own Controller at `127.0.0.1` (port 2222). Remote controllers either pick
`Carvera Air (Pi)` from their device list or connect to the Pi's address on port 2222.

Logs: `journalctl -u carvera-gateway -f`

## Firmware

Both stock firmware 1.0.8 and Carvera Community Firmware 2.2.0c are supported. Nothing is
configured: the gateway tells them apart from the machine's status replies (Community
Firmware adds a `G:` field) and logs the result, for example
`machine firmware kind=community`, within about a second of opening the port. It checks
again after every gap in status replies, so reflashing the machine while the gateway runs
is noticed once the machine answers again. Until it knows the firmware, it takes the
careful path: lines wait up to about 1.2 s after the port opens, and realtime bytes (halt,
feed hold, jog stop) are never delayed.

On Community Firmware the machine stops reading everything, including halt and status
requests, while it finishes certain steps if a line reaches it during one. The gateway
never sends lines of its own there and holds client lines where it can see such a step,
but it cannot see them all. What this means in practice:

- During a job, press halt before sending anything else. A line sent while a job runs
  (an MDI command, a feed or spindle override, abort, suspend or resume, or a controller
  connecting and asking for the version) can delay halt until the move being executed
  ends, which can be tens of seconds for a long slow move.
- A line sent during an automatic tool change, probing, homing or a dwell that a job file
  or the machine's button started delays halt until that step ends.
- A line sent right after a step jog that the machine shortened at a soft limit delays
  halt until that jog move ends.
- A halt held back this way for more than 30 s is logged as `halt not confirmed; giving
  up`, but it still acts when the step ends.
- `abort` during a job: the machine first finishes its queued moves (state `Wait`, an
  estimated 12 s on hardware), and the gateway logs `abort accepted`. Pressing abort
  again is not sent again; the controller is told `abort already in progress: the
  machine finishes its queued moves; halt stops at once`. Halt still stops at once. A
  suspend or resume pressed while an abort is under way is refused the same way.
- A priority line (abort, suspend, resume) that has to wait gets an immediate reply
  `<word> queued until ...; halt stops at once`, so the button does not look dead. While
  the machine shows `Alarm` they are not sent at all: unlock with `$X` first.
- After an upload or download that did not finish (cancelled, refused or failed), the
  machine ignores all input for about a second. Halt acts within 0.2 s after that second;
  a feed hold or jog stop sent in it is sent again when the gateway's wait ends, and may
  still be lost if the machine's SD card is slow to delete a cancelled upload. Status may
  pause for about 1.6 s ("Waiting on Comms"), and the firmware is detected again.
- Continuous jog starts only when the machine is `Idle`. With the spindle on, or after
  `$X` while an axis still rests on a hard limit switch (status `Home`), a continuous-jog
  press is refused; use step jog or `$H` there. Step jog and `$H` work in both cases.
- Rarely, after a very short tap of continuous jog, a new press within about 1 s does not
  move (the tap's release reached the gateway before the tap). The controller is told the
  jog ended, so release and press again.
- A line lost on the wire ends without a `transaction timed out` warning in the journal,
  unlike on stock firmware.

On both firmwares the gateway never sends a line that would change the serial link: a
`baud` command with a rate, any G-code line with `M485` (also inside `buffer`), or
`config-set` of `protocol` or of a key starting with `uart`. The controller gets
`error: not allowed through the gateway: it would change the serial link`. The list is
not complete: `dfu`, `break`, an `M485.1` inside a job file, or a hand-edited
`config.txt` (`protocol smoothie`, a `uart.baud_rate`) still cut the link until the SD
card is fixed. Uploads are refused with `error: Machine is busy.` while a job may be
active.

## Hardware gate

Before enabling the service, in order:

1. Start and stop the gateway three times with the machine idle and confirm it does not
   reset. If it does, the unit must not use `Restart=always`.
2. Two real Community Controllers (Pi and laptop) plus the Android app see live status.
3. Jog, MDI, upload, download, halt during an upload; spindle off, no tool, Z raised.
4. Run `config-set`, `play` and `cat`, and watch `journalctl -u carvera-gateway` for
   `transaction timed out` or `machine stopped answering`; either means a frame was lost.
5. Start a job, then connect a second controller: its `config.txt` download is served
   from the gateway's copy, with no "config download failed" error.
6. Connect two controllers at the same moment (for example the Pi and the laptop): both
   finish their connect sequence (model, version, config download, time, ftype,
   diagnose) and the journal shows no `transaction timed out`.

## Safe test job

The gates below that run a job use this air-cut job in work coordinates (never `G53`:
Community Controller's "go to path origin" reads the file's X and Y as work coordinates,
and a `G53` file stopped the machine on a soft limit on hardware). Save it on the laptop
as `gw-test.nc` and upload it from a controller:

```gcode
G90 G21
G0 Z10
G1 X10 Y0 F500
G1 X10 Y10
G1 X0 Y10
G1 X0 Y0
G1 X10 F30
G1 X0 F500
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
G1 X1
G1 X0
```

Z stays at 10 mm above work zero throughout. The job moves in a 10 mm square (about 5 s),
makes one slow 20 s move (`F30` over 10 mm), returns, then makes 50 short 1 mm moves
(about 10 s); about 40 s in all. The short moves are there because the machine reads
the file ahead into a queue of 32 moves and stops reporting the job as playing once the
whole file is read, while the queued moves still run; `abort` then prints `Not currently
playing` and `suspend` is refused. With this file the job reports playing through the
square and the slow move, and stops doing so a few seconds after the slow move ends. A
step that needs a playing job acts during the square or the slow move, never during the
short moves at the end. Before pressing abort, suspend or halt in such a step, confirm in
the trace that the latest status shows the job playing: a `P:` field (stock), or a `P:`
field whose fourth value is `1` (Community Firmware).

An `abort` or `suspend` does not discard the queued moves: the machine shows `Wait` while
it runs them out. During the square that includes the slow move, so expect `Wait` for
about 30 s unless halted; this is the firmware, not a gateway fault.

Before every gate step that jogs or runs a job:

- spindle off, no tool, nothing under the spindle;
- set the work origin (X, Y and Z) in the middle of the travel, at least 30 mm from every
  limit and with Z zero at least 30 mm below the top of Z travel, so every move of the
  job, and every jog at low feed, stays inside the travel limits;
- jog at a low feed (for example 500 mm/min);
- keep the machine's stop button within reach, and press it if motion continues longer
  than the step expects. Steps that test a halt held back on purpose (Community step 8)
  expect motion to continue until the current move ends.

## Hardware gate: last run on stock 1.0.8 (before flashing)

This is the last chance to test stock firmware on hardware. Deploy this build with the
serial trace on (`sudo systemctl edit carvera-gateway`, then an empty `ExecStart=` line
and `ExecStart=/usr/local/bin/carvera-gateway -trace /var/lib/carvera-gateway/serial.trace`)
and prepare the machine as in "Safe test job" above; "a job" below is that test job.

1. Start the gateway: the journal shows `machine firmware kind=stock` within 1 s. If it
   never appears, the machine's status frames fail the gateway's CRC check; stop and
   report it.
2. Repeat items 3 and 4 of the gate above.
3. Start a job and, during the square, once the status shows it playing, press abort
   once: the trace shows one `abort` frame, the journal shows `abort accepted`, and no
   `priority line not confirmed` warning follows. The machine shows `Wait` for about
   30 s while it runs out the queued moves (the rest of the square, the slow move and
   some short moves), then leaves `Wait`; halt to end it sooner.
4. Start a job again and, during the square, once the status shows it playing, press
   abort five times quickly: the trace shows one `abort` frame. Expect the same 30 s
   `Wait` as in step 3, or halt.
5. Before flashing, download `config.txt` and check it has `protocol makera` or no
   `protocol` line: with `protocol smoothie` the machine would send no framed status at
   all after the flash.

## Hardware gate: after flashing Community Firmware 2.2.0c

Run with the serial trace on (as above) and prepare the machine as in "Safe test job";
"a job" below is that test job, started from a controller. Steps 1-12 keep their numbers
because review notes cite them. Record the results (pass or fail, and every measured
time) in `.superpowers/sdd/2026-11-17-carvera-gateway/progress.md`.

1. The journal shows `machine firmware kind=community` within 1 s of start; status
   frames in the trace carry `|G:`.
2. The Pi's and the laptop's Community Controllers connect: version `2.2.0c`, the config
   download completes, and both show live status.
3. Step jog each axis: it moves; the trace shows `$J ...` followed by `?`, never an
   `echo gw` frame; no `transaction timed out`. Each line's reply in the trace comes
   before the next client line is written.
4. Continuous jog on the Pi, at a low feed, away from the limits: it moves while held and stops within about 0.5 s of release;
   no line is written between `$J -c` and `^Y`; the laptop's status keeps updating. Tap
   the jog button as briefly as possible ten times: no motion after any release, and a
   normal press-and-hold right after the ten taps still jogs, because the app
   got its `^Y` for every refused tap. Continuous jog from the phone, starting at least
   30 mm from the limit it moves towards, then turn the phone's Wi-Fi off: motion stops
   within about 0.5 s (if it does not, press the stop button).
5. `config-set sd <harmless key> <same value>`, then download `config.txt` and compare
   it with the copy from before: no stray `echo` line.
6. Switch state: the trace shows `*` written and an 82 frame answered, also while a job
   plays (during the square or the slow move); the patched app updates its switches.
   Compare one `*` reply with one console `diagnose` reply: the same fields in the same
   order.
7. Start the job with "go to path origin" and "margin" ticked (`buffer M495 ...` then
   `play`): no line is written after `play` until the job runs; the laptop's status is
   never older than 1.5 s during the M495; halt during the margin trace stops the machine
   at once (`ERROR: Abort during cycle`, journal `halt confirmed by=halt text`); `$X`
   clears it.
8. Run the job and send `$F S120` from the laptop during the square: one line in the
   trace, no marker. Run it again and, during its slow 20 s move (inside the travel, away
   from every limit), confirm the status shows the job playing, send `$F S100` from the
   laptop, press halt 1 s later, and record the halt latency from the trace (expected:
   until that move ends, up to about 19 s, as stated under "Firmware" above; a latency
   near zero means the job was no longer playing and the step measured nothing).
9. During the square of a job, once the status shows it playing, press abort three
   times within 2 s, then halt 3 s after the first abort: one `abort` frame in the trace;
   state `Wait` (the abort waits up to about 1.2 s for the current square side to end
   first); journal `abort accepted`; the halt text arrives within 0.5 s of the halt
   write. Without the halt the `Wait` would last about 30 s (see "Safe test job").
10. After the job: status shows `P:...,0,...`; a new controller connects and its config
    download is relayed from the machine (a machine B0 in the trace).
11. Upload from the laptop while a job plays (during the square or the slow move, with
    the status showing it playing): refused at once (no B0 in the trace).
12. MDI `baud 921600`: the reply is `error: not allowed through the gateway...` and
    nothing is written.
13. During the square of a job, once the status shows it playing, send `suspend` from
    the Pi and `abort` from the laptop one second later, then halt 2 s after the abort:
    the trace shows no `abort` frame at all (the laptop got the `queued until` text; the
    drain hold keeps the `abort` held and the confirmed halt clears it); the halt text
    arrives within 0.5 s of the halt write, because the suspend's own freeze (until the
    current square side ends, at most 1.2 s) is over by then and the held `abort` added
    none. Without the halt the suspend's `Wait` would last about 30 s.
14. `cat` a file longer than 200 bytes from the laptop while the Pi watches its MDI log:
    the whole file reaches the laptop and no stray text appears on the Pi.
15. Hard-limit recovery is covered by the fake firmware only
    (`TestLimitRecoveryThroughGateway`, `TestLimitRecoveryEndToEnd`): tripping a hard limit on purpose needs soft limits off
    and a move into the switch, which is not safe to stage. If one trips in normal use,
    `$X` then a jog off the switch must work through the gateway; record it.
16. Cancelled upload delay: start an upload of a large file from the laptop and cancel it
    in the app. From the trace, measure D, the time from the gateway's B5 to the
    machine's `Info: Upload canceled by Controller!` (the machine prints it after its 1 s
    blackout, so D is always above 1 s). If D is more than 1.2 s (the gateway's wait), the
    wait ends before the machine listens again (its SD card took more than 0.2 s to close
    and delete the file); report D, since the wait should then end only on that text (at
    most 3.2 s).

## Known limitations

- Community computes local time with daylight saving, the official controller without; if
  both connect while their clocks differ by more than 10 s they may each reset the machine
  clock on connect. Harmless for machining.
- During a transfer the machine is deaf; a halt first cancels the transfer. Other lines
  sent while a transfer runs are refused with `error: Machine is busy.`; send them again
  when it ends.
- Every controller downloads `/sd/config.txt` when it connects, and the firmware refuses
  downloads while the machine moves. The gateway remembers the file from the last download
  it relayed and serves that copy only when a config download would otherwise be refused
  (during a job, or while another transfer runs). The copy is dropped on `config-set`,
  `config-restore`, `enable_4th_hd`, `disable_4th_hd`, an `mv`/`rm` of `config.txt` and a
  `config.txt` upload sent through the gateway; an edit made any other way (e.g. directly
  on the SD card) is noticed at the next relayed download.
- After a gateway restart in the middle of a job the playing file is unknown, so it is not
  announced to apps that connect later.
- Status polls stop during a transfer, so a download sent straight after a long transfer
  is refused with `error: Machine is busy.` until the next status reply (about 200 ms);
  retrying then works.
