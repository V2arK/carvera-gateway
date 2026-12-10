# carvera-gateway

A small service that owns a Makera Carvera Air's USB serial link and lets several
controller apps use the machine at the same time. The machine itself talks to one
controller at a time; with the gateway, the Carvera Community Controller on a Raspberry Pi
next to the machine, the same app on a laptop and the official Makera apps (desktop and
Android) can all be connected at once. Every app sees live status and can jog, send MDI
lines, run jobs, halt and transfer files, and the gateway advertises itself on UDP 3333
like a machine, so the apps find it in their device lists.

It is written in Go, has one dependency (`go.bug.st/serial`) and runs as a systemd service
on a Raspberry Pi 5 (any Linux machine with the USB cable plugged in should do).

> **Safety.** This software sends commands to a CNC machine. It is a hobby project, not
> affiliated with or endorsed by Makera, and comes with no warranty (see
> [LICENSE](LICENSE)). Keep the machine's physical stop button within reach, and run the
> checks in [docs/hardware-testing.md](docs/hardware-testing.md) before you rely on it.

## Status

| Firmware | Status |
| --- | --- |
| Stock 1.0.8 | Run on a Carvera Air with three apps connected at once: jog, MDI, jobs, halt during motion and during an upload, uploads and downloads, switch state and a job started on one device followed on the others. The extractor-off flag (`-stock-halt-ext-off`) and the paused switch-state refresh during a job are tested only against the fake firmware in `internal/fakemachine`. |
| Carvera Community Firmware 2.3.0c | Supported, and the firmware the author's Carvera Air runs. Tested against the fake firmware; the hardware gate in [docs/hardware-testing.md](docs/hardware-testing.md) has not been run yet. See "Firmware" below for what differs. |
| Carvera Community Firmware 2.2.0c | Supported, but tested only against the fake firmware. |

Only the Carvera Air has been tested. The Carvera (C1) uses the same firmware protocol and
may work, but it is untested.

## How it works

- One goroutine owns the serial port and writes at most one frame the firmware has not
  consumed yet, because a frame written while the firmware sends a long status reply is
  lost (its receive FIFO is 16 bytes).
- Each app's request is a transaction; the reply is routed back to the app that asked,
  while status and other unsolicited output go to every app.
- Halt, feed hold and jog stop are realtime bytes and are never queued behind lines.
  `abort`, `suspend` and `resume` jump the queue.
- File transfers (upload, download) hold the link for the duration; other apps get
  `error: Machine is busy. (transfer running)` until it ends, and a halt cancels the
  transfer first. The gateway's busy refusals say why in brackets, and a line that gets
  no reply in time is answered `gateway: no reply within <N> s; the line may still run`.
- `config.txt` is cached so an app connecting during a job (when the firmware refuses
  downloads) still finishes its connect sequence.

Details: [docs/design.md](docs/design.md) (design and the reasons behind each rule) and
[docs/protocol.md](docs/protocol.md) (the firmware's framed protocol, from its source and
from traces).

## Controller apps

Unpatched apps work: Carvera Community Controller and the official Makera controllers
connect to the gateway as if it were the machine. Two optional features need a small
patch to Community Controller, published as the `gateway-sync-2.3` branch of
[V2arK/Carvera_Controller](https://github.com/V2arK/Carvera_Controller/tree/gateway-sync-2.3)
(based on Community Controller 2.3.0; the older `gateway-sync` branch is based on 2.2.0):

- switch state (for example the light) changed on one device shows on the others (setting "Accept Shared Switch State");
- a job started on one device is followed on the others, including a device that connects
  mid-job (setting "Follow Jobs Started Elsewhere").

Both need the gateway's `-sync-clients` flag. The branch also shows the gateway's
refusals and notices in a banner for a few seconds instead of an alarm, offers unlock
(with a warning that the position may be lost) after a motor-driver alarm, and says when
a USB port is held by another program. On Community Firmware 2.3.0c use Community
Controller 2.3.0 or later (patched or not): older versions show Auto Ext. Out as off.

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
| `-sync-clients` | `false` | Read the switch state (`diagnose`) after anything that may change it and every 10 s (on stock firmware the 10 s read pauses while a job plays; stock-only, tested against the fake firmware only), push changed state to every app and the last state to an app that connects, and announce the playing file (`Playing /sd/...`) to the other apps and to apps joining mid-job; stock Community Controller only logs these frames, so it is meant for the patched controller |
| `-stock-halt-ext-off` | `false` | On stock firmware, after a halt (a stop press or an alarm the machine raised itself, such as a hard limit), write `switch extendout off` once, before any queued line: the stock halt sets the external output (EXT) to off but keeps its PWM duty, so an extractor on EXT keeps running, and `M852` is refused while halted. Once more only after `$X`, `M999`, `$H` or `reset`, or after the gateway loses and reopens the serial link while the machine is still in alarm. Never written on Community Firmware, whose halt already cuts the duty. Unverified on hardware (tested against the fake firmware only), hence off by default |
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

3. Set `-serial` to your machine's port (`ls /dev/serial/by-id/`; the default is the
   author's adapter) with `sudo systemctl edit carvera-gateway` as shown under "Flags".
4. Run the checks in [docs/hardware-testing.md](docs/hardware-testing.md) with
   `sudo systemctl start carvera-gateway` and `sudo systemctl stop carvera-gateway`. Do
   **not** enable the unit yet.
5. Only after every check passes: `sudo systemctl enable carvera-gateway`.

Point the Pi's own Controller at `127.0.0.1` (port 2222). Remote controllers either pick
`Carvera Air (Pi)` from their device list or connect to the Pi's address on port 2222.

Logs: `journalctl -u carvera-gateway -f`

## Firmware

Stock firmware 1.0.8 and Carvera Community Firmware 2.2.0c and 2.3.0c are supported.
Nothing is configured: the gateway tells stock from Community Firmware by the machine's
status replies (Community Firmware adds a `G:` field) and logs the result, for example
`machine firmware kind=community`, within about a second of opening the port; the two
Community Firmware releases need no different handling. It checks again after every gap
in status replies, so reflashing the machine while the gateway runs is noticed once the
machine answers again. Until it knows the firmware, it takes the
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
  estimated 12 s on hardware; Community Firmware 2.3.0c flushes them instead), and the
  gateway logs `abort accepted`. Pressing abort again is not sent again; the controller
  is told `abort already in progress; halt stops at once`. Halt still stops at once. A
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
card is fixed. Uploads are refused with `error: Machine is busy. (job running)` while a
job may be active.

After an upload of a compressed (`.lz`) file the machine decompresses it and reads no line
meanwhile (Community Firmware reads nothing at all, halt included, until it ends). Lines
sent then are refused with `error: Machine is busy. (upload decompressing)`; send them
again once the upload's success text appears. Nothing moves meanwhile; on Community
Firmware a halt pressed then acts when the decompression ends, by the gateway's halt
re-send within about 200 ms of the end (the upload is normally still open then, so the
halt cancels it first and its first `0x18` may be lost).

## Known limitations

- Community computes local time with daylight saving, the official controller without; if
  both connect while their clocks differ by more than 10 s they may each reset the machine
  clock on connect. Harmless for machining.
- During a transfer the machine is deaf; a halt first cancels the transfer. Other lines
  sent while a transfer runs are refused with `error: Machine is busy. (transfer
  running)`; send them again when it ends.
- Every controller downloads `/sd/config.txt` when it connects, and the firmware refuses
  downloads while the machine moves. The gateway remembers the file from the last download
  it relayed and serves that copy only when a config download would otherwise be refused
  (during a job, or while another transfer runs). The copy is dropped on `config-set`,
  `config-restore`, `enable_4th_hd`, `disable_4th_hd`, an `mv`/`rm` of `config.txt` and a
  `config.txt` upload sent through the gateway; an edit made any other way (e.g. directly
  on the SD card) is noticed at the next relayed download.
- After a gateway restart in the middle of a job the playing file is unknown, so it is not
  announced to apps that connect later.
- Status polls stop during a transfer and while an upload decompresses, so the status is
  stale right after one. A download or upload sent then (such as the next file of a
  Community Controller 2.3.0 batch upload) waits for the next status reply, polled at
  once, usually well under a second, and is refused with `error: Machine is busy. (job
  running)` only if that reply shows a job may be active.

## License

MIT, see [LICENSE](LICENSE).
