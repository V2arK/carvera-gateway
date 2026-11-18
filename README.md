# carvera-gateway

A Raspberry Pi service designed to own a Carvera Air's only USB serial link (stock
firmware 1.0.8) and let several controller apps (Carvera Community Controller, the official
Makera controllers on desktop and Android) connect to it over TCP 2222 at the same time. It
is designed so that every client sees live status and can command, halt and transfer
files, and it advertises itself on UDP 3333 like a machine so the apps can find it in
their device lists.

Status: the gateway has run against a Carvera Air (firmware 1.0.8); the frame format, the
frame loss its write gate prevents and the firmware behaviour seen through it are recorded
under "Verified on hardware" in [docs/protocol.md](docs/protocol.md) and
[docs/design.md](docs/design.md). The rest is tested against a fake firmware built from
docs/protocol.md (`internal/fakemachine`). The features added since (plan Tasks 11-15:
origin logging and the priority re-send wait, the serial trace, shared diagnose reads,
downloads during a job with copies of uploaded files, and the Community Controller patch)
are not yet verified on hardware or with the real controller apps. Treat the behaviour
above as intended until the hardware gate below has passed.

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
