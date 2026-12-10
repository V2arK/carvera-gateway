# Carvera "makera" framed protocol reference (firmware 1.0.8)

Scope: what stock Makera firmware 1.0.8 does on its USB serial link and its WiFi TCP link, and what the two desktop controllers expect, so that `carvera-gateway` and a fake machine can be written from this file alone.

Source prefixes used in citations:

| Prefix | Meaning |
|---|---|
| `FW/` | firmware `fw/src/` (Makera fork of Smoothieware, `VERSION "1.0.8"` at `FW/modules/utils/simpleshell/SimpleShell.cpp:82`) |
| `CC/` | Community Controller 2.2.0 `carveracontroller/` |
| `MK/` | official Makera Controller `mkctl/src/src/` |
| `cfw23/` | Community Firmware 2.3.0c, single files from tag `2.3.0c` (`Player.cpp`, `Kernel.cpp`) |
| `stock 1.0.9` | stock firmware 1.0.9 `src/` (Makera's CarveraFirmware tag `v1.0.9`), cited where no 1.0.8 source line is known; paths are relative to `src/modules/utils/player/` unless given |

Tags: **V** = read in source (behaviour derived from code, not run against hardware). **I** = inferred (reason given). **R** = my own computation (Python reimplementation; CRC check value `crc("123456789") = 0x31C3` confirms the variant).

---

## 1. Frame

```
86 68 | LEN_hi LEN_lo | TYPE | PAYLOAD (N bytes) | CRC_hi CRC_lo | 55 AA
```

| Field | Rule | Src |
|---|---|---|
| Header | `0x8668`, bytes `86 68` | `FW/libs/PublicData.h:12` V |
| LEN | big-endian u16 = `1 + N + 2` (type + payload + CRC). Header and footer are not counted. Total wire size = LEN + 6 | `FW/libs/StreamOutput.cpp:35-38` V |
| CRC | CRC-16/XMODEM: poly `0x1021`, init `0x0000`, no reflection, no final XOR. Covers LEN(2) + TYPE(1) + PAYLOAD(N). Sent big-endian | table `FW/modules/utils/wifi/WifiProvider.cpp:60-62`, loop `FW/libs/StreamOutput.cpp:11-22`, `:38-40` V; variant R |
| Footer | `0x55AA`, bytes `55 AA` | `FW/libs/PublicData.h:13` V |

Worked examples (R; the Community encoder `CC/protocols/framing.py:303-318` uses the same layout, V):

| Frame | Bytes |
|---|---|
| A1 `?` | `86 68 00 04 A1 3F 35 33 55 AA` |
| A2 `version` | `86 68 00 0A A2 76 65 72 73 69 6F 6E CC A0 55 AA` |
| A1 0x18 | `86 68 00 04 A1 18 61 B6 55 AA` |
| A1 `!` / `~` | `86 68 00 04 A1 21 C6 CC 55 AA` / `86 68 00 04 A1 7E 6D D6 55 AA` |
| 90 `version = 1.0.8\n` | `86 68 00 13 90 76 65 72 73 69 6F 6E 20 3D 20 31 2E 30 2E 38 0A CB 2E 55 AA` |

### Size limits

| Direction / path | Limit | Src |
|---|---|---|
| Host to machine, command receiver (A1/A2/B0), serial and TCP | LEN <= 513 (payload <= 510); buffer 544 B | `FW/modules/communication/SerialConsole.cpp:27,120-126`; `WifiProvider.cpp:56,213-218` V |
| A2/B0 text after receive | copied into a 256-slot ring buffer (`capacity() = 255`); command + `\n` must fit in free space or it is silently dropped | `FW/modules/communication/SerialConsole.h:60`, `SerialConsole.cpp:196-210`, `FW/libs/RingBuffer.h:40-42` V |
| Host to machine during a file transfer (`gets`) | LEN <= 8208 (`XBUFF_LENGTH`); B3 data <= 8192 | `SerialConsole.cpp:24,404-424`; `FW/modules/utils/player/Player.cpp:1293` V |
| Machine to host | no protocol cap; largest real frames: B3 download 8192+7 (TCP), 83 `ls` chunks up to ~4.2 KB (flushes after >= 4000 B) | `Player.cpp:1492,1618`; `SimpleShell.cpp:455-465` V |
| Client receivers | drop frames with LEN > 8200 | `CC/protocols/framing.py:27`, `MK/Controller.py:1274` V |

### Firmware command receiver behaviour (`SerialConsole::on_serial_char_received`, `SerialConsole.cpp:77-194`; TCP twin `WifiProvider.cpp:160-282`) V

- Runs only from `on_idle` and only if not `is_uploading` (`:333-337`). One frame is consumed per call.
- No RX interrupt or software buffer: `attach_irq` attaches `nullptr` in both branches (`:55-61`). Bytes wait in the UART hardware FIFO until the main loop polls. I: the LPC1768 UART FIFO is 16 bytes, so bursts of several frames, or any frame while the firmware is busy, can overrun.
- Hunts for `86 68` byte-by-byte, discarding other bytes. Each phase (header, length, body) has a 100 ms budget (`:80`); on timeout the partial frame is dropped silently.
- `LEN > 513` drops the frame; the body bytes are then parsed as junk while hunting the next header.
- Bad footer drops the frame. **CRC is not checked** (the check is commented out, `:148-156`).
- Unknown types (including B1-B6 outside a transfer) are ignored (`:189-190`).
- Nothing is ever sent back for a dropped frame.

The transfer-time parser `gets()`/`CheckFilePacket()` (`SerialConsole.cpp:383-490`) **does** verify CRC and accepts types B1-B6 and A0-A2 only.

---

## 2. Frame types

### Host to machine

| Type | Payload | Firmware action | Src |
|---|---|---|---|
| A1 | 1 byte. `?` sets query flag (answered with 81 on next idle). `0x18` sets halt flag. `!` / `~` set / clear feed hold **only if** `enable_feed_hold` (config, default = `grbl_mode`, default true in CNC builds). Other bytes ignored (Community sends `0x1A` as a jog keepalive) | `SerialConsole.cpp:159-175`; `FW/libs/Kernel.cpp:159-165` V. I: the Air build is a CNC build, so feed hold is on |
| A2 | command text. Community strips trailing CR/LF; official sends text as given (sometimes with `\n`, e.g. `diagnose\n`) | firmware appends `\n` and queues it; an empty line from a trailing `\n` is discarded without an `ok` | `SerialConsole.cpp:176-181,212-228,362-372`; `CC/protocols/makera.py:68-74`; `MK/Controller.py:284-321,1025` V |
| B0 | `upload <path>\n` or `download <path>\n` | treated exactly like A2 (queued as a console line) | `SerialConsole.cpp:182-186`; `CC/protocols/makera.py:79-85`; `MK/Controller.py:323-363,382-400` V |
| B1-B6 | see section 3 | only inside a transfer | |

Paths are escaped by clients: space becomes `0x01`, `?` `0x02`, `!` `0x04`, `~` `0x05`; `0x03` is `&` (Community) or `*` (official). The firmware decodes these in `shift_parameter` (`0x03` becomes `*`) (`FW/libs/utils.cpp:122-157`; `CC/Controller.py:629-631`; `MK/Controller.py:666-667`) V.

### Machine to host

| Type | Payload | Src |
|---|---|---|
| 81 | `get_query_string()` including trailing `>\n` | `SerialConsole.cpp:339-342`; `Kernel.cpp:256-490` V |
| 82 | `diagnose` reply `{...}\n` | `SimpleShell.cpp:931-1075`; `SerialConsole.cpp:279-304` (`printfcmd` always uses 82) V |
| 83 | directory listing chunk(s) | `SimpleShell.cpp:455-465` V |
| 84 | end of listing, or success of `rm`/`mv`/`mkdir` (`Load directory finished.\r\n` or `ok\r\n`) | `SimpleShell.cpp:467,498,518,536` V |
| 85 | failure (`Could not open directory!\r\n` or `ok\r\n`) | `SimpleShell.cpp:469,492,513,531` V |
| 90 | text: every `stream->printf(...)` call becomes **one** 90 frame. A frame may hold a partial line, several lines, or end without `\n` | `StreamOutput.cpp:46-70`; `SerialConsole.cpp:306-330` V |
| B1-B6 | file transfer | section 3 |
| raw bytes | `cat` writes **unframed** text (`stream->puts`), and the WiFi receiver can broadcast an unframed 124-byte `Please use Controller version V0.9.12...` | `SimpleShell.cpp:563-632`; `WifiProvider.cpp:186-190` V |

Clients split 90 frames differently. Community buffers 90 payloads until `\n` (`CC/protocols/makera.py:165-175`). Official treats each 90/81/82 frame as one line: its `packetData` holds LEN(2) + TYPE + payload + CRC(2) (`MK/Controller.py:1270-1281`), and `packetData[3:-3]` (`MK/Controller.py:1297-1299`) keeps the payload minus its last byte, which is the line's trailing `\n`. So the gateway must relay frames byte-for-byte without merging or splitting them; a frame whose payload does not end in `\n` would lose a real character in the official app.

### Verified on hardware (2026-11-17, Carvera Air, firmware 1.0.8, USB)

Frames captured raw from `/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_A50285BI-if00-port0` at 115200, with the CRC recomputed over LEN + TYPE + payload (R):

| Sent (A2) | Received frame | CRC |
|---|---|---|
| `version` | `86 68 00 13 90` `version = 1.0.8\n` `cb 2e 55 aa` | matches |
| `echo gw7` | `86 68 00 0e 90` `echo: gw7\r\n` `64 a1 55 aa` | matches |
| `diagnose` | `86 68 00 5b 82` `{S:0,10000\|L:0,0\|V:1,29\|F:0,0\|G:1,0,0,0,0\|T:0\|C:1\|E:0,0,0,0,0,0,0,1\|P:0,0\|I:0\|RSSI:-73}\n` `ca b8 55 aa` | matches |

This confirms §1 (layout, LEN = 1 + N + 2, CRC-16/XMODEM big-endian) and that payloads carry no extra bytes. A first, hand-written probe sliced the payload as `[i+5 : i+LEN+3]` (one byte too long) and so showed the CRC's high byte as a stray trailing character (`d`, `p`, `\x92`, ...); the correct slice is `[i+5 : i+LEN+2]`. Any ad-hoc tool should check its slice against the CRC before trusting a payload.

### 81 status grammar (`Kernel.cpp:256-490`) V

```
<STATE|MPos:x,y,z,a,b|WPos:x,y,z,a,b|F:cur,req,ovr|S:rpm,target,ovr,vac[,spindleTemp],powerTemp,0,0,extout
 |T:tool,offset[,target]|W:volt|L:mode, state, testing, power,scale|P:lines,pct,secs|A:atc|O:delta|H:reason|C:model,func,inch,abs>\n
```
- STATE: `Sleep Pause Wait Tool Alarm Home Hold Idle Run`, with precedence in `Kernel.cpp:229-253`.
- MPos and WPos have 5 values. In Run/Home, MPos also carries the extra actuators (`:302-310`).
- `T` has 2 values with ATC (FuncSetting bit 2) and 3 values for manual tool change.
- `W`, `L`, `P`, `A`, `O`, `H` appear only when present or active. `|<designator>:cur,target` temperature blocks appear only when not `grbl_mode`.
- `L` uses `", "` separators (`:428`).

Example built from these format strings (not a capture; Air in manual-tool-change mode, values invented): `<Idle|MPos:-10.0000,-5.0000,-1.0000,0.0000,0.0000|WPos:0.0000,0.0000,0.0000,0.0000,0.0000|F:0.0,3000.0,100.0|S:0.0,0.0,100.0,0,24.5,31.0,0,0,0|T:1,0.000,-1|W:0.00|C:2,0,0,1>\n`

### 82 diagnose (`SimpleShell.cpp:931-1075`) V
`{S:state,rpm|L:state,power|V:..|F:..|G:..,beep,extin,extout,val|T:..|R:..|C:..|E:6 endstops[,a,b]|...}\n`, in an 82 frame.

---

## 3. File transfer (custom framed protocol, not XMODEM bytes)

Payloads, with `buf = "ok\r\n"` in the firmware (`Player.cpp:1143,1499`) V:

| Frame | Sent by the side receiving the file | Sent by the side sending the file |
|---|---|---|
| B1 MD5 | request: firmware sends `ok\r\n`, client sends empty | 32 ASCII hex chars (MD5 of the **uncompressed** file). Firmware download may send fewer or none (see below) |
| B2 VIEW | request: `ok\r\n` (firmware) or empty (client) | `u32 total_packets` + `u16 packet_size`, both BE (6 B) |
| B3 DATA | request: `u32 seq` (BE, from 1) | `u32 seq` + data (LEN - 7 bytes) |
| B4 END | firmware upload: `ok\r\n` = success. Client download: empty, firmware echoes B4 `ok\r\n` | |
| B5 CAN | firmware: `ok\r\n\0` (5 B, `sizeof(buf)`); clients: empty | |
| B6 RETRY | "resend your last frame": firmware `ok\r\n`, client empty | |

### Upload (client to machine), started by B0 `upload /sd/gcodes/x.nc.lz\n`

| # | Who | Frame |
|---|---|---|
| 1 | client | B0 `upload <path>\n`, then **immediately** B1 md5 without waiting (`CC/XMODEM.py:752-757`, `MK/XMODEM.py:608-622`) V |
| 2 | fw | if the conveyor is not idle: B5 and return (`Player.cpp:1160-1170`). Opens `<path>` and `/sd/gcodes/.md5/<name>`. A `.lz` path is written to `/sd/gcodes/.lz/<name>` (`:1172-1190`). Sets `is_uploading`, disables TIMER0/1 IRQs, resets the parser (`:1158,1200-1204`) |
| 3 | fw | waits for B1, stores its 32 bytes, sends B2 `ok\r\n` (`:1220-1228`) |
| 4 | client | B2 `total,packet_size`. Client packet size: TCP 8192, USB 128 (`CC/XMODEM.py:464-473`, `CC/USBStream.py:21`, `CC/WIFIStream.py:100`) V |
| 5 | fw | B3 `seq=1` (`:1246-1268`). The firmware ignores packet_size and writes LEN-7 bytes per frame |
| 6 | client | B3 `seq`+data. On a request for the same seq it resends; on any other seq it seeks to `(seq-1)*packet_size` (`CC/XMODEM.py:794-815`) |
| 7 | fw | if seq < total: B3 `seq+1`; else B4 `ok\r\n` and done (`:1288-1338`) |
| 8 | client | returns success on B4 (`CC/XMODEM.py:819-821`) |
| 9 | fw | for `.lz`: decompresses, emits 90 `#Info: decompart = N\r\n` every 11 blocks and at the end, then 90 `Info: upload success: <path without .lz>.\r\n` (`:1444-1464,1094-1116`). Community uses `decompart` to finish its progress bar (`CC/main.py:4254-4256,4281-4288`) |

Firmware timing (`Player.cpp:62-69,1381-1406`) V:
- Each poll waits 10 ms. A wrong frame type in a waiting state counts toward 50, then the request is re-sent.
- 500 empty polls (I: about 5 s or more) send B6 and reset the parser.
- More than 50 re-requests, or 29 s without a valid frame, sends B5 followed by a 90 error.

Client timing: Community and official wait up to 40 s per frame (`recv_packet(timeout*8)`), then send B5 (`CC/XMODEM.py:767,823-829`) V.

### Download (machine to client), started by B0 `download <path>\n`

| # | Who | Frame |
|---|---|---|
| 1 | client | pauses its RX loop, sends B0 (`CC/main.py:4985-4992`) |
| 2 | fw | busy: B5 + 90 `error: Machine is busy.\r\n` (`Player.cpp:1515-1528`). MD5 comes from the sidecar `/sd/gcodes/.md5/<name>`; when the sidecar is missing and the path contains `config.txt` it is computed fresh (`:312-314,1468-1482,1530-1539`). Opens `/sd/gcodes/.lz/<name>` first, else `<path>` (`:1541-1549`). Sends B1 md5 unprompted (`:1555`). For `/sd/config.txt` the sidecar is `.md5/nfig.txt` (`change_to_md5_path` takes `substr(npos + 7)`, `FW/libs/utils.cpp:231-234`); an upload of `config.txt` writes it (`Player.cpp:1149-1190`) and `config-set` never updates it, so B1 can then be stale. CFW 2.3.0c: the sidecar is used only if it holds 32 hex digits, otherwise every file is hashed in full before B1, with the serial receive interrupt off, so input is lost meanwhile (`cfw23/Player.cpp:2490-2528,2581,2609-2629,2651`); the `config.txt` sidecar is `.md5/config.txt` (I: from the 2.3.0c `change_to_md5_path`, not in the local source copy) |
| 3 | client | if its cached file MD5 equals the advertised 32-hex MD5: B5 (empty), done ("result 0"). Otherwise B2 empty (`CC/XMODEM.py:712-723`) |
| 4 | fw | B2 `total,bufsz`, where **bufsz = 8192 on TCP, 128 on serial** (`Player.cpp:1492,1509-1510,1574-1598`) |
| 5 | client | B3 `seq` (1, 2, ...) and after each B3 data the next seq (`CC/XMODEM.py:650-703`) |
| 6 | fw | B3 `seq`+data read at `(seq-1)*bufsz` (`:1601-1630`) |
| 7 | client | after seq == total: B4 empty, then returns (`CC/XMODEM.py:675-683`) |
| 8 | fw | B4 `ok\r\n`, 90 `Info: download success: <path>.\r\n` (`:1631-1634,1689`). After B5: 1 s delay, then 90 `Info: Download canceled by Controller!\r\n` (`:1636-1639,1675-1678`) |

Retry and timeouts:
- Client: a 5 s byte timeout sends B6. Firmware answers B6 by re-sending its last frame (`Player.cpp:1563-1567`).
- Client gives up after 50 errors with B5 (`CC/XMODEM.py:738-750`; called with retry=50, `CC/WIFIStream.py:250-256`).
- Firmware: 29 s silence, or 50 unexpected types, sends B5 (`:1641-1661`).
- The MD5 check is deferred when the payload starts with `00 00` (QuickLZ) (`CC/XMODEM.py:541-549`).

### .lz / QuickLZ (`ftype = lz`)
- `ftype` replies `ftype = lz\n` (`SimpleShell.cpp:80,1117-1120`).
- Community compresses non-`.bin` uploads (`CC/main.py:5534-5590`):
  - 4096-byte input blocks; each compressed block is written as `u32 BE size` + QuickLZ block.
  - The file ends with `u16 BE` = sum of all uncompressed bytes mod 65536.
  - The remote name gets a `.lz` suffix.
- The MD5 sent is of the uncompressed file (`CC/main.py:5706-5708`).
- Firmware decoder: `Player.cpp:1050-1125` (`BLOCK_HEADER_SIZE 4`, `FW/modules/utils/player/quicklz.h:62`).

### is_uploading effects (whole firmware, during any transfer) V
- `SerialConsole::on_idle` and `WifiProvider::on_idle` return immediately (`SerialConsole.cpp:335`, `WifiProvider.cpp:444`). No `?` answers, **no halt/hold/resume**, and no commands on either link.
- UDP discovery broadcast stops (`WifiProvider.cpp:387`).
- Transfer bytes are read by the transfer loop; A1 frames that arrive then are consumed as wrong types and lost (`SerialConsole.cpp:478-481`, `Player.cpp:1375-1378,1641-1644`).
- Uploads are refused unless the motion queue is idle.

### Byte-level example: TCP upload of `G0X0\n` to `/sd/gcodes/a.nc` (R)
```
C→M B0 86 68 00 1A B0 75 70 6C 6F 61 64 20 2F 73 64 2F 67 63 6F 64 65 73 2F 61 2E 6E 63 0A B6 24 55 AA
C→M B1 86 68 00 23 B1 "8e052ade6f27e84427db811030d52238" 5C B3 55 AA
M→C B2 86 68 00 07 B2 6F 6B 0D 0A 93 4C 55 AA
C→M B2 86 68 00 09 B2 00 00 00 01 20 00 FA 48 55 AA        (1 packet, size 8192)
M→C B3 86 68 00 07 B3 00 00 00 01 18 8C 55 AA              (request seq 1)
C→M B3 86 68 00 0C B3 00 00 00 01 47 30 58 30 0A 47 EC 55 AA
M→C B4 86 68 00 07 B4 6F 6B 0D 0A 5E C9 55 AA
M→C 90 86 68 00 2B 90 "Info: upload success: /sd/gcodes/a.nc.\r\n" 01 8A 55 AA
```
Other frames: client B5 = `86 68 00 03 B5 A2 2D 55 AA`; client B4 = `86 68 00 03 B4 B2 0C 55 AA`; client B2 request = `86 68 00 03 B2 D2 CA 55 AA`; serial-side machine B2 for one 128-byte packet = `86 68 00 09 B2 00 00 00 01 00 80 6D 26 55 AA`.

---

## 4. Commands and replies

None of these replies has an end marker. Clients match 90 text with regexes. Only the listing-style commands end with 84/85.

| Command (A2 unless noted) | Reply | Src |
|---|---|---|
| raw `echo echo\n` (unframed probe) | none on stock 1.0.8 (not a frame, discarded) | section 6 |
| `echo <x>` (framed) | 90 `echo: <x>\r\n` **to all streams** (broadcast) | `SimpleShell.cpp:644-654` V |
| `time` / `time <epoch>` | 90 `time = <n>\n` / nothing | `:762-770` V |
| `model` | 90 `model = CA1, <model>, <func>, <probe_addr>\n` | `:1122-1136` V |
| `version` | 90 `version = 1.0.8\n` | `:1327-1330` V |
| `ftype` | 90 `ftype = lz\n` | `:1117-1120` V |
| `diagnose` | 82 `{...}\n` | `:931-1075` V |
| `get wcs` | 90 per line: `[current WCS: G54]\n`, `[G54:x,y,z,a,b]\n` ..., `[G28:..]\n` | `:1607-1609,1462-1490` V |
| `ls -e -s <dir>` | 83 chunks of `name[/] size YYYYMMDDhhmmss\r\n` (spaces in names become `0x01`), then 84; or 85 on error | `:400-470` V |
| `md5sum <path> -e` | 90 `<hex> <path>\n` or `File not found: <path>\r\n`. I: the whole parameter string (including ` -e`) is used as the path, so stock firmware likely answers File not found | `:1762-1781` V |
| `rm`/`mv`/`mkdir ... -e` | 84 or 85 `ok\r\n` plus 90 text | `:482-537` V |
| `cat` | **unframed** raw bytes | `:563-632` V |
| `config-get`/`config-set` | 90 `<src>: <k> is set to <v>\r\n` / `... has been set to ...\r\n` (no `ok`) | `FW/modules/utils/configurator/Configurator.cpp:30-101` V |
| `play <f>` | 90 `Playing <f>\r\n`, 90 `  File size <n>\r\n`; job lines produce no `ok` unless `-v` | `Player.cpp:327-395` V |
| `abort`, `suspend`, `resume`, `goto`, `progress` | 90 text, e.g. `Suspending , waiting for queue to empty...\n`, `Playing file resumed\n` | `Player.cpp:412-560,868-990` V |
| G/M/T/S lines | 90 `ok\r\n` (or `ok <txt>\r\n`; errors followed by `Entering Alarm/Halt state\n`) | `FW/modules/communication/GcodeDispatch.cpp:395-432` V |
| `$J ...` | nothing on success; `error:...\n` on failure | `SimpleShell.cpp:354-357,1951-2015` V |
| `$X` | 90 `[Caution: Unlocked]\nok\n` only if halted | `:325-330` V |
| `$H`, `$G`, `$#` | include `ok\n` | `:314-353` V |
| unknown lowercase command | 90 `error:Unsupported command - <cmd>\n`; a line starting `ok` is ignored | `:396-402` V |

Unsolicited output. Text printed with `THEKERNEL->streams->printf` goes to serial and TCP together. Examples:
- Endstops/limits/homing alarms: `ALARM: Hard limit ..`, `ALARM: Homing fail` (`FW/modules/tools/endstops/Endstops.cpp:570-618,1148-1150`).
- ATC: `Done ATC`, `ERROR: ...` (`FW/modules/tools/atc/ATCHandler.cpp:1680-2756`).
- Overheat (`TemperatureControl.cpp:134-140,562-568`).
- `Aborted by halt`, `Suspended, resume to continue playing`, `Job restarted` (`Player.cpp:522,918,849`).

Replies to the stream that sent the trigger:
- halt via 0x18: `ALARM: Abort during cycle\r\n` (grbl mode) or `HALTED, M999 or $X to exit HALT state\r\n` (`SerialConsole.cpp:349-358`).
- `Done printing file\r\n` only for M-code-started jobs (`Player.cpp:192,750-755`).
- probe results `[PRB:x,y,z:s]\n` (`SimpleShell.cpp:1516`).

Tool change and job progress are mainly visible in 81 (`Tool` state, `T:`, `P:`). Since the gateway is the only serial stream, everything arrives on serial and the firmware cannot tell clients apart.

---

## 5. Discovery (UDP 3333)

- Firmware sends once per second from `on_second_tick` (skipped while uploading).
- Payload, ASCII with no newline: `<machine_name>,<ip>,<tcp_port>,<busy>`.
  - `machine_name` defaults to `CARVERA`; `tcp_port` defaults to 2222.
  - `busy` = `1` if any TCP client is connected, else `0`.
- It is sent to the AP-subnet broadcast address and, when STA is connected, to the STA-subnet broadcast address; destination port `udp_send_port` = 3333.
- Src: `WifiProvider.cpp:112-116,377-430` V. I: the source port is the UDP link's local port 4444 (`:1198`).

Clients:
- Both bind `0.0.0.0:3333` and read for 3 s with `recvfrom(128)`.
- They split on `,`, need more than 3 fields, and keep the **first** packet per machine name (dedupe by name).
- `busy = fields[3] == "1"` (`CC/WIFIStream.py:54-86`, `MK/WIFIStream.py:26-53`) V.
- Busy only adds a "(Busy)" label (`MK/makera.py:2505`, `CC/main.py:4135`).
- Community auto-reconnect instead tests busy with a 1 s TCP connect to `<ip>:2222`; a successful connect means "not busy" (`CC/WIFIStream.py:45-52`, `CC/main.py:4054`) V.

---

## 6. Client behaviour that matters

| Item | Community 2.2.0 | Official | Src |
|---|---|---|---|
| Protocol probe | after connect: drain RX, then 3x raw `echo echo\n`, sleep 0.1 s, `getc(10, 0.1 s)`. Exactly 10 bytes containing `echo` means legacy "smoothie" mode; otherwise "makera" | same 3x probe with `getc(10, 0.5 s)`, run in `updateStatus`. A non-`None` 10-byte read **without** `echo` counts as neither result, so the probe repeats | `CC/protocols/detector.py:11-59`; `MK/makera.py:3804-3830` V |
| Wire switch | a `86 68` in RX while in smoothie mode switches to makera | none | `CC/protocols/session.py:138-140` V |
| `?` poll | every 0.2 s (A1 `?`; during continuous jog `?` + A1 0x1A) | every 0.3 s, only after the probe finishes | `CC/Controller.py:35,1699-1712`; `MK/Controller.py:29,1018-1021,1244-1247` V |
| `diagnose` poll | 0.5 s while diagnose panel open | 0.5 s | `CC/Controller.py:36`; `MK/Controller.py:30` V |
| Polls paused | during transfers and ls/cat loads (`sendNUM`/`loadNUM`) | same | V |
| No-status timeout | 1.5 s shows "Waiting on Comms", **no disconnect**. 5 s grace after WiFi connect | **10 s**: closes and auto-reconnects up to 3 times | `CC/main.py:3771-3800,8481`; `MK/makera.py:272,2289-2305` V |
| Link loss | TCP keepalive / `TCP_USER_TIMEOUT` = 8 s; FIN; socket error | socket timeout 5 s | `CC/WIFIStream.py:15-19,131-166`; `MK/WIFIStream.py:17` V |
| TCP writes | `sendall` | `socket.send` (may write a partial 8 KB frame) | `CC/WIFIStream.py:237-239`; `MK/WIFIStream.py:148-149` V |
| Reconnect config | `reconnect_enabled=True`, wait 10 s, 3 attempts (user settable) | 3 auto attempts | `CC/Controller.py:110-113,1648-1652` V |
| Connect sequence | first Idle status: `model`, `version` (repeated after > 1 s until answered) → `download /sd/config.txt` → `time` (sync if \|diff\| > 10 s), `ftype`, one `diagnose`. Stock (no `c` in version) adds `get wcs` | first Idle: `download /sd/config.txt` → `time` 0.5 s, `model` 1.0 s, `version` 1.5 s, `ftype` 2.0 s | `CC/main.py:6100-6114,5058-5070,4213-4226`; `MK/makera.py:3832-3835,2994-3000` V |
| Config cache | sends local cached MD5; if the machine MD5 matches → B5 (keep cache) | MD5 of a `.tmp` that normally does not exist, so it downloads every time | `CC/main.py:4979-4992`; `MK/makera.py:2955-2958` V |

---

## Gateway implications

1. **Stay silent to a new client until it sends a valid frame.** The raw `echo echo\n` probe must get no reply. Any 10 bytes the client receives during the probe break it: a relayed 90 `echo: ...` makes Community pick smoothie mode, and other data stalls the official probe. Discard unframed client bytes.
2. Relay machine frames to clients **unchanged and unmerged** (official drops the last byte of every 90/81/82 frame). Resync the serial parser on `86 68`, because raw `cat` bytes and junk can appear.
3. **Serial pacing:** one frame in flight, small gaps, no bursts (16-byte FIFO, polled only at idle, no ack for drops). Answer `?` from cache. Send `?` to the machine at most about 5 Hz, and only when no transfer is running.
4. CRC: verify on client input, since clients verify. Always emit correct CRCs: the firmware ignores CRC on commands but checks it during transfers.
5. A2 text must be at most 510 bytes and fit the 255-byte ring buffer. Strip trailing CR/LF. Never send an empty line.
6. **During a machine-side transfer the machine is deaf** (no status, halt, hold or discovery). For halt or hold from any client mid-transfer: send B5 to the machine, wait for its B5 or error text plus the 1 s delay, then send the A1. Serve status from cache during the transfer, with the state frozen.
7. Uploads: accept 8192-byte client packets. Re-send to the machine with 128-byte packets (Community USB precedent; serial downloads also use 128). Keep the `.lz` name and the client's MD5 unchanged. Forward `#Info: decompart`, `Info: upload success` and errors to the uploading client only. Reject with B5 when the machine is not Idle.
8. Downloads: the machine sends 128-byte packets on serial; serve clients with 8192. When serving `config.txt` from cache, advertise its true MD5 and invalidate the cache on `config-set`/`config-restore` or an upload to `/sd/config.txt` (`config-default` writes only `config.default`).
9. Routing: send B-frames and 83/84/85 only to the client that started the operation. Send solicited 90 text to the requesting client. Send ALARM/ERROR/halt/ATC/`echo:` text to all clients. I: routing of any other unsolicited 90 frame is a design decision (see design.md).
10. Discovery: broadcast `<name>,<pi-ip>,2222,0` every 1 s to 3333. Use a name different from the machine's own WiFi name, because clients keep the first packet per name. Accept any number of TCP connections (Community treats a successful connect as "not busy").

### Lost frames when writing during a status reply (verified on hardware, 2026-11-17)

Captured with `socat -x -v` between the gateway and the FTDI port (gateway build 513d677, 5 ms pacing):

```
20:28:30.430694  host → machine  A1 ?                       (10 bytes)
20:28:30.435758  host → machine  A2 "get wcs\necho gw0"     (25 bytes, 5 ms later)
20:28:30.465093  machine → host  81 <Idle|MPos:...>         (216 bytes)
                 no output for the A2, ever
20:28:35.430072  host → machine  A1 ?
20:28:35.436301  host → machine  B0 "download /sd/config.txt\n"
20:28:35.464980  machine → host  81 <Idle|...>
                 no B1 for 30 s
```

The same `get wcs\necho gw0` and `version\necho gw1` payloads sent alone are answered in full, so the payload is fine and the second frame is lost. Mechanism: the firmware polls the UART only from its idle loop, one frame per pass (§1), and after reading `?` it transmits the 216-byte status reply (about 19 ms at 115200) before reading again; bytes that arrive meanwhile overflow the UART receive FIFO (I: 16 bytes on the LPC1768) and the frame is dropped silently. Rule for any host: after writing `?`, write nothing until its 81 reply has been received in full (or a short timeout passes); more generally, do not write while the machine is transmitting.

### Firmware behaviour observed on hardware (2026-11-17, through the gateway with a socat trace)

- During a `G4 S<n>` dwell the firmware runs no console lines: `model` sent 5 s into a 20 s dwell was answered when the dwell ended (inferred from source: the dwell loops on `ON_IDLE`, `Robot.cpp:539-556`, which receives frames into the console ring but runs none).
- While a job plays, status can read `Idle` with a `P:` field (e.g. `<Idle|...|P:0,75,1>` during a dwell): `Idle` only means an empty motion queue with the spindle off (`Kernel.cpp:229-253`). Community Controller treats `Idle` with `playedlines <= 0` as not playing (`main.py:6367`) and then tries to download `config.txt`, which the firmware refuses: the owner's original "Download config file error".
- `suspend` and `abort` sent while a job moves are taken up only between queued moves (the player's feed blocks while the motion queue is full and the idle loop runs no console lines); here `Suspending …` came about 2 s after the line. `suspend` prints first and then waits for the motion queue to empty (state `Wait`, here ~16 s) before `Pause`. `abort` prints nothing until every queued move has finished: it closes the file, sets state `Wait`, waits for the queue to drain, and only then prints `Aborted playing or paused file.` (`Player.cpp:504-556`, `Conveyor.cpp:130-149`); on 2026-11-20 the drain was estimated at about 12 s for a queue of 3 s moves (arithmetic from the trace), but a halt ended it after 11 s, so the text was not seen; a halt during the drain prints `Aborted by halt` instead. During the drain the firmware runs no console lines, so re-sent `abort` lines wait in the console ring. In `Wait` the status position is the last planned milestone, not the live one (`Kernel.cpp:325-330`). Source: `.superpowers/sdd/2026-11-17-carvera-gateway/hw-abort-report.md`.
- `0x18` written during motion: `Aborted by halt` / `ALARM: Abort during cycle` arrived 16 ms later (including the FTDI latency), state `Alarm` with `H:1`.
- The `Playing %s\r\n` text after `play` carries the absolute path (`Player.cpp:375`); the firmware prints nothing when not homed (`Player.cpp:345-347`).
