# Hardware testing

These are the checks to run on a real machine before enabling the service, and again
after a firmware change. Run them with the spindle off, no tool and nothing under the
spindle, and keep the machine's stop button within reach.

## Basic gate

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

## Stock 1.0.8 gate (before flashing)

Run this before flashing Community Firmware. Deploy this build with the
serial trace on (`sudo systemctl edit carvera-gateway`, then an empty `ExecStart=` line
and `ExecStart=/usr/local/bin/carvera-gateway -trace /var/lib/carvera-gateway/serial.trace`)
and prepare the machine as in "Safe test job" above; "a job" below is that test job.

1. Start the gateway: the journal shows `machine firmware kind=stock` within 1 s. If it
   never appears, the machine's status frames fail the gateway's CRC check; stop and
   report it.
2. Repeat items 3 and 4 of the basic gate.
3. Start a job and, during the square, once the status shows it playing, press abort
   once: the trace shows one `abort` frame, the journal shows `abort accepted`, and no
   `priority line not confirmed` warning follows. The machine shows `Wait` for about
   30 s while it runs out the queued moves (the rest of the square, the slow move and
   some short moves), then leaves `Wait`; halt to end it sooner.
4. Start a job again and, during the square, once the status shows it playing, press
   abort five times quickly: the trace shows one `abort` frame. Expect the same 30 s
   `Wait` as in step 3, or halt.
5. Extractor after a halt (`-stock-halt-ext-off`; tested against the fake firmware only,
   `TestStockHaltExtOff*`). With the flag off, an extractor on EXT, and EXT switched on
   from the app, press halt: record whether the extractor keeps running (the firmware
   source says it does). `$X`, then switch EXT off. Restart the gateway with
   `-stock-halt-ext-off` added to `ExecStart`, switch EXT on and press halt: the trace
   shows one `gateway` frame `switch extendout off` followed by the machine's
   `switch extendout set to: off`, no app shows that text, and the extractor stops. Press
   halt again before `$X`: no second `switch extendout off`. Then `$X`. If the extractor
   kept running with the flag on, or the line is missing, report it with the trace.
6. Before flashing, download `config.txt` and check it has `protocol makera` or no
   `protocol` line: with `protocol smoothie` the machine would send no framed status at
   all after the flash.

## Community Firmware 2.2.0c gate

Run with the serial trace on (as above) and prepare the machine as in "Safe test job";
"a job" below is that test job, started from a controller. Record the results (pass or
fail, and every measured time).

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
   until that move ends, up to about 19 s, as stated under "Firmware" in the README; a latency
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
17. Switch state during a job is covered by the fake firmware only
    (`TestStockDiagRefreshPausedWhileJobPlays`, `TestStockDiagRequestReadsWhileJobPlays`,
    `TestStockDiagExpiryWhileJobPlaysNotReissued`,
    `TestDiagJoinDuringJobGetsCachedFrameWithoutRead`). With `-sync-clients`, the gateway
    writes no `diagnose` of its own while a stock job plays, only those that a client's
    request causes; this applies to stock only. If you run a job with the flag on, record
    in the trace whether any `gateway` `diagnose` was written between the job's first and
    last `P:` status.
