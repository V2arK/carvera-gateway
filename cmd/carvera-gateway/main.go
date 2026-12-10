// Command carvera-gateway owns a Carvera's USB serial link and lets several
// controller apps share it over TCP.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.bug.st/serial"

	"github.com/V2arK/carvera-gateway/internal/gateway"
	"github.com/V2arK/carvera-gateway/internal/machine"
)

const (
	defaultSerial = "/dev/serial/by-id/usb-FTDI_FT232R_USB_UART_A50285BI-if00-port0"
	defaultBaud   = 115200
	defaultListen = ":2222"
	defaultName   = "Carvera Air (Pi)"
	defaultLevel  = "info"
	// defaultStateDir is the unit's StateDirectory.
	defaultStateDir = "/var/lib/carvera-gateway"
	// exitUsage is the conventional exit status for bad command-line input.
	exitUsage = 2
)

type options struct {
	serial   string
	baud     int
	listen   string
	name     string
	pace     time.Duration
	level    slog.Level
	stateDir string
	trace    string
	// syncClients pushes switch changes to every app.
	syncClients bool
	// stockHaltExtOff turns the external output off after a stock halt.
	stockHaltExtOff bool
}

func main() {
	opts, err := parseFlags(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		// The flag package has already printed the usage.
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(exitUsage)
	}
	// journald captures stderr and adds its own timestamps.
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: opts.level}))
	if err := run(opts, log); err != nil {
		log.Error("gateway failed", "err", err)
		os.Exit(1)
	}
	log.Info("gateway stopped")
}

func parseFlags(args []string) (options, error) {
	fs := flag.NewFlagSet("carvera-gateway", flag.ContinueOnError)
	var opts options
	var level string
	fs.StringVar(&opts.serial, "serial", defaultSerial, "machine serial port")
	fs.IntVar(&opts.baud, "baud", defaultBaud, "serial baud rate")
	fs.StringVar(&opts.listen, "listen", defaultListen, "TCP address for controller apps")
	fs.StringVar(&opts.name, "name", defaultName, "machine name advertised on UDP 3333")
	fs.DurationVar(&opts.pace, "pace", machine.DefaultConfig().Pace, "gap after every frame written to the machine")
	fs.StringVar(&level, "log-level", defaultLevel, "log level: debug, info, warn or error")
	fs.StringVar(&opts.stateDir, "state-dir", defaultStateDir, "directory for the config.txt fallback copy and copies of uploaded files")
	fs.StringVar(&opts.trace, "trace", "", "append every serial frame to this file (empty: off)")
	fs.BoolVar(&opts.syncClients, "sync-clients", false, "read switch state on changes and push it to every app; announce the playing file to the other apps")
	fs.BoolVar(&opts.stockHaltExtOff, "stock-halt-ext-off", false, "on stock firmware, turn the external output (EXT) off after a halt, which leaves it running; unverified on hardware")
	if err := fs.Parse(args); err != nil {
		return opts, err
	}
	if opts.baud <= 0 {
		return opts, fmt.Errorf("-baud must be positive, got %d", opts.baud)
	}
	if opts.pace <= 0 {
		return opts, fmt.Errorf("-pace must be positive, got %v", opts.pace)
	}
	switch level {
	case "debug":
		opts.level = slog.LevelDebug
	case "info":
		opts.level = slog.LevelInfo
	case "warn":
		opts.level = slog.LevelWarn
	case "error":
		opts.level = slog.LevelError
	default:
		return opts, fmt.Errorf("-log-level must be debug, info, warn or error, got %q", level)
	}
	return opts, nil
}

func run(opts options, log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ln, err := net.Listen("tcp", opts.listen)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", opts.listen, err)
	}
	// The bound port is what apps must dial, also when -listen names a
	// service or port 0.
	port := ln.Addr().(*net.TCPAddr).Port

	cfg := machine.DefaultConfig()
	cfg.Pace = opts.pace
	cfg.SyncClients = opts.syncClients
	cfg.StockHaltExtOff = opts.stockHaltExtOff
	// serial.Open keeps the library defaults of 8N1 with DTR and RTS
	// asserted, which is what pyserial and the stock controllers use.
	open := func() (io.ReadWriteCloser, error) {
		port, err := serial.Open(opts.serial, &serial.Mode{BaudRate: opts.baud})
		if err != nil {
			// The library's errors omit the path.
			return nil, fmt.Errorf("open %s: %w", opts.serial, err)
		}
		return port, nil
	}
	log.Info("gateway starting", "serial", opts.serial, "baud", opts.baud, "listen", ln.Addr().String(), "name", opts.name, "pace", opts.pace, "state_dir", opts.stateDir, "trace", opts.trace, "sync_clients", opts.syncClients, "stock_halt_ext_off", opts.stockHaltExtOff)
	return gateway.Run(ctx, gateway.Config{Name: opts.name, Port: port, Advertise: true, StateDir: opts.stateDir, TracePath: opts.trace, Link: cfg}, open, ln, log)
}
