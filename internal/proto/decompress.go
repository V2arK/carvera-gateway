package proto

import (
	"bytes"
	"slices"
	"strings"
)

// The firmware decompresses an upload whose path contains ".lz" right after
// its B4 (stock 1.0.9 Player.cpp:1443-1455,1050-1124;
// 22/modules/utils/player/Player.cpp:1497-1595,2044-2065) and prints these
// texts while it does.
const (
	// DecompressProgressPrefix starts the progress text printed every 11
	// blocks and once at the end.
	DecompressProgressPrefix = "#Info: decompart"
	// UploadSuccessPrefix starts the text that ends every successful upload,
	// decompressed or not.
	UploadSuccessPrefix = "Info: upload success: "
	// DecompressFailedText ends a failed decompression, 1 s after its error
	// text.
	DecompressFailedText = "error: error in decompressing file!"
	lzMarker             = ".lz"
	uploadOp             = "upload"
)

// decompressErrorPrefixes start the error texts decompress prints before the
// upload error path (stock Player.cpp:1059,1065,1075,1082,1106;
// 22/.../Player.cpp:1507,1517,1529,1538,1567). `decompress!` is the
// unchanged default; Community Firmware prints the bad-block texts only in
// Smoothie mode and otherwise reprints the last progress text.
var decompressErrorPrefixes = []string{
	"decompress!",
	"Error: failed to create file [",
	"Error: decompress file error,",
	"Error: decompress file sum check error.",
}

// IsDecompressProgress reports a decompress progress text.
func IsDecompressProgress(payload []byte) bool {
	return bytes.HasPrefix(payload, []byte(DecompressProgressPrefix))
}

// IsDecompressError reports an error text decompress prints before the
// failure text that ends it.
func IsDecompressError(payload []byte) bool {
	return slices.ContainsFunc(decompressErrorPrefixes, func(p string) bool { return bytes.HasPrefix(payload, []byte(p)) })
}

// IsDecompressEnd reports one of the two texts that end a decompression: the
// upload success text or the failure text.
func IsDecompressEnd(payload []byte) bool {
	return bytes.HasPrefix(payload, []byte(UploadSuccessPrefix)) || bytes.HasPrefix(payload, []byte(DecompressFailedText))
}

// IsDecompressText reports any text a decompression prints.
func IsDecompressText(payload []byte) bool {
	return IsDecompressProgress(payload) || IsDecompressError(payload) || IsDecompressEnd(payload)
}

// StartsDecompression reports an upload B0 whose raw path contains ".lz"
// anywhere, as the firmware's filename.find(".lz") does.
func StartsDecompression(b0 []byte) bool {
	op, path, ok := ParseB0(b0)
	return ok && op == uploadOp && strings.Contains(path, lzMarker)
}
