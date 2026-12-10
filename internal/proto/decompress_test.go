package proto

import "testing"

func TestDecompressTexts(t *testing.T) {
	cases := []struct {
		text                string
		isProgress, isError bool
		isEnd, isAny        bool
	}{
		{"#Info: decompart = 11\r\n", true, false, false, true},
		{"decompress!", false, true, false, true},
		{"Error: failed to create file [/sd/gcodes/a.nc]!\r\n", false, true, false, true},
		{"Error: decompress file error,bad block num.", false, true, false, true},
		{"Error: decompress file error,bad decompress size.", false, true, false, true},
		{"Error: decompress file sum check error.", false, true, false, true},
		{"Info: upload success: /sd/gcodes/a.nc.\r\n", false, false, true, true},
		{"error: error in decompressing file!\r\n", false, false, true, true},
		{"Error: failed to open file [/sd/a.nc]!\r\n", false, false, false, false},
		{"Info: download success: /sd/a.nc.\r\n", false, false, false, false},
		{"ok\r\n", false, false, false, false},
	}
	for _, c := range cases {
		p := []byte(c.text)
		if got := IsDecompressProgress(p); got != c.isProgress {
			t.Errorf("IsDecompressProgress(%q) = %v", c.text, got)
		}
		if got := IsDecompressError(p); got != c.isError {
			t.Errorf("IsDecompressError(%q) = %v", c.text, got)
		}
		if got := IsDecompressEnd(p); got != c.isEnd {
			t.Errorf("IsDecompressEnd(%q) = %v", c.text, got)
		}
		if got := IsDecompressText(p); got != c.isAny {
			t.Errorf("IsDecompressText(%q) = %v", c.text, got)
		}
	}
}

func TestStartsDecompression(t *testing.T) {
	cases := []struct {
		payload string
		want    bool
	}{
		{"upload /sd/gcodes/a.nc.lz\n", true},
		{"upload /sd/gcodes/a.nc.lz", true},
		// The firmware looks for ".lz" anywhere in the path.
		{"upload /sd/gcodes/a.lz.nc\n", true},
		{"upload /sd/gcodes/a.nc\n", false},
		{"download /sd/gcodes/a.nc.lz\n", false},
		{"upload\n", false},
	}
	for _, c := range cases {
		if got := StartsDecompression([]byte(c.payload)); got != c.want {
			t.Errorf("StartsDecompression(%q) = %v, want %v", c.payload, got, c.want)
		}
	}
}
