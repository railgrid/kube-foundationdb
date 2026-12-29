package fdb

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/sirupsen/logrus"
)

const traceDir = "/tmp"

// newestTrace returns the most recently modified FDB client trace file.
func newestTrace() (string, error) {
	files, _ := filepath.Glob(filepath.Join(traceDir, "trace*.json"))
	newest := ""
	var newestTime time.Time
	for _, file := range files {
		// a trace file can be rotated away between the glob and the stat
		info, err := os.Stat(file)
		if err != nil {
			continue
		}
		if newest == "" || info.ModTime().After(newestTime) {
			newest, newestTime = file, info.ModTime()
		}
	}
	if newest == "" {
		return "", fmt.Errorf("no trace files found in %s", traceDir)
	}
	return newest, nil
}

// logTraceLines logs the complete lines of file from offset on and returns
// the offset to continue from.
func logTraceLines(file string, offset int64) int64 {
	f, err := os.Open(file)
	if err != nil {
		return offset
	}
	defer f.Close()

	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return offset
	}
	r := bufio.NewReader(f)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			// a partial last line is read again once it is complete
			return offset
		}
		offset += int64(len(line))
		logrus.Trace(strings.TrimRight(line, "\n"))
	}
}

// logFDBTraces turns on the FDB client trace when debug logging is enabled
// and copies it to the log.
func logFDBTraces() error {
	if logrus.IsLevelEnabled(logrus.DebugLevel) {
		if err := fdb.Options().SetTraceEnable(traceDir); err != nil {
			return err
		}
		if err := fdb.Options().SetTraceFormat("json"); err != nil {
			return err
		}
		go func() {
			file := ""
			offset := int64(0)
			for {
				if newest, err := newestTrace(); err == nil {
					if newest != file {
						file, offset = newest, 0
					}
					offset = logTraceLines(file, offset)
				}
				time.Sleep(time.Second)
			}
		}()
	}
	return nil
}
