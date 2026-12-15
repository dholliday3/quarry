package parse

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime/debug"
	"strconv"
	"strings"
	"time"
)

// PDF parsing can run in a child process: a crafted PDF can make the parser
// allocate far more than its size, and a child with a memory and time limit
// fails alone instead of taking its parent down. MinPDFMemory is the
// smallest memory limit the child reliably parses a small PDF under: the
// runtime and the parser need some memory before the first byte is read.
const (
	DefaultPDFMemory  = 1 << 30
	DefaultPDFTimeout = 60 * time.Second
	MinPDFMemory      = 64 << 20
)

// pdfRuntimeOverhead is the writable memory the child may map beyond its
// heap limit, for the Go runtime itself.
const pdfRuntimeOverhead = 256<<20 + raceOverhead

// The child's limits, which SetPDFLimits changes before IsolatePDF.
var (
	pdfMemoryLimit = DefaultPDFMemory
	pdfTimeout     = DefaultPDFTimeout
)

// SetPDFLimits sets the PDF child's memory and time limits (the
// parse.pdf_* settings). Call it before IsolatePDF.
func SetPDFLimits(memory int, timeout time.Duration) {
	pdfMemoryLimit, pdfTimeout = memory, timeout
}

// childLimits passes the child its memory limit, MaxFileBytes and
// MaxTextBytes, which it cannot read from settings it never loads:
// "memory,maxFile,maxText".
const childLimits = "PDF_CHILD_LIMITS"

// IsolatePDF makes PDF run this program again as a child, with args, for
// each file. The program must answer those args by calling PDFChild.
func IsolatePDF(args ...string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	timeout, limits := pdfTimeout, fmt.Sprintf("%s=%d,%d,%d", childLimits, pdfMemoryLimit, MaxFileBytes, MaxTextBytes)
	PDF = func(b []byte) (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		cmd := exec.CommandContext(ctx, self, args...)
		// Parsing is one goroutine's work; fewer threads means fewer
		// thread stacks counted against the child's memory.
		cmd.Env = []string{"PATH=/usr/bin:/bin", "GOMAXPROCS=2", limits}
		cmd.Stdin = bytes.NewReader(b)
		var out, stderr bytes.Buffer
		cmd.Stdout = &limitedWriter{w: &out, n: MaxTextBytes + 1}
		cmd.Stderr = &limitedWriter{w: &stderr, n: 4096}
		if err := cmd.Run(); err != nil {
			if ctx.Err() != nil {
				return "", errors.New("the parser took too long on this file")
			}
			return "", errors.New("the parser could not read this file within its memory limit")
		}
		return out.String(), nil
	}
	return nil
}

// PDFChild is the child's work: it reads a PDF on stdin, under a memory
// limit, and writes its text to stdout.
func PDFChild() error {
	maxFile, err := childSetup()
	if err != nil {
		return err
	}
	b, err := io.ReadAll(io.LimitReader(os.Stdin, int64(maxFile)+1))
	if err != nil {
		return err
	}
	if len(b) > maxFile {
		return ErrTooLarge
	}
	text, err := PDFInProcess(b)
	if err != nil {
		return err
	}
	_, err = fmt.Fprint(os.Stdout, text)
	return err
}

// childSetup applies the limits the parent passed, and returns the
// largest file the child may read.
func childSetup() (int, error) {
	memory, maxFile, maxText := DefaultPDFMemory, DefaultMaxFileBytes, DefaultMaxTextBytes
	if v := os.Getenv(childLimits); v != "" {
		parts := strings.Split(v, ",")
		var nums []int
		for _, p := range parts {
			n, err := strconv.Atoi(p)
			if err != nil || n <= 0 {
				nums = nil
				break
			}
			nums = append(nums, n)
		}
		if len(nums) != 3 {
			return 0, fmt.Errorf("bad %s %q", childLimits, v)
		}
		memory, maxFile, maxText = nums[0], nums[1], nums[2]
	}
	SetLimits(maxFile, maxText)
	// The Go heap is held to the limit: the collector works harder as the
	// heap nears it. That alone is not a cap, so the process's writable
	// memory is capped too, with room above the heap for what the runtime
	// maps before and beside it (its heap index alone is 32 MiB on 64-bit
	// systems, and each thread has a stack).
	debug.SetMemoryLimit(int64(memory))
	limitMemory(uint64(memory) + pdfRuntimeOverhead)
	return maxFile, nil
}

// limitedWriter keeps the first n bytes written to it and drops the rest.
// It reports every write as whole: a short count is an error to the copy
// feeding it, which would fail a child whose text merely ran long.
type limitedWriter struct {
	w io.Writer
	n int
}

func (l *limitedWriter) Write(p []byte) (int, error) {
	keep := p
	if len(keep) > l.n {
		keep = keep[:l.n]
	}
	l.n -= len(keep)
	l.w.Write(keep)
	return len(p), nil
}
