package store

import (
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"sync"

	"github.com/zeebo/blake3"
)

const streamBufSize = 32 * 1024

var copyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, streamBufSize)
		return &b
	},
}

// HashFile computes the hex-encoded BLAKE3 digest and byte size of a local file
// by streaming through a 32 KiB buffer without loading the file into RAM.
func HashFile(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, fmt.Errorf("open file for hashing %s: %w", path, err)
	}
	defer f.Close()

	bufPtr := copyBufPool.Get().(*[]byte)
	defer copyBufPool.Put(bufPtr)

	h := blake3.New()
	n, err := io.CopyBuffer(h, f, *bufPtr)
	if err != nil {
		return "", 0, fmt.Errorf("hash file %s: %w", path, err)
	}
	sum := h.Sum(nil)
	return hex.EncodeToString(sum), n, nil
}
