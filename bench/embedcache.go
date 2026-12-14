package bench

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/dholliday3/quarry/embed"
)

// CachedEmbedder keeps every vector it is given in a file, so a rerun on the
// same dataset (or the other backend in CI) embeds nothing twice. Embedding
// BEIR's larger datasets on CPU takes far longer than indexing them.
type CachedEmbedder struct {
	Inner embed.Embedder

	mu   sync.Mutex
	vecs map[[32]byte][]float32
	f    *os.File
	w    *bufio.Writer
}

// OpenEmbedCache loads or creates dir/<model>.vec.
func OpenEmbedCache(inner embed.Embedder, dir string) (*CachedEmbedder, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	name := strings.NewReplacer("/", "_", ":", "_", " ", "_").Replace(inner.Model()) + ".vec"
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	c := &CachedEmbedder{Inner: inner, vecs: map[[32]byte][]float32{}, f: f}
	if err := c.load(); err != nil {
		f.Close()
		return nil, fmt.Errorf("embedding cache %s: %w", f.Name(), err)
	}
	c.w = bufio.NewWriterSize(f, 1<<20)
	return c, nil
}

// load reads records: 32-byte key, uint32 dims, dims float32s. A torn last
// record (an interrupted run) is cut off.
func (c *CachedEmbedder) load() error {
	r := bufio.NewReaderSize(c.f, 1<<20)
	var good int64
	for {
		var key [32]byte
		var dims uint32
		if _, err := io.ReadFull(r, key[:]); err != nil {
			break
		}
		if err := binary.Read(r, binary.LittleEndian, &dims); err != nil || dims > 1<<16 {
			break
		}
		v := make([]float32, dims)
		buf := make([]byte, 4*dims)
		if _, err := io.ReadFull(r, buf); err != nil {
			break
		}
		for i := range v {
			v[i] = math.Float32frombits(binary.LittleEndian.Uint32(buf[4*i:]))
		}
		c.vecs[key] = v
		good += 36 + 4*int64(dims)
	}
	if err := c.f.Truncate(good); err != nil {
		return err
	}
	_, err := c.f.Seek(good, io.SeekStart)
	return err
}

func (c *CachedEmbedder) key(kind, text string) [32]byte {
	return sha256.Sum256([]byte(c.Inner.Model() + "\x00" + kind + "\x00" + text))
}

func (c *CachedEmbedder) put(k [32]byte, v []float32) error {
	c.vecs[k] = v
	if _, err := c.w.Write(k[:]); err != nil {
		return err
	}
	buf := make([]byte, 4+4*len(v))
	binary.LittleEndian.PutUint32(buf, uint32(len(v)))
	for i, x := range v {
		binary.LittleEndian.PutUint32(buf[4+4*i:], math.Float32bits(x))
	}
	_, err := c.w.Write(buf)
	return err
}

func (c *CachedEmbedder) Model() string { return c.Inner.Model() }

func (c *CachedEmbedder) EmbedPassages(ctx context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	var missing []string
	var at []int
	c.mu.Lock()
	for i, t := range texts {
		if v, ok := c.vecs[c.key("p", t)]; ok {
			out[i] = v
		} else {
			missing = append(missing, t)
			at = append(at, i)
		}
	}
	c.mu.Unlock()
	if len(missing) == 0 {
		return out, nil
	}
	vs, err := c.Inner.EmbedPassages(ctx, missing)
	if err != nil {
		return nil, err
	}
	if len(vs) != len(missing) {
		return nil, errors.New("embedder returned the wrong number of vectors")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for j, v := range vs {
		out[at[j]] = v
		if err := c.put(c.key("p", missing[j]), v); err != nil {
			return nil, err
		}
	}
	// Flush every batch, so vectors survive a run that is stopped or killed.
	if err := c.w.Flush(); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *CachedEmbedder) EmbedQuery(ctx context.Context, text string) ([]float32, error) {
	k := c.key("q", text)
	c.mu.Lock()
	v, ok := c.vecs[k]
	c.mu.Unlock()
	if ok {
		return v, nil
	}
	v, err := c.Inner.EmbedQuery(ctx, text)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return v, c.put(k, v)
}

// Close flushes new vectors to the file.
func (c *CachedEmbedder) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.w.Flush(); err != nil {
		return err
	}
	return c.f.Close()
}
