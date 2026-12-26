package pabal

import (
	"encoding/base64"
	"encoding/binary"
	"hash/fnv"
)

const (
	bloomMinBytes = 64
	bloomMaxBytes = 16 << 10 // 16 KiB cap per filter
	bloomHashes   = 7        // optimal for ~10 bits/key (~0.8% FP rate)
)

// bloomFilter is a compact, immutable-after-build bitset using double hashing
// (Kirsch-Mitzenmacher) over FNV-1a 128-bit digests.
type bloomFilter struct {
	bits []byte
}

func newBloomFilter(expectedKeys int) *bloomFilter {
	numBytes := (expectedKeys * 10) / 8
	if numBytes < bloomMinBytes {
		numBytes = bloomMinBytes
	}
	if numBytes > bloomMaxBytes {
		numBytes = bloomMaxBytes
	}
	return &bloomFilter{bits: make([]byte, numBytes)}
}

func (b *bloomFilter) Add(key string) {
	if b == nil || len(b.bits) == 0 || key == "" {
		return
	}
	h1, h2 := bloomHash128(key)
	m := uint64(len(b.bits)) * 8
	for i := uint64(0); i < bloomHashes; i++ {
		pos := (h1 + i*h2) % m
		b.bits[pos>>3] |= 1 << (pos & 7)
	}
}

func (b *bloomFilter) MayContain(key string) bool {
	if b == nil || len(b.bits) == 0 || key == "" {
		return true // fail open when no filter is present
	}
	h1, h2 := bloomHash128(key)
	m := uint64(len(b.bits)) * 8
	for i := uint64(0); i < bloomHashes; i++ {
		pos := (h1 + i*h2) % m
		if (b.bits[pos>>3] & (1 << (pos & 7))) == 0 {
			return false
		}
	}
	return true
}

func (b *bloomFilter) EncodeBase64() string {
	if b == nil || len(b.bits) == 0 {
		return ""
	}
	return base64.RawStdEncoding.EncodeToString(b.bits)
}

func decodeBloomBase64(raw string) *bloomFilter {
	if raw == "" {
		return nil
	}
	data, err := base64.RawStdEncoding.DecodeString(raw)
	if err != nil || len(data) == 0 {
		return nil
	}
	return &bloomFilter{bits: data}
}

func bloomHash128(key string) (uint64, uint64) {
	h := fnv.New128a()
	_, _ = h.Write([]byte(key))
	var sum [16]byte
	h.Sum(sum[:0])
	h1 := binary.LittleEndian.Uint64(sum[0:8])
	h2 := binary.LittleEndian.Uint64(sum[8:16])
	if h2 == 0 {
		h2 = 0x9e3779b97f4a7c15
	}
	return h1, h2
}

func bloomMessageKey(messageID string) string { return "m:" + messageID }
func bloomAssetKey(assetID string) string     { return "a:" + assetID }

func addEventToBloom(bf *bloomFilter, ev ChatEvent) {
	if bf == nil {
		return
	}
	if ev.MessageID != "" {
		bf.Add(bloomMessageKey(ev.MessageID))
	}
	if ev.Kind == KindAttach && ev.PayloadJSON != "" {
		var p AttachPayload
		if unmarshalJSONFast([]byte(ev.PayloadJSON), &p) == nil && p.AssetID != "" {
			bf.Add(bloomAssetKey(p.AssetID))
		}
	}
}
