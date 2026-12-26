package pabal

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	defaultSegmentBlockEvents = 64
	segmentHeaderMagic        = "PABALSEG"
	segmentTrailerMagic       = "PABALEND"
	segmentTrailerSize        = 4 + len(segmentTrailerMagic) // uint32 footerLen + magic
	segmentTailProbeBytes     = 8 << 10                      // 8 KiB tail probe covers typical footers in 1 Range GET
	maxSegmentFooterBytes     = 4 << 20                      // 4 MiB safety bound
)

type segmentBlockIndex struct {
	SeqStart int64  `json:"s"`
	SeqEnd   int64  `json:"e"`
	Offset   int64  `json:"o"`
	Length   int64  `json:"l"`
	BloomB64 string `json:"bf,omitempty"`
}

type segmentFooter struct {
	Version  int                 `json:"v"`
	Blocks   []segmentBlockIndex `json:"blocks"`
	BloomB64 string              `json:"bf,omitempty"`
}

func isIndexedSegment(data []byte) bool {
	return len(data) >= len(segmentHeaderMagic)+segmentTrailerSize &&
		string(data[:len(segmentHeaderMagic)]) == segmentHeaderMagic &&
		string(data[len(data)-len(segmentTrailerMagic):]) == segmentTrailerMagic
}

// encodeIndexedSegment packs events into independently zstd-compressed blocks
// with a trailing JSON index and per-block + segment-level Bloom filters.
// Returns the encoded container bytes and the segment-level base64 Bloom filter.
func encodeIndexedSegment(evts []ChatEvent, blockEvents int) ([]byte, string, error) {
	if blockEvents <= 0 {
		blockEvents = defaultSegmentBlockEvents
	}
	out := getBuf()
	defer putBuf(out)

	out.WriteString(segmentHeaderMagic)
	segBloom := newBloomFilter(len(evts) * 2)
	blocks := make([]segmentBlockIndex, 0, (len(evts)+blockEvents-1)/blockEvents)

	blockBuf := getBuf()
	defer putBuf(blockBuf)

	for start := 0; start < len(evts); start += blockEvents {
		end := start + blockEvents
		if end > len(evts) {
			end = len(evts)
		}
		blockBuf.Reset()
		blkBloom := newBloomFilter((end - start) * 2)
		for _, ev := range evts[start:end] {
			line, err := marshalJSONFast(ev)
			if err != nil {
				return nil, "", err
			}
			blockBuf.Write(line)
			blockBuf.WriteByte('\n')
			addEventToBloom(blkBloom, ev)
			addEventToBloom(segBloom, ev)
		}
		compressed := compressZstdArchive(blockBuf.Bytes())
		offset := int64(out.Len())
		out.Write(compressed)
		blocks = append(blocks, segmentBlockIndex{
			SeqStart: evts[start].Seq,
			SeqEnd:   evts[end-1].Seq,
			Offset:   offset,
			Length:   int64(len(compressed)),
			BloomB64: blkBloom.EncodeBase64(),
		})
	}

	segBloomB64 := segBloom.EncodeBase64()
	footerBytes, err := marshalJSONFast(segmentFooter{
		Version:  1,
		Blocks:   blocks,
		BloomB64: segBloomB64,
	})
	if err != nil {
		return nil, "", err
	}
	compressedFooter := compressZstdFast(footerBytes)
	if len(compressedFooter) > maxSegmentFooterBytes {
		return nil, "", fmt.Errorf("encoded segment footer exceeds %d bytes", maxSegmentFooterBytes)
	}
	out.Write(compressedFooter)

	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(compressedFooter)))
	out.Write(lenBuf[:])
	out.WriteString(segmentTrailerMagic)

	res := make([]byte, out.Len())
	copy(res, out.Bytes())
	return res, segBloomB64, nil
}

func parseFooterPayload(data []byte) (segmentFooter, error) {
	if isZstd(data) {
		dec, err := decompressZstd(data)
		if err != nil {
			return segmentFooter{}, fmt.Errorf("decompress segment footer: %w", err)
		}
		data = dec
	}
	var f segmentFooter
	if err := unmarshalJSONFast(data, &f); err != nil {
		return segmentFooter{}, fmt.Errorf("decode segment footer: %w", err)
	}
	if f.Version != 1 {
		return segmentFooter{}, fmt.Errorf("unsupported segment footer version %d", f.Version)
	}
	return f, nil
}

func validateSegmentBlocks(blocks []segmentBlockIndex, dataEnd int64) error {
	minOff := int64(len(segmentHeaderMagic))
	for _, blk := range blocks {
		if blk.Offset < minOff || blk.Length <= 0 || blk.Offset > dataEnd || blk.Length > dataEnd-blk.Offset {
			return errors.New("invalid indexed segment block range")
		}
	}
	return nil
}

// parseIndexedSegmentEvents decodes all blocks of an in-memory PABALSEG container.
func parseIndexedSegmentEvents(data []byte) ([]ChatEvent, error) {
	if !isIndexedSegment(data) {
		return nil, errors.New("not an indexed segment")
	}
	footerLenOff := len(data) - segmentTrailerSize
	footerLen := int(binary.BigEndian.Uint32(data[footerLenOff : footerLenOff+4]))
	if footerLen <= 0 || footerLen > maxSegmentFooterBytes || footerLen > footerLenOff-len(segmentHeaderMagic) {
		return nil, errors.New("invalid indexed segment footer length")
	}
	dataEnd := int64(footerLenOff - footerLen)
	footer, err := parseFooterPayload(data[dataEnd:footerLenOff])
	if err != nil {
		return nil, err
	}
	if err := validateSegmentBlocks(footer.Blocks, dataEnd); err != nil {
		return nil, err
	}
	var all []ChatEvent
	for _, blk := range footer.Blocks {
		evts, err := parseNDJSONEventsRaw(data[blk.Offset : blk.Offset+blk.Length])
		if err != nil {
			return nil, err
		}
		all = append(all, evts...)
	}
	return all, nil
}

// fetchSegmentFooterRange reads only the tail of a BlobStore object via ContentRange
// to decode its PABALSEG footer. Returns (footer, true, nil) for indexed segments,
// or (zero, false, nil) for legacy plain/.ndjson.zst segments.
func fetchSegmentFooterRange(ctx context.Context, workspaceID, assetID string, blobs BlobStore) (segmentFooter, bool, error) {
	if blobs == nil {
		return segmentFooter{}, false, errors.New("blob store unavailable")
	}
	meta, err := blobs.Get(ctx, workspaceID, assetID)
	if err != nil {
		return segmentFooter{}, false, err
	}
	if meta.Size < int64(len(segmentHeaderMagic)+segmentTrailerSize) {
		return segmentFooter{}, false, nil
	}
	probeLen := int64(segmentTailProbeBytes)
	if probeLen > meta.Size {
		probeLen = meta.Size
	}
	probeOff := meta.Size - probeLen
	_, rc, err := blobs.ContentRange(ctx, workspaceID, assetID, probeOff, probeLen)
	if err != nil {
		return segmentFooter{}, false, err
	}
	tail, readErr := io.ReadAll(io.LimitReader(rc, probeLen+1))
	_ = rc.Close()
	if readErr != nil {
		return segmentFooter{}, false, readErr
	}
	if len(tail) < segmentTrailerSize || string(tail[len(tail)-len(segmentTrailerMagic):]) != segmentTrailerMagic {
		return segmentFooter{}, false, nil
	}
	footerLenOff := len(tail) - segmentTrailerSize
	footerLen := int64(binary.BigEndian.Uint32(tail[footerLenOff : footerLenOff+4]))
	if footerLen <= 0 || footerLen > maxSegmentFooterBytes || footerLen > meta.Size-int64(len(segmentHeaderMagic)+segmentTrailerSize) {
		return segmentFooter{}, false, errors.New("invalid segment footer length")
	}
	dataEnd := meta.Size - int64(segmentTrailerSize) - footerLen
	var footerBytes []byte
	if footerLen <= int64(footerLenOff) {
		footerBytes = tail[int64(footerLenOff)-footerLen : footerLenOff]
	} else {
		_, frc, err := blobs.ContentRange(ctx, workspaceID, assetID, dataEnd, footerLen)
		if err != nil {
			return segmentFooter{}, false, err
		}
		footerBytes, readErr = io.ReadAll(io.LimitReader(frc, footerLen+1))
		_ = frc.Close()
		if readErr != nil {
			return segmentFooter{}, false, readErr
		}
	}
	f, err := parseFooterPayload(footerBytes)
	if err != nil {
		return segmentFooter{}, false, err
	}
	if err := validateSegmentBlocks(f.Blocks, dataEnd); err != nil {
		return segmentFooter{}, false, err
	}
	return f, true, nil
}

// fetchSegmentBlocksRange reads only the selected blocks via BlobStore.ContentRange.
func fetchSegmentBlocksRange(ctx context.Context, workspaceID, assetID string, blobs BlobStore, blocks []segmentBlockIndex) ([]ChatEvent, error) {
	if len(blocks) == 0 {
		return nil, nil
	}
	var out []ChatEvent
	for _, blk := range blocks {
		if blk.Length <= 0 {
			return nil, errors.New("invalid segment block length")
		}
		_, rc, err := blobs.ContentRange(ctx, workspaceID, assetID, blk.Offset, blk.Length)
		if err != nil {
			return nil, err
		}
		raw, readErr := io.ReadAll(io.LimitReader(rc, blk.Length+1))
		_ = rc.Close()
		if readErr != nil {
			return nil, readErr
		}
		evts, err := parseNDJSONEventsRaw(raw)
		if err != nil {
			return nil, err
		}
		out = append(out, evts...)
	}
	return out, nil
}

func filterBlocksBySeq(blocks []segmentBlockIndex, afterSeq int64) []segmentBlockIndex {
	var matched []segmentBlockIndex
	for _, blk := range blocks {
		if blk.SeqEnd > afterSeq {
			matched = append(matched, blk)
		}
	}
	return matched
}

func filterBlocksByBloom(blocks []segmentBlockIndex, key string) []segmentBlockIndex {
	var matched []segmentBlockIndex
	for _, blk := range blocks {
		if bf := decodeBloomBase64(blk.BloomB64); bf != nil && !bf.MayContain(key) {
			continue
		}
		matched = append(matched, blk)
	}
	return matched
}

// parseNDJSONEventsAuto transparently parses PABALSEG v1 indexed segments,
// single-frame zstd NDJSON, or legacy uncompressed NDJSON.
func parseNDJSONEventsAuto(data []byte) ([]ChatEvent, error) {
	if len(data) == 0 {
		return nil, nil
	}
	if isIndexedSegment(data) {
		return parseIndexedSegmentEvents(data)
	}
	return parseNDJSONEventsRaw(data)
}
