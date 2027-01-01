package agentls

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
)

const (
	// ConnectFlagGzip indicates the Connect-RPC frame payload is gzip-compressed.
	ConnectFlagGzip byte = 0x01
	// ConnectFlagEndStream indicates a Connect-RPC EndStreamResponse frame.
	ConnectFlagEndStream byte = 0x02
)

// ConnectFrame represents a decoded 5-byte Connect-RPC streaming envelope.
type ConnectFrame struct {
	Flags   byte
	Payload map[string]any
}

// ParseConnectFrames drains all complete 5-byte Connect-RPC streaming envelopes from data,
// returning decoded frames and any incomplete trailing bytes as remainder.
func ParseConnectFrames(data []byte) ([]ConnectFrame, []byte, error) {
	var frames []ConnectFrame
	offset := 0
	for len(data)-offset >= 5 {
		flags := data[offset]
		length := binary.BigEndian.Uint32(data[offset+1 : offset+5])
		if uint64(length) > uint64(len(data)-offset-5) {
			break
		}
		frameEnd := offset + 5 + int(length)
		rawPayload := data[offset+5 : frameEnd]
		offset = frameEnd

		if flags&ConnectFlagGzip != 0 {
			zr, err := gzip.NewReader(bytes.NewReader(rawPayload))
			if err != nil {
				return frames, data[offset:], fmt.Errorf("connect frame gzip open: %w", err)
			}
			decompressed, err := io.ReadAll(zr)
			_ = zr.Close()
			if err != nil {
				return frames, data[offset:], fmt.Errorf("connect frame gzip read: %w", err)
			}
			rawPayload = decompressed
		}

		trimmed := bytes.TrimSpace(rawPayload)
		payload := map[string]any{}
		if len(trimmed) > 0 {
			if err := json.Unmarshal(trimmed, &payload); err != nil {
				return frames, data[offset:], fmt.Errorf("connect frame json decode: %w", err)
			}
			if payload == nil {
				payload = map[string]any{}
			}
		}
		frames = append(frames, ConnectFrame{
			Flags:   flags,
			Payload: payload,
		})
	}

	var remainder []byte
	if offset < len(data) {
		remainder = append([]byte(nil), data[offset:]...)
	}
	return frames, remainder, nil
}

// EncodeConnectFrame serializes payload into a 5-byte Connect-RPC envelope.
func EncodeConnectFrame(flags byte, payload any) ([]byte, error) {
	if payload == nil {
		payload = map[string]any{}
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 5+len(raw))
	out[0] = flags
	binary.BigEndian.PutUint32(out[1:5], uint32(len(raw)))
	copy(out[5:], raw)
	return out, nil
}
