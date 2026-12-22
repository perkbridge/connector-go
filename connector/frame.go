package connector

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	maxFrame  = 1 << 20
	maxString = 1024
	maxKey    = 64
	maxDepth  = 16
)

// errFrame marks a broken frame: the channel cannot be trusted any more.
var errFrame = errors.New("protocol error")

func frameErr(format string, a ...any) error {
	return fmt.Errorf("%w: %s", errFrame, fmt.Sprintf(format, a...))
}

// encodeFrame returns the 4-byte big-endian length and the JSON body.
func encodeFrame(v any) ([]byte, error) {
	var buf bytes.Buffer
	buf.Write(make([]byte, 4))
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	b := buf.Bytes()
	b = b[:len(b)-1] // the encoder's newline
	n := len(b) - 4
	if n > maxFrame {
		return nil, errors.New("frame larger than 1 MiB")
	}
	binary.BigEndian.PutUint32(b, uint32(n))
	return b, nil
}

// readFrame returns the next frame's body, or io.EOF at a clean end.
func readFrame(r io.Reader) ([]byte, error) {
	var head [4]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, frameErr("truncated frame")
		}
		return nil, err
	}
	n := binary.BigEndian.Uint32(head[:])
	if n == 0 || n > maxFrame {
		return nil, frameErr("bad frame length %d", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
			return nil, frameErr("truncated frame")
		}
		return nil, err
	}
	return body, nil
}

// decodeBody reads one JSON value within the contract's bounds: valid UTF-8
// without a BOM, nothing after the value, no duplicate keys, integers only,
// no lone surrogates, bounded strings, lists and nesting. Objects become
// map[string]any, lists []any, numbers int64.
func decodeBody(body []byte) (any, error) {
	switch {
	case len(body) == 0 || len(body) > maxFrame:
		return nil, frameErr("body of %d bytes", len(body))
	case bytes.HasPrefix(body, []byte("\xef\xbb\xbf")):
		return nil, frameErr("byte order mark")
	case !utf8.Valid(body):
		return nil, frameErr("not UTF-8")
	case !json.Valid(body):
		return nil, frameErr("bad JSON")
	}
	if err := checkSurrogates(body); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	return decodeValue(dec, 0)
}

func decodeValue(dec *json.Decoder, depth int) (any, error) {
	if depth > maxDepth {
		return nil, frameErr("nesting too deep")
	}
	tok, err := dec.Token()
	if err != nil {
		return nil, frameErr("bad JSON: %v", err)
	}
	switch t := tok.(type) {
	case json.Delim:
		var out any
		if t == '{' {
			out, err = decodeObject(dec, depth)
		} else {
			out, err = decodeList(dec, depth)
		}
		if err != nil {
			return nil, err
		}
		if _, err := dec.Token(); err != nil { // the closing delimiter
			return nil, frameErr("bad JSON: %v", err)
		}
		return out, nil
	case string:
		if len(t) > maxString {
			return nil, frameErr("string longer than 1 KiB")
		}
		return t, nil
	case json.Number:
		n, err := strconv.ParseInt(t.String(), 10, 64)
		if err != nil {
			return nil, frameErr("only 64-bit integers are allowed, decimals are strings")
		}
		return n, nil
	}
	return tok, nil // bool or nil
}

func decodeObject(dec *json.Decoder, depth int) (map[string]any, error) {
	out := map[string]any{}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, frameErr("bad JSON: %v", err)
		}
		key, ok := tok.(string)
		if !ok || len(key) > maxKey {
			return nil, frameErr("bad key")
		}
		if _, dup := out[key]; dup {
			return nil, frameErr("duplicate key")
		}
		if out[key], err = decodeValue(dec, depth+1); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func decodeList(dec *json.Decoder, depth int) ([]any, error) {
	out := []any{}
	for dec.More() {
		if len(out) == maxItems {
			return nil, frameErr("list longer than 10,000 items")
		}
		v, err := decodeValue(dec, depth+1)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

// checkSurrogates refuses a \uD800 to \uDFFF escape that is not a pair, which
// encoding/json would silently replace. body is valid JSON.
func checkSurrogates(body []byte) error {
	s := string(body)
	for i := strings.IndexByte(s, '\\'); i >= 0 && i < len(s); {
		if s[i] != '\\' {
			next := strings.IndexByte(s[i:], '\\')
			if next < 0 {
				return nil
			}
			i += next
		}
		if s[i+1] != 'u' {
			i += 2
			continue
		}
		v, _ := strconv.ParseUint(s[i+2:i+6], 16, 16)
		i += 6
		if v < 0xd800 || v > 0xdfff {
			continue
		}
		if v >= 0xdc00 || i+6 > len(s) || s[i] != '\\' || s[i+1] != 'u' {
			return frameErr("lone surrogate")
		}
		lo, _ := strconv.ParseUint(s[i+2:i+6], 16, 16)
		if lo < 0xdc00 || lo > 0xdfff {
			return frameErr("lone surrogate")
		}
		i += 6
	}
	return nil
}
