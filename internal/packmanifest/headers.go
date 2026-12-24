package packmanifest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"unicode/utf8"
)

// StoredHeaders is what the source of a member read from S3 stored with the
// object: its Content-Type and other headers, by lower-case name, with user
// metadata as "x-amz-meta-<name>".  Each field is a JSON object of strings,
// kept encoded because a run may hold millions of members and a map for
// each would take several times the memory.  A value that is not valid UTF-8
// is in SourceHeadersB64, base64, and not in SourceHeaders.
//
// SourceTags is the object's tags, likewise, for a run that read them.
type StoredHeaders struct {
	SourceHeaders    json.RawMessage `json:"source_headers,omitempty"`
	SourceHeadersB64 json.RawMessage `json:"source_headers_b64,omitempty"`
	SourceTags       json.RawMessage `json:"source_tags,omitempty"`
}

// StoreHeaders encodes headers, by lower-case name, and tags.
func StoreHeaders(headers, tags map[string]string) (StoredHeaders, error) {
	text, raw := map[string]string{}, map[string][]byte{}
	for name, v := range headers {
		if utf8.ValidString(v) {
			text[name] = v
		} else {
			raw[name] = []byte(v)
		}
	}
	var s StoredHeaders
	var err error
	if len(text) > 0 {
		if s.SourceHeaders, err = encode(text); err != nil {
			return s, err
		}
	}
	if len(raw) > 0 {
		if s.SourceHeadersB64, err = encode(raw); err != nil {
			return s, err
		}
	}
	if len(tags) > 0 {
		s.SourceTags, err = encode(tags)
	}
	return s, err
}

func encode(v any) (json.RawMessage, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	err := enc.Encode(v)
	return bytes.TrimSpace(b.Bytes()), err
}

// Tags returns the tags StoreHeaders was given.
func (s StoredHeaders) Tags() (map[string]string, error) {
	t := map[string]string{}
	if len(s.SourceTags) > 0 {
		if err := json.Unmarshal(s.SourceTags, &t); err != nil {
			return nil, fmt.Errorf("source_tags: %w", err)
		}
	}
	return t, nil
}

// Headers returns the headers StoreHeaders was given.
func (s StoredHeaders) Headers() (map[string]string, error) {
	h := map[string]string{}
	if len(s.SourceHeaders) > 0 {
		if err := json.Unmarshal(s.SourceHeaders, &h); err != nil {
			return nil, fmt.Errorf("source_headers: %w", err)
		}
	}
	if len(s.SourceHeadersB64) > 0 {
		var raw map[string][]byte
		if err := json.Unmarshal(s.SourceHeadersB64, &raw); err != nil {
			return nil, fmt.Errorf("source_headers_b64: %w", err)
		}
		for name, v := range raw {
			h[name] = string(v)
		}
	}
	return h, nil
}
