package packmanifest

import (
	"encoding/json"
	"maps"
	"strings"
	"testing"
)

// Headers come back exactly, through a manifest line, whatever their bytes.
func TestStoredHeaders(t *testing.T) {
	want := map[string]string{"content-type": "text/html", "x-amz-meta-a": "<a&b>", "x-amz-meta-b": "caf\xe9", "x-amz-meta-c": "caf\u00e9"}
	s, err := StoreHeaders(want, map[string]string{"team": "a<b"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(s.SourceHeaders), "x-amz-meta-b") || !strings.Contains(string(s.SourceHeaders), "<a&b>") {
		t.Errorf("source_headers %s", s.SourceHeaders)
	}
	line, err := json.Marshal(MemberRecord{Type: TypeMember, StoredHeaders: s})
	if err != nil {
		t.Fatal(err)
	}
	var rec MemberRecord
	if err := json.Unmarshal(line, &rec); err != nil {
		t.Fatal(err)
	}
	if got, err := rec.Headers(); err != nil || !maps.Equal(got, want) {
		t.Errorf("got %q, %v, want %q", got, err, want)
	}
	if got, err := rec.Tags(); err != nil || !maps.Equal(got, map[string]string{"team": "a<b"}) {
		t.Errorf("tags %q, %v", got, err)
	}

	// a member with none has neither field
	s, err = StoreHeaders(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if line, _ = json.Marshal(MemberRecord{StoredHeaders: s}); strings.Contains(string(line), "source_headers") || strings.Contains(string(line), "source_tags") {
		t.Errorf("no headers, but %s", line)
	}
}
