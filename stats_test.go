package guanlan

import (
	"encoding/json"
	"testing"
	"time"
)

func TestEventJSONRoundTrip(t *testing.T) {
	in := Event{Type: EventExpire, Key: "item:1", Time: time.Unix(1_700_000_000, 0).UTC()}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"type":"expire","key":"item:1","time":"2023-11-14T22:13:20Z"}`; string(b) != want {
		t.Fatalf("marshal = %s, want %s", b, want)
	}
	var out Event
	if err := json.Unmarshal(b, &out); err != nil || out != in {
		t.Fatalf("unmarshal = %+v, %v; want %+v", out, err, in)
	}
	if err := json.Unmarshal([]byte(`{"type":"bogus"}`), &out); err == nil {
		t.Fatal("unknown event type accepted")
	}
}
