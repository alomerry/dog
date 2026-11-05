package api

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// TestParseRangeCap 校验查询窗口 7 天上限（P2-7）。
func TestParseRangeCap(t *testing.T) {
	now := time.Now().Truncate(time.Second).UTC()
	mk := func(from, to time.Time) *http.Request {
		r := httptest.NewRequest("GET", "/", nil)
		q := r.URL.Query()
		q.Set("from", from.Format(time.RFC3339))
		q.Set("to", to.Format(time.RFC3339))
		r.URL.RawQuery = q.Encode()
		return r
	}

	t.Run("valid 1h", func(t *testing.T) {
		fromUS, toUS, err := parseRange(mk(now.Add(-time.Hour), now))
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if toUS-fromUS != int64(time.Hour/time.Microsecond) {
			t.Errorf("range = %d, want %d", toUS-fromUS, time.Hour/time.Microsecond)
		}
	})

	t.Run("over 7d rejected", func(t *testing.T) {
		if _, _, err := parseRange(mk(now.AddDate(0, 0, -8), now)); err == nil {
			t.Fatal("expected error for 8d range")
		}
	})

	t.Run("exactly 7d ok", func(t *testing.T) {
		if _, _, err := parseRange(mk(now.Add(-7*24*time.Hour), now)); err != nil {
			t.Fatalf("unexpected err for 7d range: %v", err)
		}
	})
}

// TestEventLimitParam 校验 limit 语义：缺省/非法/<=0 → 100，>1000 → 1000（P3-10）。
func TestEventLimitParam(t *testing.T) {
	cases := []struct {
		in   string
		want int
	}{
		{"", 100},
		{"abc", 100},
		{"-5", 100},
		{"0", 100},
		{"50", 50},
		{"1000", 1000},
		{"5000", 1000},
	}
	for _, c := range cases {
		if got := eventLimitParam(c.in); got != c.want {
			t.Errorf("eventLimitParam(%q) = %d, want %d", c.in, got, c.want)
		}
	}
}
