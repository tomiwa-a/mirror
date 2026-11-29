package mysql

import "testing"

func TestDistance(t *testing.T) {
	logs := []logFile{{"bin.1", 1000}, {"bin.2", 2000}, {"bin.3", 500}}
	tests := []struct {
		file                    string
		offset                  uint32
		wantBehind, wantHeadway int64
	}{
		{"bin.1", 400, 600 + 2000 + 500, 0}, // in the oldest file: the next purge loses our position
		{"bin.2", 1500, 500 + 500, 1},
		{"bin.3", 500, 0, 2},
		{"bin.0", 4, -1, -1}, // already purged
	}
	for _, tt := range tests {
		behind, headroom := distance(logs, tt.file, tt.offset)
		if behind != tt.wantBehind || headroom != tt.wantHeadway {
			t.Errorf("distance(%s, %d) = %d, %d; want %d, %d", tt.file, tt.offset, behind, headroom, tt.wantBehind, tt.wantHeadway)
		}
	}
}
