package mysql

import (
	"testing"

	"github.com/tomiwa-a/mirror/internal/source"
)

func TestPositionRoundTrip(t *testing.T) {
	g, err := parsePosition(gtidPosition("3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5"))
	if err != nil || g.gtid != "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5" {
		t.Fatalf("gtid: %+v, %v", g, err)
	}

	f, err := parsePosition(filePosition("mysql-bin.000003", 4567))
	if err != nil || f.file != "mysql-bin.000003" || f.offset != 4567 {
		t.Fatalf("file: %+v, %v", f, err)
	}
}

func TestParsePositionRejectsGarbage(t *testing.T) {
	for _, bad := range []string{"", "0/16B3748", "file:", "file:x", "file::5", "file:x:notanumber", "gtid"} {
		if _, err := parsePosition(source.Position(bad)); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}
