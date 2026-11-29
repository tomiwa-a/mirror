package mysql

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/tomiwa-a/mirror/internal/source"
)

// A position is either a GTID set ("gtid:<set>") or a binlog file and offset
// ("file:<name>:<offset>"). GTIDs are preferred when the server has them
// because they survive failover; file positions are the fallback.
type position struct {
	gtid   string
	file   string
	offset uint32
}

func gtidPosition(set string) source.Position { return source.Position("gtid:" + set) }

func filePosition(file string, offset uint32) source.Position {
	return source.Position(fmt.Sprintf("file:%s:%d", file, offset))
}

func parsePosition(p source.Position) (position, error) {
	s := string(p)
	switch {
	case strings.HasPrefix(s, "gtid:"):
		return position{gtid: strings.TrimPrefix(s, "gtid:")}, nil
	case strings.HasPrefix(s, "file:"):
		file, offset, ok := strings.Cut(strings.TrimPrefix(s, "file:"), ":")
		n, err := strconv.ParseUint(offset, 10, 32)
		if !ok || file == "" || err != nil {
			return position{}, fmt.Errorf("malformed position %q", s)
		}
		return position{file: file, offset: uint32(n)}, nil
	}
	return position{}, fmt.Errorf("malformed position %q", s)
}
