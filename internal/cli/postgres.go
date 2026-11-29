package cli

import (
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/tomiwa-a/mirror/internal/source"
)

func printChecks(w io.Writer, checks []source.Check) {
	for _, check := range checks {
		status := "ok"
		switch {
		case !check.OK && check.Warn:
			status = "warn"
		case !check.OK:
			status = "fail"
		}
		fmt.Fprintf(w, "%-4s  %-24s %s\n", status, check.Name, check.Detail)
	}
}

func printStats(w io.Writer, kind string, s source.Stats) {
	streaming := "unknown"
	if s.StreamingKnown {
		streaming = map[bool]string{true: "yes", false: "no"}[s.Streaming]
	}
	fmt.Fprintf(w, "source      %s, streaming: %s\n", kind, streaming)

	if !s.Started {
		fmt.Fprintln(w, "position    none yet: the first run creates it")
		return
	}
	line := fmt.Sprintf("confirmed %s, latest %s", s.Confirmed, s.Latest)
	if s.BehindBytes >= 0 {
		line += fmt.Sprintf(" (%s behind)", humanBytes(s.BehindBytes))
	}
	fmt.Fprintf(w, "position    %s\n", line)
	if s.RetainedBytes >= 0 {
		fmt.Fprintf(w, "retained    %s of log held back for Mirror\n", humanBytes(s.RetainedBytes))
	}
	if s.PurgeHeadroom >= 0 {
		fmt.Fprintf(w, "purge       %d log file(s) can be purged before Mirror's position is lost\n", s.PurgeHeadroom)
	}

	keys := make([]string, 0, len(s.Detail))
	for k := range s.Detail {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = k + "=" + s.Detail[k]
	}
	if len(parts) > 0 {
		fmt.Fprintf(w, "detail      %s\n", strings.Join(parts, " "))
	}
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGT"[exp])
}
