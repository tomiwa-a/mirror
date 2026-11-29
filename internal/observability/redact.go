package observability

import (
	"net/url"
	"regexp"
)

var (
	dsnUserinfo = regexp.MustCompile(`(://[^:/@]+:)[^@/]+(@)`)
	dsnPassword = regexp.MustCompile(`(?i)(password=)[^&\s]+`)
)

func RedactDSN(dsn string) string {
	if u, err := url.Parse(dsn); err == nil && u.Scheme != "" {
		if u.User != nil {
			if _, ok := u.User.Password(); ok {
				u.User = url.UserPassword(u.User.Username(), "xxxxx")
			}
		}
		if q := u.Query(); q.Has("password") {
			q.Set("password", "xxxxx")
			u.RawQuery = q.Encode()
		}
		return u.String()
	}

	out := dsnUserinfo.ReplaceAllString(dsn, "${1}xxxxx${2}")
	return dsnPassword.ReplaceAllString(out, "${1}xxxxx")
}
