package observability

import "testing"

func TestRedactDSN(t *testing.T) {
	cases := map[string]struct {
		in   string
		want string
	}{
		"url": {
			"postgres://mirror:s3cret@localhost:5432/mirror?sslmode=disable",
			"postgres://mirror:xxxxx@localhost:5432/mirror?sslmode=disable",
		},
		"no secret": {
			"postgres://mirror@localhost/mirror",
			"postgres://mirror@localhost/mirror",
		},
		"key value": {
			"host=localhost user=mirror password=s3cret dbname=mirror",
			"host=localhost user=mirror password=xxxxx dbname=mirror",
		},
		"query": {
			"postgres://mirror@localhost/db?password=s3cret",
			"postgres://mirror@localhost/db?password=xxxxx",
		},
		"plain": {
			"not a dsn",
			"not a dsn",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := RedactDSN(tc.in); got != tc.want {
				t.Fatalf("RedactDSN(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}
