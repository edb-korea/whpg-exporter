package collector

import "testing"

func TestParseVersion(t *testing.T) {
	cases := []struct {
		full     string
		num      int
		edition  string
		version  string
		major    int
		serverVe string
	}{
		{"PostgreSQL 12.12 (Greenplum Database 7.6.2-WHPG build commit:0123abcd) on x86_64-pc-linux-gnu, 64-bit WarehousePG",
			120012, "WarehousePG", "7.6.2", 7, "12.12"},
		{"PostgreSQL 9.4.26 (Greenplum Database 6.27.1 build commit:abc) on x86_64-unknown-linux-gnu",
			90426, "Greenplum Database", "6.27.1", 6, "9.4.26"},
		{"PostgreSQL 9.4.26 (Greenplum Database 6.26.4-WHPG build commit:abc)",
			90426, "WarehousePG", "6.26.4", 6, "9.4.26"},
		{"PostgreSQL 8.3.23 (Greenplum Database 5.28.0 build commit:abc)",
			80323, "Greenplum Database", "5.28.0", 5, "8.3.23"},
		{"PostgreSQL 14.4 (Apache Cloudberry 2.0.0 build ...)",
			140004, "Apache Cloudberry", "2.0.0", 2, "14.4"},
		{"PostgreSQL 12.12 (some fork)", 120012, "unknown", "", 7, "12.12"},
	}
	for _, c := range cases {
		vi := parseVersion(c.full, c.num)
		if vi.Edition != c.edition || vi.Version != c.version || vi.Major != c.major || vi.ServerVersion != c.serverVe {
			t.Errorf("parseVersion(%q) = %+v", c.full, vi)
		}
	}
}

func TestDsnForDatabase(t *testing.T) {
	cases := []struct{ dsn, db, want string }{
		{"postgres://gpadmin:pw@db.example.com:5432/postgres?sslmode=disable", "tpcds",
			"postgres://gpadmin:pw@db.example.com:5432/tpcds?sslmode=disable"},
		{"postgresql://u:p%40ss@h/postgres", "my db",
			"postgresql://u:p%40ss@h/my%20db"},
		{"postgres://gpadmin@h:5432?sslmode=disable", "x",
			"postgres://gpadmin@h:5432/x?sslmode=disable"},
		{"host=/tmp port=5432 user=gpadmin dbname=postgres sslmode=disable", "tpcds",
			"host=/tmp port=5432 user=gpadmin dbname='tpcds' sslmode=disable"},
		{"dbname='post gres' host=h", "a'b",
			`dbname='a\'b' host=h`},
		{"host=h user=u", "db1", "host=h user=u dbname='db1'"},
	}
	for _, c := range cases {
		got, err := dsnForDatabase(c.dsn, c.db)
		if err != nil || got != c.want {
			t.Errorf("dsnForDatabase(%q, %q) = %q, %v; want %q", c.dsn, c.db, got, err, c.want)
		}
	}
}
