package pkg

import (
	"reflect"
	"testing"
)

// A managed MySQL account must be usable only from the proxy. MySQL has no pg_hba.conf: an account
// is user@host, and a host row other than the proxy's ('%', another address, a pattern) lets that
// host log in as it without ProxySQL. The findings name each such row and the statements that pin
// the account to the proxy: RENAME when the proxy has no row yet (grants move with it), DROP for
// the rest.
func TestMySQLDirectAccessFindings(t *testing.T) {
	cases := []struct {
		name    string
		hosts   []string
		proxy   string
		exposed int
		fixes   []string
	}{
		{"anywhere", []string{"%"}, "10.0.0.5", 1, []string{"RENAME USER 'app'@'%' TO 'app'@'10.0.0.5';"}},
		{"the proxy only", []string{"10.0.0.5"}, "10.0.0.5", 0, nil},
		{"the proxy and anywhere", []string{"%", "10.0.0.5"}, "10.0.0.5", 1, []string{"DROP USER 'app'@'%';"}},
		{"two others", []string{"%", "10.1.%"}, "10.0.0.5", 2,
			[]string{"RENAME USER 'app'@'%' TO 'app'@'10.0.0.5';", "DROP USER 'app'@'10.1.%';"}},
		{"another address", []string{"10.0.0.9"}, "10.0.0.5", 1, []string{"RENAME USER 'app'@'10.0.0.9' TO 'app'@'10.0.0.5';"}},
		{"proxy on the server: loopback rows are its", []string{"localhost", "127.0.0.1"}, "localhost", 0, nil},
		{"proxy on the server, and anywhere", []string{"localhost", "%"}, "127.0.0.1", 1, []string{"DROP USER 'app'@'%';"}},
		{"gone from the server", nil, "10.0.0.5", 0, nil},
		{"host names compare in any case", []string{"WEB-VM-03"}, "web-vm-03", 0, nil},
	}
	for _, c := range cases {
		exposed, fixes := mysqlDirectAccessFindings([]mysqlAccountHosts{{User: "app", Hosts: c.hosts}}, c.proxy)
		if len(exposed) != c.exposed || !reflect.DeepEqual(fixes, c.fixes) {
			t.Errorf("%s:\n exposed %q\n fixes   %q\n want %d exposed, fixes %q", c.name, exposed, fixes, c.exposed, c.fixes)
		}
	}
}
