package pkg

import (
	"encoding/json"
	"strings"
	"testing"
)

// Each report names the database server it was checked on, so that an agent serving a
// PostgreSQL and a MySQL server does not have one report replace the other on the console.
func TestDirectAccessReportNamesItsServer(t *testing.T) {
	for _, c := range []struct {
		config         DBConfig
		server, engine string
	}{
		{DBConfig{Host: "10.0.0.5", Port: "5432", DBType: "postgres"}, "10.0.0.5:5432", "postgres"},
		{DBConfig{Host: "10.0.0.5", DBType: "mysql"}, "10.0.0.5:3306", "mysql"},
		{DBConfig{Host: "db.internal", Port: "6432"}, "db.internal:6432", "postgres"},
	} {
		rep := forServer(&DirectAccessReport{Status: DirectAccessProtected}, c.config)
		if rep.Server != c.server || rep.Engine != c.engine {
			t.Errorf("%+v: got %q %q, want %q %q", c.config, rep.Server, rep.Engine, c.server, c.engine)
		}
		b, _ := json.Marshal(rep)
		if !strings.Contains(string(b), `"server":"`+c.server+`"`) || !strings.Contains(string(b), `"engine":"`+c.engine+`"`) {
			t.Errorf("json: %s", b)
		}
	}
	if forServer(nil, DBConfig{Host: "x"}) != nil {
		t.Error("no report: none")
	}
}
