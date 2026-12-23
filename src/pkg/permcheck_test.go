package pkg

import (
	"database/sql"
	"encoding/json"
	"net/url"
	"strings"
	"testing"
)

// PostgreSQL 16 lets a CREATEROLE login change another role's password only with ADMIN OPTION on it;
// before 16 CREATEROLE is enough. A superuser needs nothing.
func TestAdminOptionNeeded(t *testing.T) {
	for _, c := range []struct {
		version          int
		superuser, admin bool
		want             bool
	}{
		{140025, false, false, false},
		{160004, false, false, true},
		{160004, false, true, false},
		{170000, true, false, false},
	} {
		if got := adminOptionNeeded(c.version, c.superuser, c.admin); got != c.want {
			t.Errorf("%+v: %v", c, got)
		}
	}
}

func findingFor(r permReport, area, object string) *permFinding {
	for i, f := range r.Findings {
		if f.Area == area && strings.Contains(f.Object, object) {
			return &r.Findings[i]
		}
	}
	return nil
}

// Against a real Postgres, logged in as the agent: a table another role owns, with no grant to the
// agent, is reported with its owner and the statements that fix it; a role the policies name but the
// server lacks is reported; a database the agent cannot open is reported; what is fine is not.
// Gated on AGENT_TEST_DSN.
func TestPostgresPermissionCheck(t *testing.T) {
	db, u := agentTestDB(t)
	dbName := strings.TrimPrefix(u.Path, "/")
	const owner = "pc_owner_it"
	cleanup := func() {
		db.Exec("GRANT " + owner + " TO CURRENT_USER")
		db.Exec("DROP TABLE IF EXISTS public.pc_secret_it")
		db.Exec("REASSIGN OWNED BY " + owner + " TO CURRENT_USER")
		db.Exec("DROP OWNED BY " + owner)
		db.Exec("DROP ROLE IF EXISTS " + owner)
		db.Exec("DROP TABLE IF EXISTS public.pc_mine_it")
	}
	cleanup()
	t.Cleanup(cleanup)
	pw, _ := GenerateRandomPassword(24)
	for _, q := range []string{
		"CREATE ROLE " + owner + " LOGIN PASSWORD '" + pw + "'",
		"GRANT CREATE, USAGE ON SCHEMA public TO " + owner,
		"CREATE TABLE public.pc_mine_it (id int)",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	// A table the agent has no rights on: created by another role.
	v := *u
	v.User = url.UserPassword(owner, pw)
	as, err := sql.Open("postgres", v.String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := as.Exec("CREATE TABLE public.pc_secret_it (id int)"); err != nil {
		t.Fatal(err)
	}
	as.Close()

	cfg := DBConfig{DBType: "postgres", Host: u.Hostname(), Port: u.Port(), User: u.User.Username()}
	cfg.Password, _ = u.User.Password()
	payload, _ := json.Marshal(map[string]any{"roles": []string{owner, "pc_missing_it"}, "databases": []string{dbName, "pc_no_such_db_it"}})
	rep, err := checkPermissions(db, cfg, payload)
	if err != nil {
		t.Fatal(err)
	}
	if rep.AgentLogin != cfg.User || rep.ServerVersion < 100000 {
		t.Errorf("facts: %+v", rep)
	}
	f := findingFor(rep, "tables", "pc_secret_it")
	if f == nil || f.Level != "error" || f.Database != dbName {
		t.Fatalf("the unreadable table is not reported: %+v", rep.Findings)
	}
	sql := strings.Join(f.SQL, "\n")
	for _, w := range []string{"GRANT ALL ON ALL TABLES IN SCHEMA public TO " + cfg.User + " WITH GRANT OPTION;",
		"ALTER DEFAULT PRIVILEGES FOR ROLE " + owner + " IN SCHEMA public GRANT ALL ON TABLES TO " + cfg.User + " WITH GRANT OPTION;"} {
		if !strings.Contains(sql, w) {
			t.Errorf("fix lacks %q:\n%s", w, sql)
		}
	}
	if findingFor(rep, "tables", "pc_mine_it") != nil {
		t.Error("a table the agent owns was reported")
	}
	if f := findingFor(rep, "role", "pc_missing_it"); f == nil || f.Level != "warning" {
		t.Errorf("the missing role is not reported: %+v", rep.Findings)
	}
	if findingFor(rep, "role", owner) != nil {
		t.Errorf("a fine role was reported (PostgreSQL %d)", rep.ServerVersion)
	}
	if f := findingFor(rep, "database", "pc_no_such_db_it"); f == nil || f.Level != "error" {
		t.Errorf("the database it cannot open is not reported: %+v", rep.Findings)
	}
	if rep.Checked.Databases != 1 || rep.Checked.Roles != 2 || rep.Checked.Tables < 2 {
		t.Errorf("counts: %+v", rep.Checked)
	}
}

// Roles AuthNull manages that the server lacks are one finding, listing them, not one each; a lab
// with leftover test roles had 28 separate warnings. A schema everyone may already use (PUBLIC has
// USAGE, as on public before PostgreSQL 15) without the agent's grant option blocks nothing today:
// a warning. A schema nobody but its owner may use is an error. Gated on AGENT_TEST_DSN.
func TestPostgresPermissionCheckGroupsAndSchemas(t *testing.T) {
	db, u := agentTestDB(t)
	dbName := strings.TrimPrefix(u.Path, "/")
	const owner = "pc_owner2_it"
	cleanup := func() {
		db.Exec("GRANT " + owner + " TO CURRENT_USER")
		db.Exec("DROP SCHEMA IF EXISTS pc_open_it CASCADE")
		db.Exec("DROP SCHEMA IF EXISTS pc_closed_it CASCADE")
		db.Exec("REASSIGN OWNED BY " + owner + " TO CURRENT_USER")
		db.Exec("DROP OWNED BY " + owner)
		db.Exec("DROP ROLE IF EXISTS " + owner)
	}
	cleanup()
	t.Cleanup(cleanup)
	pw, _ := GenerateRandomPassword(24)
	for _, q := range []string{
		"CREATE ROLE " + owner + " LOGIN PASSWORD '" + pw + "'",
		"GRANT CREATE ON DATABASE " + qid(dbName) + " TO " + owner,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	v := *u
	v.User = url.UserPassword(owner, pw)
	as, err := sql.Open("postgres", v.String())
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"CREATE SCHEMA pc_open_it", "CREATE TABLE pc_open_it.t (id int)", "GRANT USAGE ON SCHEMA pc_open_it TO PUBLIC",
		"CREATE SCHEMA pc_closed_it", "CREATE TABLE pc_closed_it.t (id int)",
	} {
		if _, err := as.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	as.Close()

	cfg := DBConfig{DBType: "postgres", Host: u.Hostname(), Port: u.Port(), User: u.User.Username()}
	cfg.Password, _ = u.User.Password()
	payload, _ := json.Marshal(map[string]any{"roles": []string{"pc_gone1_it", "pc_gone2_it", "pc_gone3_it"}, "databases": []string{dbName}})
	rep, err := checkPermissions(db, cfg, payload)
	if err != nil {
		t.Fatal(err)
	}
	var roleFindings []permFinding
	for _, f := range rep.Findings {
		if f.Area == "role" {
			roleFindings = append(roleFindings, f)
		}
	}
	if len(roleFindings) != 1 || !strings.Contains(roleFindings[0].Message, "3 roles") ||
		!strings.Contains(roleFindings[0].Object, "pc_gone2_it") {
		t.Errorf("missing roles not grouped: %+v", roleFindings)
	}
	if f := findingFor(rep, "schema", "pc_open_it"); f == nil || f.Level != "warning" {
		t.Errorf("a schema everyone may use: %+v", f)
	}
	if f := findingFor(rep, "schema", "pc_closed_it"); f == nil || f.Level != "error" {
		t.Errorf("a schema only its owner may use: %+v", f)
	}
}
