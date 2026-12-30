package pkg

// CHECK DATABASE PERMISSIONS (authnull-service dbvault/permcheck.go).
//
// A check_permissions job asks this agent what its own database login may and may not do, so the
// console can show an administrator the exact grants that are missing -- before a role gets stuck
// "creating, retrying" or "takeover failed". The job names the roles AuthNull manages on this server
// and the databases it serves. The answer, a report of findings each with the statements that fix
// it, goes back on jobs/result. Nothing is changed: every query only reads.
//
// What is checked (PostgreSQL; MySQL is not checked yet):
//   - the login: not a superuser, nor a member of one; CREATEROLE;
//   - each role: exists; is not a superuser; on PostgreSQL 16+, the login has ADMIN OPTION on it;
//   - each database: the login can connect; every schema with tables: USAGE WITH GRANT OPTION;
//     every table and view: SELECT, INSERT, UPDATE, DELETE WITH GRANT OPTION (grouped by schema and
//     owner, with the default-privileges statement for later tables);
//   - pg_hba: the login can read pg_hba_file_rules (the agent checks its own access lines).

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

type permFinding struct {
	Level    string   `json:"level"` // error, warning
	Area     string   `json:"area"`  // login, role, database, schema, tables, pg_hba
	Database string   `json:"database,omitempty"`
	Object   string   `json:"object"`
	Message  string   `json:"message"`
	SQL      []string `json:"sql,omitempty"`
}

type permReport struct {
	AgentLogin    string        `json:"agentLogin"`
	ServerVersion int           `json:"serverVersion"`
	Superuser     bool          `json:"superuser"`
	CreateRole    bool          `json:"createRole"`
	ViaSuperuser  []string      `json:"viaSuperuser,omitempty"`
	Checked       permChecked   `json:"checked"`
	Findings      []permFinding `json:"findings"`
}

type permChecked struct {
	Roles     int `json:"roles"`
	Databases int `json:"databases"`
	Tables    int `json:"tables"`
}

type permCheckPayload struct {
	Roles     []string `json:"roles"`
	Databases []string `json:"databases"`
}

// qid quotes a PostgreSQL identifier for a suggested statement.
func qid(s string) string {
	if s != "" && strings.ToLower(s) == s && strings.Trim(s, "abcdefghijklmnopqrstuvwxyz0123456789_") == "" && (s[0] < '0' || s[0] > '9') {
		return s
	}
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

// adminOptionNeeded: the login must be given ADMIN OPTION on a role to manage it (PostgreSQL 16+).
func adminOptionNeeded(version int, superuser, hasAdmin bool) bool {
	return version >= 160000 && !superuser && !hasAdmin
}

// checkPermissions answers a check_permissions job.
func checkPermissions(pg *sql.DB, cfg DBConfig, payload json.RawMessage) (permReport, error) {
	var rep permReport
	rep.Findings = []permFinding{}
	if isMySQL(cfg) {
		return rep, fmt.Errorf("permission checks are not available for MySQL yet")
	}
	var p permCheckPayload
	if len(payload) > 0 {
		if err := json.Unmarshal(payload, &p); err != nil {
			return rep, fmt.Errorf("check payload: %w", err)
		}
	}
	if err := pg.QueryRow(`SELECT current_user, r.rolsuper, r.rolcreaterole, current_setting('server_version_num')::int
		FROM pg_roles r WHERE r.rolname = current_user`).Scan(&rep.AgentLogin, &rep.Superuser, &rep.CreateRole, &rep.ServerVersion); err != nil {
		return rep, fmt.Errorf("reading the agent's login: %w", err)
	}
	login := qid(rep.AgentLogin)
	add := func(f permFinding) { rep.Findings = append(rep.Findings, f) }

	// The login.
	if rep.Superuser {
		add(permFinding{Level: "error", Area: "login", Object: rep.AgentLogin,
			Message: "The agent logs in as a superuser. Give it its own login without superuser, with CREATEROLE and the grants below.",
			SQL:     []string{"ALTER ROLE " + login + " NOSUPERUSER CREATEROLE;"}})
	}
	rows, err := pg.Query(`SELECT s.rolname FROM pg_roles s WHERE s.rolsuper AND s.rolname <> current_user
		AND pg_has_role(current_user, s.oid, 'MEMBER') ORDER BY 1`)
	if err != nil {
		return rep, err
	}
	for rows.Next() {
		var r string
		rows.Scan(&r)
		rep.ViaSuperuser = append(rep.ViaSuperuser, r)
	}
	rows.Close()
	for _, r := range rep.ViaSuperuser {
		add(permFinding{Level: "error", Area: "login", Object: r,
			Message: fmt.Sprintf("The agent's login is a member of the superuser role %s, so it can act as a superuser. Remove that membership.", r),
			SQL:     []string{"REVOKE " + qid(r) + " FROM " + login + ";"}})
	}
	if !rep.Superuser && !rep.CreateRole {
		add(permFinding{Level: "error", Area: "login", Object: rep.AgentLogin,
			Message: "The agent's login cannot create or change roles. Give it CREATEROLE (not superuser).",
			SQL:     []string{"ALTER ROLE " + login + " CREATEROLE;"}})
	}

	// The roles AuthNull manages. Those the server lacks are one finding, listing them.
	var gone []string
	for _, role := range p.Roles {
		rep.Checked.Roles++
		var super, admin bool
		err := pg.QueryRow(`SELECT r.rolsuper, EXISTS (SELECT 1 FROM pg_auth_members m JOIN pg_roles me ON me.oid = m.member
			WHERE m.roleid = r.oid AND me.rolname = current_user AND m.admin_option)
			FROM pg_roles r WHERE r.rolname = $1`, role).Scan(&super, &admin)
		switch {
		case err == sql.ErrNoRows:
			gone = append(gone, role)
		case err != nil:
			return rep, err
		case super:
			add(permFinding{Level: "error", Area: "role", Object: role,
				Message: fmt.Sprintf("%s is a superuser. AuthNull does not manage superusers: keep them for break-glass use, and name an ordinary role in policies.", role)})
		case adminOptionNeeded(rep.ServerVersion, rep.Superuser, admin):
			add(permFinding{Level: "error", Area: "role", Object: role,
				Message: fmt.Sprintf("On PostgreSQL 16 and later the agent needs ADMIN OPTION on %s to manage its password. Make sure nothing still logs in with its current password first: AuthNull will replace it.", role),
				SQL:     []string{"GRANT " + qid(role) + " TO " + login + " WITH ADMIN OPTION;"}})
		}
	}

	if len(gone) > 0 {
		add(permFinding{Level: "warning", Area: "role", Object: strings.Join(gone, ", "),
			Message: fmt.Sprintf("AuthNull manages %d role%s that do%s not exist on this server. Create them, or stop managing them in AuthNull (Database -> Users, Manage password off).",
				len(gone), plural(len(gone)), map[bool]string{true: "es", false: ""}[len(gone) == 1])})
	}

	// Each database.
	for _, name := range p.Databases {
		c, err := openRoleDatabase(cfg, name)
		if err == nil {
			err = c.Ping()
		}
		if err != nil {
			if c != nil {
				c.Close()
			}
			add(permFinding{Level: "error", Area: "database", Database: name, Object: name,
				Message: fmt.Sprintf("The agent cannot open the database %s: %v. Check that it exists, that the login may connect, and that pg_hba.conf allows it.", name, err),
				SQL:     []string{"GRANT CONNECT ON DATABASE " + qid(name) + " TO " + login + ";"}})
			continue
		}
		rep.Checked.Databases++
		err = checkDatabase(c, name, login, &rep)
		c.Close()
		if err != nil {
			return rep, fmt.Errorf("checking %s: %w", name, err)
		}
	}

	// pg_hba.
	var hba bool
	if err := pg.QueryRow(`SELECT to_regprocedure('pg_hba_file_rules()') IS NULL
		OR has_function_privilege(current_user, 'pg_hba_file_rules()', 'EXECUTE')`).Scan(&hba); err == nil && !hba {
		add(permFinding{Level: "warning", Area: "pg_hba", Object: "pg_hba_file_rules",
			Message: "The agent cannot read pg_hba.conf's rules, so it cannot check who may connect directly, around AuthNull.",
			SQL: []string{"GRANT SELECT ON pg_hba_file_rules TO " + login + ";",
				"GRANT EXECUTE ON FUNCTION pg_hba_file_rules() TO " + login + ";"}})
	}
	return rep, nil
}

// checkDatabase reports a database's schemas and tables the login cannot manage.
func checkDatabase(c *sql.DB, name, login string, rep *permReport) error {
	const user = `n.nspname NOT IN ('pg_catalog', 'information_schema') AND n.nspname NOT LIKE 'pg\_%'`
	// A schema everyone may already use (PUBLIC has USAGE, as public before PostgreSQL 15) blocks
	// nothing today without the grant option: a warning. Otherwise roles AuthNull makes cannot use it.
	rows, err := c.Query(`SELECT n.nspname, has_schema_privilege('public', n.oid, 'USAGE') FROM pg_namespace n WHERE ` + user + `
		AND EXISTS (SELECT 1 FROM pg_class t WHERE t.relnamespace = n.oid AND t.relkind IN ('r', 'p', 'v', 'm'))
		AND NOT has_schema_privilege(current_user, n.oid, 'USAGE WITH GRANT OPTION') ORDER BY 1`)
	if err != nil {
		return err
	}
	type schemaGap struct {
		name   string
		public bool
	}
	var schemas []schemaGap
	for rows.Next() {
		var g schemaGap
		rows.Scan(&g.name, &g.public)
		schemas = append(schemas, g)
	}
	rows.Close()
	for _, g := range schemas {
		f := permFinding{Level: "error", Area: "schema", Database: name, Object: g.name,
			Message: fmt.Sprintf("The agent cannot grant use of schema %s in %s, so roles AuthNull makes cannot reach its tables. Run this in that database.", g.name, name),
			SQL:     []string{"GRANT USAGE ON SCHEMA " + qid(g.name) + " TO " + login + " WITH GRANT OPTION;"}}
		if g.public {
			f.Level = "warning"
			f.Message = fmt.Sprintf("Everyone may already use schema %s in %s, so this blocks nothing today. The agent cannot grant its use itself, though: if that public access is removed later, roles AuthNull makes lose it. Run this in that database.", g.name, name)
		}
		rep.Findings = append(rep.Findings, f)
	}

	rows, err = c.Query(`SELECT n.nspname, t.relname, pg_get_userbyid(t.relowner),
		has_table_privilege(current_user, t.oid, 'SELECT WITH GRANT OPTION') AND has_table_privilege(current_user, t.oid, 'INSERT WITH GRANT OPTION')
		AND has_table_privilege(current_user, t.oid, 'UPDATE WITH GRANT OPTION') AND has_table_privilege(current_user, t.oid, 'DELETE WITH GRANT OPTION')
		FROM pg_class t JOIN pg_namespace n ON n.oid = t.relnamespace
		WHERE t.relkind IN ('r', 'p', 'v', 'm') AND ` + user + ` ORDER BY 1, 2`)
	if err != nil {
		return err
	}
	type group struct{ schema, owner string }
	missing := map[group][]string{}
	for rows.Next() {
		var schema, table, owner string
		var ok bool
		if err := rows.Scan(&schema, &table, &owner, &ok); err != nil {
			rows.Close()
			return err
		}
		rep.Checked.Tables++
		if !ok {
			g := group{schema, owner}
			missing[g] = append(missing[g], schema+"."+table)
		}
	}
	rows.Close()
	keys := make([]group, 0, len(missing))
	for g := range missing {
		keys = append(keys, g)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].schema != keys[j].schema {
			return keys[i].schema < keys[j].schema
		}
		return keys[i].owner < keys[j].owner
	})
	for _, g := range keys {
		tables := missing[g]
		shown := tables
		if len(shown) > 10 {
			shown = append(append([]string{}, shown[:10]...), fmt.Sprintf("and %d more", len(tables)-10))
		}
		s := qid(g.schema)
		rep.Findings = append(rep.Findings, permFinding{Level: "error", Area: "tables", Database: name,
			Object: strings.Join(shown, ", "),
			Message: fmt.Sprintf("The agent cannot grant rights on %d table(s) in %s owned by %s. Run these in %s as a superuser; the last line covers tables %s creates later.",
				len(tables), name, g.owner, name, g.owner),
			SQL: []string{
				"GRANT USAGE ON SCHEMA " + s + " TO " + login + " WITH GRANT OPTION;",
				"GRANT ALL ON ALL TABLES IN SCHEMA " + s + " TO " + login + " WITH GRANT OPTION;",
				"GRANT ALL ON ALL SEQUENCES IN SCHEMA " + s + " TO " + login + " WITH GRANT OPTION;",
				"ALTER DEFAULT PRIVILEGES FOR ROLE " + qid(g.owner) + " IN SCHEMA " + s + " GRANT ALL ON TABLES TO " + login + " WITH GRANT OPTION;",
			}})
	}
	return nil
}

func plural(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}
