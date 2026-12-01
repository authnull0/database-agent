package pkg

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

// AuthNull's own MySQL accounts made before they were pinned ('an_...'@'%') move to the proxy's
// address the next time the agent applies them, keeping their grants and their password.
func TestMySQLOwnAccountMovesToProxy(t *testing.T) {
	admin, cfg, dbName := mysqlTestTarget(t)
	const source, table = "agent_it_ld_src", "agent_it_ld_t"
	name, _ := BackendRoleName(dbName, source, []string{"READ"}, []string{table})
	cleanup := func() {
		mysqlDropUsers(admin, name)
		admin.Exec("DROP TABLE IF EXISTS " + table)
	}
	cleanup()
	t.Cleanup(cleanup)
	acct, _ := mysqlAccount(name, "%")
	for _, s := range []string{
		"CREATE TABLE " + table + " (id INT)",
		"CREATE USER " + acct + ` IDENTIFIED BY 'OldPassword0123456789' ATTRIBUTE '{"authnull": "policy"}'`,
		"GRANT SELECT ON " + mysqlIdent(dbName) + "." + mysqlIdent(table) + " TO " + acct,
	} {
		if _, err := admin.Exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	ph := mysqlTestProxyHost(t, admin)
	fp := newFakeProxy()
	if _, err := provisionMySQLPolicyUser(admin, fp, cfg.Host, dbName, source, []string{"READ"}, []string{table}, 7, time.Now(), time.Hour); err != nil {
		t.Fatal(err)
	}
	if hosts, _ := mysqlUserHosts(admin, name); !reflect.DeepEqual(hosts, []string{ph}) {
		t.Fatalf("hosts %v, want only the proxy's %q", hosts, ph)
	}
	want := []string{
		"GRANT SELECT ON `" + dbName + "`.`" + table + "` TO `" + name + "`@`" + ph + "`",
		"GRANT USAGE ON *.* TO `" + name + "`@`" + ph + "`",
	}
	if got := mysqlShowGrants(t, admin, name); !reflect.DeepEqual(got, want) {
		t.Errorf("grants:\n got %q\nwant %q", got, want)
	}
	if !mysqlCanLogin(t, cfg, name, fp.users[name].Password) {
		t.Error("the moved account cannot log in from the proxy with ProxySQL's password")
	}
}

// The direct-access report for a MySQL target: a managed account (in ProxySQL for this server)
// that another host can log in as is "exposed", with the statements that pin it; once pinned, it
// is "protected". A ProxySQL row whose account is gone from the server is left out. AuthNull's own
// accounts still at '%' are moved to the proxy by the check itself (they need no administrator).
func TestMySQLDirectAccessReport(t *testing.T) {
	admin, cfg, _ := mysqlTestTarget(t)
	const user, own = "agent_it_da", "an_0123456789abcdef"
	mysqlDropUsers(admin, user, own)
	t.Cleanup(func() { mysqlDropUsers(admin, user, own) })
	if _, err := admin.Exec("CREATE USER 'agent_it_da'@'%' IDENTIFIED BY 'ManagedPassword0123456789'"); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(`CREATE USER 'an_0123456789abcdef'@'%' IDENTIFIED BY 'OwnPassword0123456789' ATTRIBUTE '{"authnull": "policy"}'`); err != nil {
		t.Fatal(err)
	}
	ph := mysqlTestProxyHost(t, admin)
	now := time.Now()
	fp := newFakeProxy()
	fp.users[user] = proxyUser{Username: user, Password: "x", Comment: rotationComment(managedHost(cfg), now)}
	fp.users[own] = proxyUser{Username: own, Password: "x", Comment: rotationComment(managedHost(cfg), now)}
	fp.users["agent_it_gone"] = proxyUser{Username: "agent_it_gone", Password: "x", Comment: rotationComment(managedHost(cfg), now)}
	fp.users["agent_it_elsewhere"] = proxyUser{Username: "agent_it_elsewhere", Password: "x", Comment: rotationComment("10.9.9.9:3306", now)}

	rep := CheckMySQLDirectAccess(admin, fp, cfg, now)
	fix := "RENAME USER 'agent_it_da'@'%' TO 'agent_it_da'@'" + ph + "';"
	if rep.Status != DirectAccessExposed || !strings.Contains(rep.Detail, fix) || strings.Contains(rep.Detail, "agent_it_gone") ||
		strings.Contains(rep.Detail, "agent_it_elsewhere") {
		t.Fatalf("before: %s\n%s", rep.Status, rep.Detail)
	}
	if strings.Contains(rep.Detail, own) {
		t.Errorf("AuthNull's own account is reported instead of moved:\n%s", rep.Detail)
	}
	if hosts, _ := mysqlUserHosts(admin, own); len(hosts) != 1 || hosts[0] != ph {
		t.Errorf("own account hosts %v, want [%s]", hosts, ph)
	}
	if _, err := admin.Exec(strings.TrimSuffix(fix, ";")); err != nil {
		t.Fatal(err)
	}
	if rep := CheckMySQLDirectAccess(admin, fp, cfg, now); rep.Status != DirectAccessProtected || !strings.Contains(rep.Detail, ph) {
		t.Errorf("after: %s\n%s", rep.Status, rep.Detail)
	}
}
