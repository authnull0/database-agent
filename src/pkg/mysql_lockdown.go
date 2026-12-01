package pkg

// Direct access to a MySQL target: the MySQL counterpart of directaccess.go.
//
// MFA happens at ProxySQL. A client that reaches MySQL directly as a managed account, with its
// password, never meets it. The vault makes that password long, random and known only to ProxySQL;
// MySQL must also refuse the account from anywhere but the proxy. MySQL has no pg_hba.conf: an
// account is user@host, and each host row admits the hosts it names ('%': any). So:
//
//   - AuthNull's own accounts (console users, restricted 'an_...' users; mysqlroles.go) are
//     created at the proxy's address, and an older one at '%' is moved there when the agent next
//     applies it (RENAME USER keeps its grants and password).
//   - Every managed account (its ProxySQL row names this server) is checked once per sync: a host
//     row other than the proxy's is reported, with the statements that pin the account to the
//     proxy -- RENAME when the proxy has no row yet, DROP for the rest. The customer's own accounts
//     are not changed by the agent: an administrator runs the statements.
//
// The proxy's address is the host the agent's own connection comes from, as the server sees it
// (USER()): the agent runs beside ProxySQL and reaches the same server the same way.

import (
	"database/sql"
	"fmt"
	"log"
	"strings"
	"time"
)

// mysqlProxyHost is the host this connection comes from as the server sees it.
func mysqlProxyHost(db *sql.DB) (string, error) {
	var u string
	if err := db.QueryRow("SELECT USER()").Scan(&u); err != nil {
		return "", err
	}
	i := strings.LastIndex(u, "@")
	if i < 0 || i == len(u)-1 {
		return "", fmt.Errorf("USER() %q names no host", u)
	}
	return u[i+1:], nil
}

// mysqlAccountHosts is a user name and its host rows.
type mysqlAccountHosts struct {
	User  string
	Hosts []string
}

func mysqlLoopbackHost(h string) bool {
	switch strings.ToLower(h) {
	case "localhost", "127.0.0.1", "::1":
		return true
	}
	return false
}

// mysqlHostIsProxy: the host row admits the proxy and nothing else. When the proxy is on the
// server itself, every loopback spelling is its.
func mysqlHostIsProxy(host, proxy string) bool {
	return strings.EqualFold(host, proxy) || (mysqlLoopbackHost(proxy) && mysqlLoopbackHost(host))
}

func mysqlDescribeHost(h string) string {
	switch {
	case h == "%":
		return "any address"
	case strings.ContainsAny(h, "%_/"):
		return "addresses matching '" + h + "'"
	}
	return h
}

// mysqlDirectAccessFindings: each host row that lets something other than the proxy log in, and
// the statements that pin each account to the proxy.
func mysqlDirectAccessFindings(accounts []mysqlAccountHosts, proxy string) (exposed, fixes []string) {
	for _, a := range accounts {
		var others []string
		hasProxy := false
		for _, h := range a.Hosts {
			if mysqlHostIsProxy(h, proxy) {
				hasProxy = true
			} else {
				others = append(others, h)
			}
		}
		for i, h := range others {
			acct, err := mysqlAccount(a.User, h)
			if err != nil {
				continue
			}
			exposed = append(exposed, fmt.Sprintf("%s can log in from %s without ProxySQL", acct, mysqlDescribeHost(h)))
			if !hasProxy && i == 0 {
				to, err := mysqlAccount(a.User, proxy)
				if err != nil {
					continue
				}
				fixes = append(fixes, "RENAME USER "+acct+" TO "+to+";")
			} else {
				fixes = append(fixes, "DROP USER "+acct+";")
			}
		}
	}
	return exposed, fixes
}

// mysqlOwnAccount: user is one of AuthNull's own accounts (a console user, or a restricted
// 'an_...' user), which the agent may move without an administrator.
func mysqlOwnAccount(my *sql.DB, user string) bool {
	if _, ours, err := mysqlUserState(my, user, mysqlConsoleMark); err == nil && ours {
		return true
	}
	_, ours, err := mysqlPolicyUserState(my, user)
	return err == nil && ours
}

// CheckMySQLDirectAccess reports whether anything but the proxy can log in as this server's
// managed accounts, moving AuthNull's own accounts that are still at '%' to the proxy first.
func CheckMySQLDirectAccess(my *sql.DB, proxy proxyUsers, config DBConfig, now time.Time) DirectAccessReport {
	rep := DirectAccessReport{Status: DirectAccessUnknown, CheckedAt: now.UTC()}
	users, err := proxy.List()
	if err != nil {
		rep.Detail = "could not read ProxySQL's users: " + err.Error()
		return rep
	}
	server := managedHost(config)
	var accounts []mysqlAccountHosts
	for _, u := range users {
		h, _, ok := parseRotationComment(u.Comment)
		if !ok || h != server {
			continue
		}
		hosts, err := mysqlUserHosts(my, u.Username)
		if err != nil {
			rep.Detail = fmt.Sprintf("could not read the accounts of %s: %v", u.Username, err)
			return rep
		}
		if len(hosts) == 0 {
			continue // gone from the server: nothing to log in as
		}
		// AuthNull's own account still at '%' (made before accounts were pinned): move it now
		// rather than waiting for its next job, which may never come for a policy that does not
		// change.
		if len(hosts) == 1 && hosts[0] == "%" && mysqlOwnAccount(my, u.Username) {
			if h, err := mysqlPinOwnUser(my, u.Username); err != nil {
				log.Printf("Direct access: %v", err)
			} else {
				hosts = []string{h}
			}
		}
		accounts = append(accounts, mysqlAccountHosts{User: u.Username, Hosts: hosts})
	}
	if len(accounts) == 0 {
		rep.Detail = "no managed accounts on this server yet"
		return rep
	}
	proxyHost, err := mysqlProxyHost(my)
	if err != nil {
		rep.Detail = "could not tell the proxy's address: " + err.Error()
		return rep
	}
	exposed, fixes := mysqlDirectAccessFindings(accounts, proxyHost)
	if len(exposed) == 0 {
		rep.Status = DirectAccessProtected
		rep.Detail = fmt.Sprintf("only the proxy (%s) can log in as the %d managed account(s)", proxyHost, len(accounts))
		return rep
	}
	rep.Status = DirectAccessExposed
	lines := append([]string{}, exposed...)
	lines = append(lines, "Run these on the MySQL server as an administrator, so that only the proxy ("+proxyHost+
		") can log in as these accounts. Anything else that logs in as them directly stops working: AuthNull holds their passwords.")
	lines = append(lines, fixes...)
	rep.Detail = strings.Join(lines, "\n")
	return rep
}

// CheckMySQLDirectAccessForHost is CheckDirectAccessForHost for a MySQL target.
func CheckMySQLDirectAccessForHost(my *sql.DB, config DBConfig) *DirectAccessReport {
	proxyDB, err := ConnectToProxysqlDB(config)
	if err != nil {
		rep := DirectAccessReport{Status: DirectAccessUnknown, Detail: "could not reach ProxySQL: " + err.Error(), CheckedAt: time.Now().UTC()}
		return &rep
	}
	defer proxyDB.Close()
	rep := CheckMySQLDirectAccess(my, newAdminProxy(proxyDB, config), config, time.Now())
	// Whoever can read ProxySQL's admin interface has every managed account's password.
	rep = withAdminExposure(rep, adminExposure(readAdminIfaces(proxyDB), usingDefaultAdminPassword(config)))
	if rep.Status == DirectAccessProtected {
		logDebugf("Direct access to %s: %s", managedHost(config), rep.Detail)
	} else {
		log.Printf("WARNING direct access to %s is %s:\n%s", managedHost(config), rep.Status, rep.Detail)
	}
	return &rep
}
