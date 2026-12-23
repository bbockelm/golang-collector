// Package htcdb locates and dials an HTCondorDB (htcondordb) daemon over CEDAR for
// the daemons in this module that keep state in one: the collector's ad store
// (COLLECTOR_STORE = db) and the negotiator's accountant (ACCOUNTANT_STORE = db).
package htcdb

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/dbrpc"
	cedarclient "github.com/htcondor/cedar/client"
	"github.com/htcondor/cedar/security"
	htcondor "github.com/htcondor/golang-htcondor"
	"github.com/htcondor/golang-htcondor/config"
)

// SessionCommand is htcondordb's DBSession CEDAR command (command.DBSession =
// TRANSFERD_BASE 74000): the multiplexed dbrpc session. Defined here to avoid a
// dependency on the htcondordb daemon module for one protocol constant.
const SessionCommand = 74000

// Dial returns a dial function for a dbrpc client: each call opens a fresh
// authenticated CEDAR DBSession to the database and wraps its stream as a dbrpc
// MsgConn whose Close also closes the CEDAR connection. resolve yields the
// database's current address and is called on every (re)connect, so a database
// restart -- which changes its shared-port address -- is picked up on the next
// reconnect (see AddrResolver). The client authenticates (PREFERRED) so it maps
// to a privileged identity.
func Dial(cfg *config.Config, resolve func() (string, error)) func(context.Context) (dbrpc.MsgConn, error) {
	return func(ctx context.Context) (dbrpc.MsgConn, error) {
		addr, err := resolve()
		if err != nil {
			return nil, fmt.Errorf("connect to database: %w", err)
		}
		sec, err := htcondor.GetSecurityConfig(cfg, SessionCommand, "CLIENT")
		if err != nil {
			return nil, fmt.Errorf("building db-session security config: %w", err)
		}
		sec.Command = SessionCommand
		if sec.Authentication == security.SecurityOptional {
			sec.Authentication = security.SecurityPreferred
		}
		connCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		cl, err := cedarclient.ConnectAndAuthenticate(connCtx, addr, sec)
		if err != nil {
			return nil, fmt.Errorf("connecting to remote database %s: %w", addr, err)
		}
		return &closingMsgConn{MsgConn: dbrpc.NewCedarConn(ctx, cl.GetStream()), also: cl.Close}, nil
	}
}

// AddrResolver builds the database address resolver, plus a description of its
// source for the startup log. Precedence:
//   - hostKnob (e.g. COLLECTOR_DB_HOST), if set, is a static address.
//   - Otherwise the address is read from an address file on every call, so a
//     restarted database (new shared-port address) is reconnected automatically.
//     The path is fileKnob (e.g. COLLECTOR_DB_ADDRESS_FILE) if set, else
//     HTCONDORDB_ADDRESS_FILE, else $(LOG)/.htcondordb_address (AddressFilePath).
func AddrResolver(cfg *config.Config, hostKnob, fileKnob string) (func() (string, error), string, error) {
	if host, ok := cfg.Get(hostKnob); ok && strings.TrimSpace(host) != "" {
		h := strings.TrimSpace(host)
		return func() (string, error) { return h, nil }, hostKnob, nil
	}
	path := AddressFilePath(cfg, fileKnob)
	if path == "" {
		return nil, "", fmt.Errorf("the database needs %s or a resolvable address file "+
			"(set %s, HTCONDORDB_ADDRESS_FILE, or LOG so $(LOG)/.htcondordb_address can be found)", hostKnob, fileKnob)
	}
	return htcondor.FileAddressResolver(path), "address file " + path, nil
}

// AddressFilePath resolves the path to htcondordb's address file: fileKnob if set,
// else htcondordb's own convention via htcondor.AddressFilePath --
// HTCONDORDB_ADDRESS_FILE, else $(LOG)/.htcondordb_address. Empty when none of
// those resolve.
func AddressFilePath(cfg *config.Config, fileKnob string) string {
	if p, ok := cfg.Get(fileKnob); ok && strings.TrimSpace(p) != "" {
		return strings.TrimSpace(p)
	}
	return htcondor.AddressFilePath(cfg, "HTCONDORDB")
}

// closingMsgConn augments a dbrpc MsgConn's Close to also tear down the CEDAR
// connection the stream rides on.
type closingMsgConn struct {
	dbrpc.MsgConn
	also func() error
}

func (c *closingMsgConn) Close() error {
	err := c.MsgConn.Close()
	if c.also != nil {
		_ = c.also()
	}
	return err
}
