package server

import (
	"log/slog"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/security"
	cedarserver "github.com/htcondor/cedar/server"
	"github.com/htcondor/golang-htcondor/authz"
)

// attrSendPrivateAttributes is the query-ad attribute (ATTR_SEND_PRIVATE_ATTRIBUTES)
// with which a client asks for the private attributes of public-table ads -- the
// Capability a schedd puts in each submitter ad, ClaimId, TransferKey, ... A C++
// negotiator sets it on its submitter and startd queries (CondorQuery::
// requestPrivateAttrs) to read the Capability it opens its session to each schedd
// from.
const attrSendPrivateAttributes = "SendPrivateAttributes"

// privateAttrLevels are the authorization levels at which a peer that asks is sent
// private attributes, as in the C++ collector (CollectorDaemon::receive_query_
// cedar_worker_thread verifies NEGOTIATOR, then ADMINISTRATOR).
var privateAttrLevels = []string{string(authz.PermNegotiator), string(authz.PermAdministrator)}

// levelPolicyCommands names, per level in privateAttrLevels, commands registered
// at that level whose negotiated security policy is the level's: the DC_NOP_<level>
// a daemon registers (daemon.Daemon.RegisterDefaultCommands), then commands the
// collector itself registers.
var levelPolicyCommands = map[string][]int{
	string(authz.PermNegotiator):    {commands.DC_NOP_NEGOTIATOR, commands.QUERY_MULTIPLE_PVT_ADS},
	string(authz.PermAdministrator): {commands.DC_NOP_ADMINISTRATOR, commands.DC_RECONFIG_FULL},
}

// privateAttrsFor reports whether a query on c with query ad queryAd is answered
// with the private attributes of public-table ads: the query ad asks for them
// and the peer is authorized for them (sendPrivateAttrs).
func privateAttrsFor(cs *cedarserver.Server, c *cedarserver.Conn, queryAd *classad.ClassAd) bool {
	return wantsPrivateAttrs(queryAd) && sendPrivateAttrs(cs, c)
}

// wantsPrivateAttrs reports whether the query ad asks for private attributes.
func wantsPrivateAttrs(queryAd *classad.ClassAd) bool {
	v, ok := queryAd.EvaluateAttrBool(attrSendPrivateAttributes)
	return ok && v
}

// sendPrivateAttrs reports whether a query on c that set SendPrivateAttributes
// is answered with the private attributes of public-table ads. As in the C++
// collector (daemonCore->Verify at NEGOTIATOR, then ADMINISTRATOR), the peer must
// hold one of privateAttrLevels: its session meets the level's security policy
// (authentication, encryption) and authorization bounding set
// (SecMan::IsAuthenticationSufficient), and cs's Authorizer -- the ALLOW_/DENY_
// policy -- admits its identity at the level. A server without an Authorizer
// sends no private attributes.
func sendPrivateAttrs(cs *cedarserver.Server, c *cedarserver.Conn) bool {
	if cs == nil || cs.Authorizer == nil || c.Negotiation == nil {
		return false
	}
	user := c.AuthorizationUser()
	for _, perm := range privateAttrLevels {
		if !c.InAuthorizationBoundingSet(perm) || !sessionMeetsPolicy(levelPolicy(cs, perm), c.Negotiation) {
			continue
		}
		if cs.Authorizer(perm, c.RemoteAddr, user) {
			slog.Debug("collector: sending private attributes", "peer", c.RemoteAddr, "user", user, "level", perm)
			return true
		}
	}
	slog.Debug("collector: private attributes requested but not authorized; filtering", "peer", c.RemoteAddr, "user", user)
	return false
}

// levelPolicy returns the security policy cs negotiates sessions at level perm
// under: that of the first of levelPolicyCommands[perm] registered at perm, else
// that of QUERY_MULTIPLE_PVT_ADS (registered at NEGOTIATOR by Register), else
// cs.SecurityConfig.
func levelPolicy(cs *cedarserver.Server, perm string) *security.SecurityConfig {
	if cs.SecurityConfigForCommand == nil {
		return cs.SecurityConfig
	}
	for _, cmd := range levelPolicyCommands[perm] {
		if perms := cs.CommandPerms(cmd); len(perms) > 0 && perms[0] == perm {
			if sc := cs.SecurityConfigForCommand(cmd); sc != nil {
				return sc
			}
		}
	}
	if sc := cs.SecurityConfigForCommand(commands.QUERY_MULTIPLE_PVT_ADS); sc != nil {
		return sc
	}
	return cs.SecurityConfig
}

// sessionMeetsPolicy reports whether the negotiated session provides what policy
// requires: authentication, and encryption when the policy requires encryption or
// integrity (cedar's AES-GCM encryption provides both), as cedar checks a reused
// session against a command's policy.
func sessionMeetsPolicy(policy *security.SecurityConfig, neg *security.SecurityNegotiation) bool {
	if policy == nil {
		return true
	}
	if policy.Authentication == security.SecurityRequired && !neg.Authentication {
		return false
	}
	if (policy.Encryption == security.SecurityRequired || policy.Integrity == security.SecurityRequired) && !neg.Encryption {
		return false
	}
	return true
}
