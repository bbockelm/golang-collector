package protocol

import (
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/htcondor/cedar/security"
)

const (
	attrCapability = "Capability" // ATTR_CAPABILITY
	attrMyAddress  = "MyAddress"  // ATTR_MY_ADDRESS

	// claimSessionDuration is the lifetime of an imported capability session
	// whose session info carries no SessionExpires
	// (matchmaker.cpp Matchmaker::SetupMatchSecurity).
	claimSessionDuration = 1200 * time.Second
	// claimSweepInterval bounds how often expired capability sessions are
	// dropped from the factory's claim cache. A schedd mints a new capability
	// with every submitter-ad update, so the cache would otherwise grow.
	claimSweepInterval = time.Minute
)

// submitterCapability returns the Capability a schedd published in the
// submitter ad, and the address its session belongs to (the ad's MyAddress,
// else scheddAddr), when match-password authentication is on
// (matchmaker.cpp Matchmaker::SetupMatchSecurity). Both are "" otherwise.
func (f *Factory) submitterCapability(ad *classad.ClassAd, scheddAddr string) (capability, peer string) {
	if !f.matchPassword || ad == nil {
		return "", ""
	}
	capability, ok := ad.EvaluateAttrString(attrCapability)
	if !ok || capability == "" {
		return "", ""
	}
	peer, ok = ad.EvaluateAttrString(attrMyAddress)
	if !ok || peer == "" {
		peer = scheddAddr
	}
	return capability, peer
}

// importCapability registers the security session a schedd's capability
// describes, as the negotiator's client side of it (CLIENT_PERM, AUTH_METHOD_MATCH,
// peer SUBMIT_SIDE_MATCHSESSION_FQU: matchmaker.cpp
// Matchmaker::SetupMatchSecurity), and returns its session id. Importing the
// same capability again finds the session already registered.
func (f *Factory) importCapability(capability, peer string) (string, error) {
	f.sweepClaims()
	return security.ImportClaimSession(f.claims, capability, security.ClaimSessionOptions{
		PeerAddr: peer,
		PeerFQU:  security.SubmitSideMatchSessionFQU,
		Duration: claimSessionDuration,
	})
}

func (f *Factory) sweepClaims() {
	f.claimsMu.Lock()
	defer f.claimsMu.Unlock()
	now := time.Now()
	if now.Sub(f.lastSweep) < claimSweepInterval {
		return
	}
	f.lastSweep = now
	f.claims.InvalidateExpired()
}

// publicClaimID is the loggable part of a claim id: everything before the
// secret, then "#..." (ClaimIdParser::publicClaimId).
func publicClaimID(claim string) string {
	i := strings.LastIndex(claim, "#")
	if i < 0 {
		return ""
	}
	return claim[:i] + "#..."
}

// capIncarnation identifies the schedd process that minted a capability: its
// session id "<sinful>#<startup time>#<sequence>" without the sequence
// (schedd.cpp Scheduler::SetupNegotiatorSession). The sequence advances with
// every submitter-ad update; the startup time changes only when the schedd
// restarts. "" for no capability.
func capIncarnation(capability string) string {
	i := strings.LastIndex(capability, "#")
	if i < 0 {
		return ""
	}
	sid := capability[:i]
	j := strings.LastIndex(sid, "#")
	if j < 0 {
		return ""
	}
	return sid[:j]
}
