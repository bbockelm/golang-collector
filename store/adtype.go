// Package store is the core of the Go collector: a set of ClassAd tables (one
// per ad type) built on the classad collections engine, with the collector's
// update / query / invalidate / expire semantics layered on top.
package store

import "strings"

// AdType identifies one collector table. The values mirror the roles of the
// C++ collector's per-type hash tables; queries and updates are routed to the
// table matching their command.
type AdType int

const (
	AnyAd AdType = iota // query-only: search every table
	StartdAd
	StartdPvtAd
	ScheddAd
	MasterAd
	SubmitterAd
	CollectorAd
	NegotiatorAd
	LicenseAd
	StorageAd
	CkptSrvrAd
	AccountingAd
	GridAd
	HadAd
	GenericAd
	numAdTypes
)

// myType is the ATTR_MY_TYPE string the collector associates with each table,
// e.g. what a GENERIC query's TargetType matches and what an ad advertises.
var myType = map[AdType]string{
	StartdAd:     "Machine",
	StartdPvtAd:  "Machine",
	ScheddAd:     "Scheduler",
	MasterAd:     "DaemonMaster",
	SubmitterAd:  "Submitter",
	CollectorAd:  "Collector",
	NegotiatorAd: "Negotiator",
	LicenseAd:    "License",
	StorageAd:    "Storage",
	CkptSrvrAd:   "CkptServer",
	AccountingAd: "Accounting",
	GridAd:       "Grid",
	HadAd:        "HAD",
	GenericAd:    "Generic",
}

var adTypeName = map[AdType]string{
	AnyAd: "Any", StartdAd: "Startd", StartdPvtAd: "StartdPvt", ScheddAd: "Schedd",
	MasterAd: "Master", SubmitterAd: "Submitter", CollectorAd: "Collector",
	NegotiatorAd: "Negotiator", LicenseAd: "License", StorageAd: "Storage",
	CkptSrvrAd: "CkptSrvr", AccountingAd: "Accounting", GridAd: "Grid",
	HadAd: "HAD", GenericAd: "Generic",
}

// targetToAd maps a QUERY target-type string (ATTR_TARGET_TYPE / a
// QUERY_MULTIPLE sub-target) to the public table it selects. "Machine", "Slot"
// and "StartD" (startd daemon ads, stored with the slot ads) resolve
// to the public StartdAd table (the private table is reached only via the
// dedicated QUERY_STARTD_PVT_ADS command); "StartdPvt" is accepted for a caller
// that explicitly targets the private table in a multi-query.
var targetToAd = map[string]AdType{
	"Machine":      StartdAd,
	"Slot":         StartdAd,
	"StartD":       StartdAd, // startd daemon ads, selected by MyType (server.startdTableConstraint)
	"StartdPvt":    StartdPvtAd,
	"Scheduler":    ScheddAd,
	"DaemonMaster": MasterAd,
	"Submitter":    SubmitterAd,
	"Collector":    CollectorAd,
	"Negotiator":   NegotiatorAd,
	"License":      LicenseAd,
	"Storage":      StorageAd,
	"CkptServer":   CkptSrvrAd,
	"Accounting":   AccountingAd,
	"Grid":         GridAd,
	"HAD":          HadAd,
	"Generic":      GenericAd,
}

// AdTypeForTarget resolves a QUERY target-type string to the table it selects.
func AdTypeForTarget(name string) (AdType, bool) {
	t, ok := targetToAd[name]
	return t, ok
}

// AdTypeByName resolves a watch ad-type name to a storage table. It accepts a
// query target-type ("Machine", "Scheduler", ...), the short table name
// ("Startd", "Schedd", ...), or that name with an "Ad" suffix ("StartdAd").
func AdTypeByName(name string) (AdType, bool) {
	if t, ok := targetToAd[name]; ok {
		return t, true
	}
	for t := AnyAd + 1; t < numAdTypes; t++ {
		n := adTypeName[t]
		if n != "" && (strings.EqualFold(n, name) || strings.EqualFold(n+"Ad", name)) {
			return t, true
		}
	}
	return AnyAd, false
}

// MyType returns the ATTR_MY_TYPE string for a table, or "" if it has none.
func (t AdType) MyType() string { return myType[t] }

// String returns a short human-readable name for the table.
func (t AdType) String() string {
	if n, ok := adTypeName[t]; ok {
		return n
	}
	return "AdType(?)"
}
