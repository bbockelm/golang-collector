package collector

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/htcondor/golang-htcondor/daemon"

	"github.com/bbockelm/golang-collector/store"
)

// selfAdWithdrawTimeout bounds the shutdown withdrawal of the collector's own ad,
// so an unreachable remote backend cannot hold up the exit.
const selfAdWithdrawTimeout = 10 * time.Second

// SelfAdConfig configures the Collector ad a collector publishes about itself into
// its own COLLECTOR_AD table, as the C++ condor_collector does (sendCollectorAd), so
// `condor_status -collector` lists it and monitoring reads its pool totals.
type SelfAdConfig struct {
	// Name is the ad's Name. The C++ collector uses COLLECTOR_NAME (with
	// "@<full hostname>" appended when it has no '@'), else the daemon's local
	// name, else the full hostname; SelfAdName computes that. Required.
	Name string

	// Interval is how often the ad is rebuilt and refreshed in the store
	// (COLLECTOR_UPDATE_INTERVAL, 900s in C++). The ad also advertises
	// UpdateInterval = 24 * Interval, as C++ does. Zero or negative publishes the
	// ad once, at StartBackground, and never refreshes it.
	Interval time.Duration

	// Address is the collector's command address, published as CollectorIpAddr
	// and MyAddress (bracketed). Optional: when empty, CollectorIpAddr is copied
	// from the MyAddress Fill set.
	Address string

	// Machine is the full hostname, published as Machine. Optional; Fill usually
	// sets it.
	Machine string

	// CondorAdmin, if set, is published as CondorAdmin (CONDOR_ADMIN).
	CondorAdmin string

	// Fill, if set, adds the common daemon attributes every DaemonCore ad carries
	// (CondorVersion, CondorPlatform, Machine, MyAddress, MyCurrentTime,
	// DaemonStartTime, MonitorSelf*, <SUBSYS>_ATTRS, ...) before the collector's
	// own attributes are set. A daemon passes daemon.Daemon.PublishAd. It is called
	// on every refresh, so time-varying attributes stay current.
	Fill func(ad *classad.ClassAd)
}

// SelfAdName is the C++ collector's Name for its own ad (init_classad):
// collectorName, with "@"+fqdn appended unless it already holds an '@'; else
// localName; else fqdn.
func SelfAdName(collectorName, localName, fqdn string) string {
	switch {
	case collectorName != "" && strings.Contains(collectorName, "@"):
		return collectorName
	case collectorName != "":
		return collectorName + "@" + fqdn
	case localName != "":
		return localName
	default:
		return fqdn
	}
}

// universeNames are CondorUniverseNameUcFirst for universe numbers
// 0..CONDOR_UNIVERSE_MAX-1 (condor_universe.cpp); 0 is out of range there and
// names itself "Unknown". The CurrentJobsRunning<U> / MaxJobsRunning<U>
// attributes use them as suffixes.
var universeNames = [...]string{
	"Unknown", "Standard", "Pipe", "Linda", "PVM", "Vanilla", "PVMD",
	"Scheduler", "MPI", "Grid", "Java", "Parallel", "Local", "VM",
}

// universeStats counts claimed slots by the universe of the job they run (the
// C++ CollectorUniverseStats).
type universeStats struct {
	per   [len(universeNames)]int64
	count int64
}

func (u *universeStats) accumulate(univ int64) {
	if univ >= 0 && univ < int64(len(u.per)) {
		u.per[univ]++
		u.count++
	}
}

// setMax raises each count to ref's where ref's is larger.
func (u *universeStats) setMax(ref *universeStats) {
	for i, v := range ref.per {
		if v > u.per[i] {
			u.per[i] = v
		}
	}
	if ref.count > u.count {
		u.count = ref.count
	}
}

func (u *universeStats) publish(ad *classad.ClassAd, label string) {
	for i, name := range universeNames {
		ad.InsertAttr(label+name, u.per[i])
	}
	ad.InsertAttr(label+"All", u.count)
}

// poolTotals are the counts the C++ sendCollectorAd computes by walking the
// submitter and startd tables.
type poolTotals struct {
	submitterAds     int64
	runningJobs      int64
	idleJobs         int64
	machineAds       int64
	hostsTotal       int64
	hostsClaimed     int64
	hostsUnclaimed   int64
	hostsOwner       int64
	universesRunning universeStats
}

// selfAd is the collector's own-ad publisher state.
type selfAd struct {
	cfg SelfAdConfig

	mu      sync.Mutex
	seq     int64         // UpdateSequenceNumber of the last ad built
	maxUniv universeStats // per-universe high-water marks since start (MaxJobsRunning*)
}

// totals walks the submitter and slot tables. As in C++, a submitter ad counts
// toward RunningJobs/IdleJobs only when it carries both as integers, and a slot
// counts toward the Hosts* totals only when it has a State; its JobUniverse, if
// any, counts toward CurrentJobsRunning*. Startd daemon ads, which this store
// keeps in the slot table, are not slots and are skipped.
func totals(ctx context.Context, st store.Backend) (poolTotals, error) {
	var t poolTotals
	subs, err := st.Query(ctx, store.SubmitterAd, "", 0)
	if err != nil {
		return t, err
	}
	for ad := range subs {
		t.submitterAds++
		running, ok1 := ad.EvaluateAttrInt("RunningJobs")
		idle, ok2 := ad.EvaluateAttrInt("IdleJobs")
		if ok1 && ok2 {
			t.runningJobs += running
			t.idleJobs += idle
		}
	}
	slots, err := st.Query(ctx, store.StartdAd, `MyType =!= "StartD"`, 0)
	if err != nil {
		return t, err
	}
	for ad := range slots {
		t.machineAds++
		state, ok := ad.EvaluateAttrString("State")
		if !ok {
			continue
		}
		t.hostsTotal++
		if state != "" {
			switch state[0] {
			case 'C':
				t.hostsClaimed++
			case 'U':
				t.hostsUnclaimed++
			case 'O':
				t.hostsOwner++
			}
		}
		if univ, ok := ad.EvaluateAttrInt("JobUniverse"); ok {
			t.universesRunning.accumulate(univ)
		}
	}
	return t, nil
}

// build renders the Collector ad from the store's current contents.
func (s *selfAd) build(ctx context.Context, st store.Backend) (*classad.ClassAd, error) {
	t, err := totals(ctx, st)
	if err != nil {
		return nil, err
	}

	ad := classad.New()
	// DaemonCore's common attributes: the defaults here, overridden by Fill.
	ad.InsertAttrString("CondorVersion", daemon.CondorVersion())
	ad.InsertAttrString("CondorPlatform", daemon.CondorPlatform())
	ad.InsertAttr("MyCurrentTime", time.Now().Unix())
	if s.cfg.Machine != "" {
		ad.InsertAttrString("Machine", s.cfg.Machine)
	}
	if s.cfg.Fill != nil {
		s.cfg.Fill(ad)
	}

	// init_classad.
	ad.InsertAttrString("MyType", "Collector")
	ad.InsertAttrString("Name", s.cfg.Name)
	if s.cfg.CondorAdmin != "" {
		ad.InsertAttrString("CondorAdmin", s.cfg.CondorAdmin)
	}
	if s.cfg.Address != "" {
		addr := bracket(s.cfg.Address)
		ad.InsertAttrString("MyAddress", addr)
		ad.InsertAttrString("CollectorIpAddr", addr)
	} else if addr, ok := ad.EvaluateAttrString("MyAddress"); ok && addr != "" {
		ad.InsertAttrString("CollectorIpAddr", addr)
	}
	if secs := int64(s.cfg.Interval / time.Second); secs > 0 {
		ad.InsertAttr("UpdateInterval", 24*secs)
	}

	// sendCollectorAd.
	ad.InsertAttr("RunningJobs", t.runningJobs)
	ad.InsertAttr("IdleJobs", t.idleJobs)
	ad.InsertAttr("HostsTotal", t.hostsTotal)
	ad.InsertAttr("HostsClaimed", t.hostsClaimed)
	ad.InsertAttr("HostsUnclaimed", t.hostsUnclaimed)
	ad.InsertAttr("HostsOwner", t.hostsOwner)
	ad.InsertAttr("SubmitterAds", t.submitterAds)
	ad.InsertAttr("MachineAds", t.machineAds)

	s.mu.Lock()
	s.maxUniv.setMax(&t.universesRunning)
	maxUniv := s.maxUniv
	s.seq++
	seq := s.seq
	s.mu.Unlock()
	t.universesRunning.publish(ad, "CurrentJobsRunning")
	maxUniv.publish(ad, "MaxJobsRunning")

	ad.InsertAttr("UpdateSequenceNumber", seq)
	return ad, nil
}

// publish builds the ad and writes it into the store's Collector table.
func (s *selfAd) publish(ctx context.Context, st store.Backend) error {
	ad, err := s.build(ctx, st)
	if err != nil {
		return err
	}
	return st.Update(ctx, store.CollectorAd, ad)
}

// withdraw removes the ad from the store.
func (s *selfAd) withdraw(ctx context.Context, st store.Backend) error {
	key := classad.New()
	key.InsertAttrString("Name", s.cfg.Name)
	_, err := st.Invalidate(ctx, store.CollectorAd, "", key)
	return err
}

func bracket(addr string) string {
	if strings.HasPrefix(addr, "<") {
		return addr
	}
	return "<" + addr + ">"
}

// selfAdLoop publishes the collector's own ad now and then every Interval until
// ctx is done.
func (c *Collector) selfAdLoop(ctx context.Context) {
	c.publishSelfAd(ctx)
	if c.self.cfg.Interval <= 0 {
		return
	}
	t := time.NewTicker(c.self.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.publishSelfAd(ctx)
		}
	}
}

func (c *Collector) publishSelfAd(ctx context.Context) {
	if err := c.self.publish(ctx, c.store); err != nil && ctx.Err() == nil {
		c.log.Warn("collector: publishing own collector ad failed", "error", err)
	}
}
