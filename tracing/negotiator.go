package tracing

import "go.opentelemetry.io/otel/attribute"

// Negotiator attribute keys. Like the collector's, every value is a count, a size, a
// duration, a flag or a fixed name. A submitter, its schedd or an accounting group is
// never named: a span that needs to tell submitters apart carries
// AttrNegSubmitterIndex, and one that needs to tell groups apart AttrNegGroupIndex.
// Claim ids, constraints, request ads and slot ads stay out too.
const (
	// AttrNegMode is the cycle's I/O mode: "compat" (serial) or "fast".
	AttrNegMode = attribute.Key("condor.negotiator.mode")
	// AttrNegSlots is how many slot ads a cycle, a snapshot or a check read.
	AttrNegSlots = attribute.Key("condor.negotiator.slots")
	// AttrNegSlotsTrimmed is how many slots the cycle dropped before matchmaking
	// (claimed, or still retiring).
	AttrNegSlotsTrimmed = attribute.Key("condor.negotiator.slots_trimmed")
	// AttrNegSlotsAvailable is how many slots were left to match: in a cycle, the
	// candidates after the trim; in a spin, those not yet matched when it began.
	AttrNegSlotsAvailable = attribute.Key("condor.negotiator.slots_available")
	// AttrNegClaimIDs is how many slots the snapshot holds a claim id for.
	AttrNegClaimIDs = attribute.Key("condor.negotiator.claim_ids")
	// AttrNegSubmitters is how many submitters a cycle, round, spin or group
	// assignment saw. On a cycle and a snapshot it counts submitter ads.
	AttrNegSubmitters = attribute.Key("condor.negotiator.submitters")
	// AttrNegSubmittersActive is how many distinct submitters a cycle negotiated for.
	AttrNegSubmittersActive = attribute.Key("condor.negotiator.submitters_active")
	// AttrNegSubmittersNegotiated is how many submitters a spin opened a request
	// loop for; the rest were skipped (AttrNegSubmittersSkipped).
	AttrNegSubmittersNegotiated = attribute.Key("condor.negotiator.submitters_negotiated")
	// AttrNegSubmittersSkipped is how many submitters a spin skipped without
	// fetching requests: no idle jobs, out of time, under the slot weight, or at
	// their ceiling.
	AttrNegSubmittersSkipped = attribute.Key("condor.negotiator.submitters_skipped")
	// AttrNegSubmittersFailed is how many submitter negotiations failed.
	AttrNegSubmittersFailed = attribute.Key("condor.negotiator.submitters_failed")
	// AttrNegSubmittersOutOfTime is how many submitters the cycle deadline cut off.
	AttrNegSubmittersOutOfTime = attribute.Key("condor.negotiator.submitters_out_of_time")
	// AttrNegSchedds is how many distinct schedds a cycle negotiated with.
	AttrNegSchedds = attribute.Key("condor.negotiator.schedds")
	// AttrNegScheddsOutOfTime is how many schedds the cycle deadline cut off.
	AttrNegScheddsOutOfTime = attribute.Key("condor.negotiator.schedds_out_of_time")
	// AttrNegIdleJobs is the idle jobs the submitter ads reported.
	AttrNegIdleJobs = attribute.Key("condor.negotiator.idle_jobs")
	// AttrNegRequestsFetched is how many resource requests were read from schedds.
	AttrNegRequestsFetched = attribute.Key("condor.negotiator.requests_fetched")
	// AttrNegRequestsConsidered is how many request offers went to the matchmaker.
	AttrNegRequestsConsidered = attribute.Key("condor.negotiator.requests_considered")
	// AttrNegMatches is how many matches were made.
	AttrNegMatches = attribute.Key("condor.negotiator.matches")
	// AttrNegRejections is how many requests were rejected.
	AttrNegRejections = attribute.Key("condor.negotiator.rejections")
	// AttrNegPies is how many group pies a cycle divided.
	AttrNegPies = attribute.Key("condor.negotiator.pies")
	// AttrNegSpins is how many pie spins a cycle or a round ran.
	AttrNegSpins = attribute.Key("condor.negotiator.spins")
	// AttrNegSpin is a spin's number within its round, from 1.
	AttrNegSpin = attribute.Key("condor.negotiator.spin")
	// AttrNegPie is the weighted slots a spin had to hand out when it began, and
	// AttrNegPieLeft what was left when it ended.
	AttrNegPie     = attribute.Key("condor.negotiator.pie")
	AttrNegPieLeft = attribute.Key("condor.negotiator.pie_left")
	// AttrNegFloor reports a round that negotiates only for submitters below
	// their floor.
	AttrNegFloor = attribute.Key("condor.negotiator.floor")
	// AttrNegGroups is how many accounting groups the cycle negotiated (1 on a
	// flat pool).
	AttrNegGroups = attribute.Key("condor.negotiator.groups")
	// AttrNegGroupIndex is a round's group, as its position in the group tree's
	// breadth-first order (0 is the root). Set only under group quotas.
	AttrNegGroupIndex = attribute.Key("condor.negotiator.group_index")
	// AttrNegGroupRounds is how many group negotiations the group allocation ran.
	AttrNegGroupRounds = attribute.Key("condor.negotiator.group_rounds")
	// AttrNegQuota is a round's quota in weighted slots, or the total quota the
	// group allocation divided. Unset for a flat pool, which has no quota.
	AttrNegQuota = attribute.Key("condor.negotiator.quota")
	// AttrNegAllocMS is the time the group allocation spent outside its group
	// negotiations.
	AttrNegAllocMS = attribute.Key("condor.negotiator.alloc_ms")
	// AttrNegSignificantAttrs is how many significant attributes the cycle sends
	// schedds.
	AttrNegSignificantAttrs = attribute.Key("condor.negotiator.significant_attrs")
	// AttrNegSubmitterIndex is a submitter's position among the submitters this
	// cycle negotiated, in the order the cycle first saw them; it says nothing
	// about who the submitter is and is not stable across cycles.
	AttrNegSubmitterIndex = attribute.Key("condor.negotiator.submitter_index")
	// AttrNegResult is how a submitter's NEGOTIATE round ended: done, resume,
	// error, or the reason it was skipped or cut off (see the cycle package).
	AttrNegResult = attribute.Key("condor.negotiator.result")
	// AttrNegLimit is the submitter's limit for the round, in weighted slots.
	AttrNegLimit = attribute.Key("condor.negotiator.limit")
	// AttrNegFetches is how many request batches were read from a schedd.
	AttrNegFetches = attribute.Key("condor.negotiator.fetches")
	// AttrNegBeginMS is the time to open a NEGOTIATE round: a dial and handshake,
	// or a warm socket's reuse, plus the header.
	AttrNegBeginMS = attribute.Key("condor.negotiator.begin_ms")
	// AttrNegFetchMS is the time spent reading request batches from schedds.
	AttrNegFetchMS = attribute.Key("condor.negotiator.fetch_ms")
	// AttrNegMatchMS is the time spent in the matchmaker.
	AttrNegMatchMS = attribute.Key("condor.negotiator.match_ms")
	// AttrNegSortMS, AttrNegPrefetchMS and AttrNegMatchmakingMS are a cycle's time
	// sorting submitters, opening rounds and fetching first batches, and in the
	// per-submitter request loops.
	AttrNegSortMS        = attribute.Key("condor.negotiator.sort_ms")
	AttrNegPrefetchMS    = attribute.Key("condor.negotiator.prefetch_ms")
	AttrNegMatchmakingMS = attribute.Key("condor.negotiator.matchmaking_ms")
	// AttrNegCPUMS is the process CPU time a cycle used.
	AttrNegCPUMS = attribute.Key("condor.negotiator.cpu_ms")
	// AttrNegSessions is how many NEGOTIATE rounds a prefetch opened, and
	// AttrNegSessionsFailed how many of them failed to open or to fetch.
	AttrNegSessions       = attribute.Key("condor.negotiator.sessions")
	AttrNegSessionsFailed = attribute.Key("condor.negotiator.sessions_failed")
	// AttrNegBytesSent and AttrNegBytesReceived are the bytes a NEGOTIATE round
	// or a private-ad query exchanged on its socket, frame headers included.
	AttrNegBytesSent     = attribute.Key("condor.negotiator.bytes_sent")
	AttrNegBytesReceived = attribute.Key("condor.negotiator.bytes_received")
	// AttrNegAds is how many ads the cycle published.
	AttrNegAds = attribute.Key("condor.negotiator.ads")
	// AttrNegSpansDropped is how many spans a cycle left out past its cap
	// (NEGOTIATOR_OTEL_MAX_CYCLE_SPANS); their counts are still in the totals.
	AttrNegSpansDropped = attribute.Key("condor.negotiator.spans_dropped")
)
