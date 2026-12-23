package cycle

import (
	"fmt"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
)

// realisticSlot builds a slot ad shaped like a production startd ad: ~150
// literal attributes and ~25 policy expressions, with Requirements reaching job
// references only through START and WithinResourceLimits.
func realisticSlot(i int) *classad.ClassAd {
	ad := classad.New()
	for j := 0; j < 150; j++ {
		if j%2 == 0 {
			ad.InsertAttr(fmt.Sprintf("LiteralInt%d", j), int64(i+j))
		} else {
			ad.InsertAttrString(fmt.Sprintf("LiteralStr%d", j), fmt.Sprintf("value-%d-%d", i, j))
		}
	}
	exprs := map[string]string{
		"Requirements":              "START && IsValidCheckpointPlatform && WithinResourceLimits",
		"START":                     "(TARGET.Owner =!= \"blocked\") && (TARGET.ProjectName =!= undefined) && MY.LiteralInt0 > 0",
		"IsValidCheckpointPlatform": "(TARGET.JobUniverse =!= 1 || ((MY.CheckpointPlatform =!= undefined) && ((TARGET.LastCheckpointPlatform =?= MY.CheckpointPlatform) || (TARGET.NumCkpts == 0))))",
		"WithinResourceLimits":      "(MY.Cpus > 0 && TARGET.RequestCpus <= MY.Cpus && TARGET.RequestMemory <= MY.Memory && TARGET.RequestDisk <= MY.Disk)",
		"Rank":                      "0",
		"Cpus":                      "8",
		"Memory":                    "32768",
		"Disk":                      "1000000",
		"CheckpointPlatform":        "\"LINUX X86_64\"",
	}
	for j := 0; j < 16; j++ {
		exprs[fmt.Sprintf("PolicyExpr%d", j)] = fmt.Sprintf("ifThenElse(TARGET.JobAttr%d =?= undefined, MY.LiteralInt%d, MY.LiteralInt%d * 2)", j%5, 2*j, 2*j+2)
	}
	for name, text := range exprs {
		e, err := classad.ParseExpr(text)
		if err != nil {
			panic(err)
		}
		ad.InsertExpr(name, e)
	}
	return ad
}

func BenchmarkSignificantAttrs(b *testing.B) {
	for _, n := range []int{10_000, 100_000} {
		slots := make([]*classad.ClassAd, n)
		for i := range slots {
			slots[i] = realisticSlot(i)
		}
		b.Run(fmt.Sprintf("slots=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				computeSignificantAttrs(slots, sigAttrInputs{})
			}
		})
	}
}
