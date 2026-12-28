package byteslabs3

import (
	"fmt"
	"math/bits"
	"strconv"
	"strings"

	"github.com/slawomir-pryczek/HSServer/handler_socket2/hscommon"
)

// GetStatus renders the pool state for the status page. It only does atomic
// loads, so it never blocks allocations; numbers can be slightly out of sync.
func GetStatus() (string, string) {
	ret := "<pre>"
	ret += fmt.Sprintf("Slab Allocator v3. Page Size: %d x %d Pages = %d bytes per Shard. %d Shards.\n",
		pageSize, pagesPerShard, pageSize*pagesPerShard, numShards)
	ret += "In Use - Pages checked out right now, including pages kept by ReleaseWarm()\n"
	ret += "Checkouts / Returns - Pages taken from / given back to the shard, since start\n"
	ret += "Spills - Allocator already had pages, but needed to check out more\n"
	ret += "OOM - No room in the shard or request too big, we're using system allocator instead (all shards)\n"
	ret += ". - Page is FREE; F - Page is IN USE\n"
	ret += "</pre>"

	ret += "<style>"
	ret += ".salloc3 td:nth-child(5) span {color: #666633}\n"
	ret += ".salloc3 thead td:nth-child(5) {background:#dddd88}\n"
	ret += "</style>"

	tg := hscommon.NewTableGen("#", "In Use", "Checkouts", "Returns", "<span>Spills</span>", "Pages")
	tg.SetClass("tab salloc3")

	in_use := 0
	var checkouts, returns, spills uint64
	for k := range shards {
		sh := &shards[k]
		used, c, r, s := sh.used.Load(), sh.checkouts.Load(), sh.returns.Load(), sh.spills.Load()
		n := bits.OnesCount64(used)
		in_use += n
		checkouts += c
		returns += r
		spills += s

		pages := [pagesPerShard]byte{}
		for i := range pages {
			pages[i] = '.'
			if used>>uint(i)&1 != 0 {
				pages[i] = 'F'
			}
		}

		tg.AddRow(strconv.Itoa(k), usage(n, pagesPerShard), fmt.Sprint(c), fmt.Sprint(r),
			fmt.Sprintf("<span>%d</span>", s), "<pre>"+string(pages[:])+"</pre>")
	}
	tg.AddRow("Total", usage(in_use, numShards*pagesPerShard), fmt.Sprint(checkouts), fmt.Sprint(returns),
		fmt.Sprintf("<span>%d</span>", spills), fmt.Sprintf("OOM: %d", statOOM.Load()))

	return "Slab Allocator v3", ret + tg.Render()
}

// GetStatusStr is the plain text version of GetStatus.
func GetStatusStr() string {
	ret := []string{"====="}
	in_use := 0
	var checkouts, returns, spills uint64
	for k := range shards {
		sh := &shards[k]
		n, c, r, s := bits.OnesCount64(sh.used.Load()), sh.checkouts.Load(), sh.returns.Load(), sh.spills.Load()
		in_use += n
		checkouts += c
		returns += r
		spills += s
		ret = append(ret, fmt.Sprintf("%d In Use: %s Checkouts: %d Returns: %d Spills: %d",
			k, usage(n, pagesPerShard), c, r, s))
	}
	ret = append(ret, fmt.Sprintf("=Totals ... In Use: %s Checkouts: %d Returns: %d Spills: %d OOM: %d\n",
		usage(in_use, numShards*pagesPerShard), checkouts, returns, spills, statOOM.Load()))
	return strings.Join(ret, "\n")
}

func usage(used, total int) string {
	return fmt.Sprintf("%d/%d (%.1f%%)", used, total, float64(used)*100/float64(total))
}
