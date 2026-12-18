// Load generator and consistency check for a raftd cluster
// go run ./cmd/raftbench --addr=localhost:8081,localhost:8082,localhost:8083 --c=16 --d=10s --verify
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

func main() {
	addrs := flag.String("addr", "localhost:8081", "comma separated HTTP addresses of the nodes")
	conc := flag.Int("c", 16, "concurrent clients")
	dur := flag.Duration("d", 10*time.Second, "how long to run")
	keys := flag.Int("keys", 1000, "number of distinct keys")
	size := flag.Int("value-size", 16, "value size in bytes")
	verify := flag.Bool("verify", false, "after the run, check every node has every acked write")
	jsonOut := flag.String("json", "", "also write the results to this file as JSON")
	flag.Parse()

	client := &http.Client{
		Timeout:   10 * time.Second, // longer than raftd's 5s commit timeout
		Transport: &http.Transport{MaxIdleConnsPerHost: *conc},
	}
	t := &target{client: client, seeds: strings.Split(*addrs, ",")}
	if err := t.refresh(""); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("leader at %s, %d clients for %s\n", t.get(), *conc, *dur)

	pad := strings.Repeat("x", *size)
	keysPer := max(1, *keys / *conc) // each client owns its keys, so writes to a key are ordered
	deadline := time.Now().Add(*dur)
	var (
		mu       sync.Mutex
		lat      []time.Duration
		errs     int
		wg       sync.WaitGroup
		status   = map[int]int{}
		allowed  = map[string][]string{} // key -> values a node may hold
		failover time.Duration           // longest gap between successful writes
	)
	start := time.Now()
	for w := range *conc {
		wg.Go(func() {
			var mine []time.Duration
			myErrs := 0
			myStatus := map[int]int{}
			myAllowed := map[string][]string{}
			lastOK, myGap := time.Now(), time.Duration(0)
			for i := 0; time.Now().Before(deadline); i++ {
				key := fmt.Sprintf("c%d-k%d", w, i%keysPer)
				value := fmt.Sprintf("%d-%d-%s", w, i, pad)
				if _, seen := myAllowed[key]; !seen {
					myAllowed[key] = []string{""} // missing
				}
				addr := t.get()
				req, _ := http.NewRequest(http.MethodPut, "http://"+addr+"/kv/"+key, bytes.NewReader([]byte(value)))
				begin := time.Now()
				resp, err := client.Do(req) // follows the 307 if leadership moved
				if err != nil {
					// may or may not have committed
					myAllowed[key] = append(myAllowed[key], value)
					myErrs++
					time.Sleep(50 * time.Millisecond)
					t.refresh(addr) // leader is probably down
					continue
				}
				resp.Body.Close()
				if resp.StatusCode != http.StatusNoContent {
					if resp.StatusCode == http.StatusGatewayTimeout { // may or may not have committed
						myAllowed[key] = append(myAllowed[key], value)
					}
					myStatus[resp.StatusCode]++
					time.Sleep(50 * time.Millisecond)
					continue
				}
				// acked, so older values are no longer allowed
				myAllowed[key] = []string{value}
				now := time.Now()
				mine = append(mine, now.Sub(begin))
				myGap = max(myGap, now.Sub(lastOK))
				lastOK = now
			}
			mu.Lock()
			lat = append(lat, mine...)
			errs += myErrs
			for k, v := range myStatus {
				status[k] += v
			}
			for k, v := range myAllowed {
				allowed[k] = v
			}
			failover = max(failover, myGap)
			mu.Unlock()
		})
	}
	wg.Wait()
	elapsed := time.Since(start)

	if len(lat) == 0 {
		log.Fatalf("no successful writes (errors %d, statuses %v)", errs, status)
	}
	slices.Sort(lat)
	pct := func(p float64) time.Duration { return lat[int(float64(len(lat)-1)*p)] }
	fmt.Printf("writes:     %d ok, %d errors, other statuses %v\n", len(lat), errs, status)
	fmt.Printf("throughput: %.0f writes/s\n", float64(len(lat))/elapsed.Seconds())
	fmt.Printf("latency:    p50 %v  p90 %v  p99 %v  max %v\n",
		pct(0.50).Round(time.Microsecond), pct(0.90).Round(time.Microsecond),
		pct(0.99).Round(time.Microsecond), lat[len(lat)-1].Round(time.Microsecond))
	fmt.Printf("longest gap between writes: %v\n", failover.Round(time.Millisecond))

	res := result{
		Clients:      *conc,
		DurationSec:  elapsed.Seconds(),
		WritesOK:     len(lat),
		Errors:       errs,
		Statuses:     status,
		WritesPerSec: float64(len(lat)) / elapsed.Seconds(),
		LatencyMs: latency{
			P50: ms(pct(0.50)), P90: ms(pct(0.90)), P99: ms(pct(0.99)), Max: ms(lat[len(lat)-1]),
		},
		LongestGapMs: ms(failover),
	}
	if *verify {
		v := check(client, t.seeds, allowed)
		res.Verify = &v
	}
	if *jsonOut != "" {
		out, _ := json.MarshalIndent(res, "", "  ")
		if err := os.WriteFile(*jsonOut, append(out, '\n'), 0o644); err != nil {
			log.Fatal(err)
		}
	}
	if res.Verify != nil && !res.Verify.Consistent {
		os.Exit(1)
	}
}

type result struct {
	Clients      int           `json:"clients"`
	DurationSec  float64       `json:"duration_sec"`
	WritesOK     int           `json:"writes_ok"`
	Errors       int           `json:"errors"`
	Statuses     map[int]int   `json:"other_statuses"`
	WritesPerSec float64       `json:"writes_per_sec"`
	LatencyMs    latency       `json:"latency_ms"`
	LongestGapMs float64       `json:"longest_gap_ms"`
	Verify       *verifyResult `json:"verify,omitempty"`
}

type latency struct {
	P50 float64 `json:"p50"`
	P90 float64 `json:"p90"`
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
}

type verifyResult struct {
	Consistent  bool     `json:"consistent"`
	Keys        int      `json:"keys"`
	BadKeys     int      `json:"bad_keys"`
	LiveNodes   int      `json:"live_nodes"`
	Unreachable []string `json:"unreachable"`
	CatchUpMs   float64  `json:"catch_up_ms"` // until every live node had the same commit index
	CaughtUp    bool     `json:"caught_up"`
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// every live node must agree on every key, with a value the client allows
func check(client *http.Client, nodes []string, allowed map[string][]string) verifyResult {
	var live, unreachable []string
	for _, n := range nodes {
		var err error
		for try := 0; try < 3; try++ {
			var resp *http.Response
			if resp, err = client.Get("http://" + n + "/status"); err == nil {
				resp.Body.Close()
				live = append(live, n)
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		if err != nil {
			fmt.Printf("  %s unreachable: %v\n", n, err)
			unreachable = append(unreachable, n)
		}
	}
	// wait for followers to catch up first, so a mismatch means divergence, not lag
	start := time.Now()
	caughtUp := false
	for time.Since(start) < 60*time.Second {
		if commitIndexesEqual(client, live) {
			caughtUp = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	catchUp := time.Since(start)
	fmt.Printf("catch up:   %v (all nodes same commit index: %v)\n", catchUp.Round(time.Millisecond), caughtUp)

	bad := 0
	for key, ok := range allowed {
		var vals []string
		// followers can lag a little behind the leader
		for try := 0; try < 50; try++ {
			vals = vals[:0]
			for _, n := range live {
				v, err := read(client, n, key)
				if err != nil {
					log.Fatalf("read %s from %s: %v", key, n, err)
				}
				vals = append(vals, v)
			}
			if !slices.ContainsFunc(vals, func(v string) bool { return v != vals[0] }) && slices.Contains(ok, vals[0]) {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if slices.ContainsFunc(vals, func(v string) bool { return v != vals[0] }) || !slices.Contains(ok, vals[0]) {
			bad++
			if bad <= 5 {
				fmt.Printf("  %s: nodes have %q, allowed %q\n", key, vals, ok)
			}
		}
	}
	res := verifyResult{Consistent: bad == 0, Keys: len(allowed), BadKeys: bad, LiveNodes: len(live), Unreachable: unreachable,
		CatchUpMs: ms(catchUp), CaughtUp: caughtUp}
	if bad > 0 {
		fmt.Printf("verify:     FAILED, %d of %d keys wrong on %d nodes\n", bad, len(allowed), len(live))
		return res
	}
	fmt.Printf("verify:     ok, %d keys identical on %d live nodes, no acked write lost\n", len(allowed), len(live))
	return res
}

func commitIndexesEqual(client *http.Client, nodes []string) bool {
	var first uint64
	for i, n := range nodes {
		resp, err := client.Get("http://" + n + "/status")
		if err != nil {
			return false
		}
		var st struct {
			CommitIndex uint64 `json:"commitIndex"`
		}
		err = json.NewDecoder(resp.Body).Decode(&st)
		resp.Body.Close()
		if err != nil {
			return false
		}
		if i == 0 {
			first = st.CommitIndex
		} else if st.CommitIndex != first {
			return false
		}
	}
	return true
}

// "" if the key is missing
func read(client *http.Client, node, key string) (string, error) {
	resp, err := client.Get("http://" + node + "/kv/" + key)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	switch {
	case err != nil:
		return "", err
	case resp.StatusCode == http.StatusNotFound:
		return "", nil
	case resp.StatusCode != http.StatusOK:
		return "", fmt.Errorf("status %s", resp.Status)
	}
	return string(body), nil
}

// current leader address, shared by all clients
type target struct {
	client *http.Client
	seeds  []string
	mu     sync.Mutex
	addr   string
}

func (t *target) get() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.addr
}

// finds the leader again unless another client already moved off failed
func (t *target) refresh(failed string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.addr != failed {
		return nil
	}
	var lastErr error
	for range 3 {
		for _, seed := range t.seeds {
			if seed == failed {
				continue
			}
			addr, err := findLeader(t.client, seed)
			if err == nil {
				t.addr = addr
				return nil
			}
			lastErr = err
		}
	}
	return lastErr
}

// sends one write without following redirects to find the leader
func findLeader(client *http.Client, addr string) (string, error) {
	noFollow := *client
	noFollow.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	for range 50 {
		resp, err := noFollow.Do(probe(addr))
		if err != nil {
			return "", err
		}
		resp.Body.Close()
		switch resp.StatusCode {
		case http.StatusNoContent:
			return addr, nil
		case http.StatusTemporaryRedirect:
			loc, err := url.Parse(resp.Header.Get("Location"))
			if err != nil {
				return "", err
			}
			addr = loc.Host
		case http.StatusServiceUnavailable: // election in progress
			time.Sleep(200 * time.Millisecond)
		default:
			return "", fmt.Errorf("%s: unexpected status %s", addr, resp.Status)
		}
	}
	return "", errors.New("no leader found")
}

func probe(addr string) *http.Request {
	req, err := http.NewRequest(http.MethodPut, "http://"+addr+"/kv/raftbench", strings.NewReader("probe"))
	if err != nil {
		log.Fatal(err)
	}
	return req
}
