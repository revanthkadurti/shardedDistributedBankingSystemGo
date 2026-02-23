package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	proto "two_pc/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	numClusters     = 3
	nodesPerCluster = 3
	basePort        = 50051
	numKeys         = 9000
	assignmentFile  = "reshard.json"
)

type TxEdge struct {
	A, B int32
}

var (
	nodePorts   map[int32]string
	nodeClients = make(map[int32]proto.PaxosNodeClient)
	histMu sync.Mutex 

	clusterLeaders map[int]int32
	leaderHints    map[int]int32 
	leaderMu       sync.RWMutex
	liveStatus     = make(map[int32]bool) 

	keyShard []int

	txEdges []TxEdge
	keyFreq = make(map[int32]int)

	lastPerf   *perfStats
	mainReader *bufio.Reader
)



const bench1 = "testdata/bench1.csv"
const bench2 = "testdata/bench2.csv"
const bench3 = "testdata/bench3.csv"
const amiriCSV = "testdata/CSE535-F25-Project-3-Testcases.csv"

type perfStats struct {
	ops           int
	success       int
	failed        int
	intraShard    int
	crossShard    int
	readOnly      int
	throughput    float64
	avgMs         float64
	duration      time.Duration
}

func shardFor(id int32) int {
	if id < 1 || int(id) > numKeys {
		return 0
	}
	return keyShard[id]
}

func getNodesInShard(shard int) []int32 {
	var nodes []int32
	if shard < 1 || shard > numClusters {
		return nodes
	}

	startID := int32((shard-1)*nodesPerCluster + 1)
	for i := 0; i < nodesPerCluster; i++ {
		id := startID + int32(i)
		if liveStatus[id] {
			nodes = append(nodes, id)
		}
	}
	return nodes
}

func recordHistory(senderID, receiverID int32) {
	if senderID == 0 || receiverID == 0 {
		return
	}
	histMu.Lock()
	defer histMu.Unlock()
	txEdges = append(txEdges, TxEdge{A: senderID, B: receiverID})
	keyFreq[senderID]++
	keyFreq[receiverID]++
}

func initLeaderHints() {
	leaderMu.Lock()
	defer leaderMu.Unlock()

	leaderHints = make(map[int]int32)
	for c, lid := range clusterLeaders {
		leaderHints[c] = lid
	}
}

func setLeaderHint(cluster int, leader int32) {
	if cluster == 0 || leader == 0 {
		return
	}
	leaderMu.Lock()
	leaderHints[cluster] = leader
	leaderMu.Unlock()
}

func getLeaderHint(cluster int) int32 {
	leaderMu.RLock()
	defer leaderMu.RUnlock()
	return leaderHints[cluster]
}

type TransactionSet struct {
	SetNumber  int
	Operations []string
	LiveNodes  map[int32]bool
}

func initTopologyAndSharding() {
	nodePorts = make(map[int32]string)
	clusterLeaders = make(map[int]int32)
	leaderHints = make(map[int]int32)

	var id int32 = 1
	for c := 1; c <= numClusters; c++ {
		for n := 0; n < nodesPerCluster; n++ {
			port := fmt.Sprintf(":%d", basePort+int(id)-1)
			nodePorts[id] = port
			if n == 0 {
				clusterLeaders[c] = id
				leaderHints[c] = id
			}
			id++
		}
	}
	initDefaultAssignment()
}

func initDefaultAssignment() {
	keyShard = make([]int, numKeys+1)
	f, err := os.Open(assignmentFile)
	if err == nil {
		defer f.Close()
		var m map[int]int
		dec := json.NewDecoder(f)
		if err := dec.Decode(&m); err == nil {
			for id, shard := range m {
				if id >= 1 && id <= numKeys && shard >= 1 && shard <= numClusters {
					keyShard[id] = shard
				}
			}
		}
	}
	per := numKeys / numClusters
	extra := numKeys % numClusters
	key := 1
	for c := 1; c <= numClusters; c++ {
		size := per
		if c <= extra {
			size++
		}
		for i := 0; i < size && key <= numKeys; i++ {
			if keyShard[key] == 0 {
				keyShard[key] = c
			}
			key++
		}
	}
}

func main() {
	rand.New(rand.NewSource(time.Now().UnixNano()))
	log.Println("Welcome to Multi Paxos Implementation")
	if _, err := os.Stat(assignmentFile); err == nil {
        if err := os.Remove(assignmentFile); err != nil {
            log.Printf("Warning: could not remove stale %s: %v", assignmentFile, err)
        } else {
            log.Printf("Removed stale %s to ensure clean startup.", assignmentFile)
        }
    }
	initTopologyAndSharding() 
	connectToNodes()
	initLeaderHints()

	mainReader = bufio.NewReader(os.Stdin)
	pauseAllNodes()

	testCases, err := loadTestCases(bench3)
	if err != nil {
		log.Fatalf("Failed to load test cases: %v", err)
	}
	log.Printf("Successfully loaded %d test sets.", len(testCases))

	currentSetIndex := 0

	for {
		mainReader.Reset(os.Stdin)
		printMenu()
		input, _ := mainReader.ReadString('\n')
		choice := strings.TrimSpace(input)

		switch choice {
		case "1":
			if currentSetIndex >= len(testCases) {
				log.Println("All test cases have been executed.")
				continue
			}
			resetAllNodes()
			executeTestSet(testCases[currentSetIndex])
			currentSetIndex++
		case "2":
			printView()
		case "3":
			printBalance(mainReader)
		case "4":
			printPerformance()
		case "5":
			printReshard()
		case "6":
			fmt.Print("Enter transaction set number: ")
			line, _ := mainReader.ReadString('\n')
			numStr := strings.TrimSpace(line)
			if numStr == "" {
				log.Println("No set number provided.")
				continue
			}
			setNum, err := strconv.Atoi(numStr)
			if err != nil || setNum < 1 || setNum > len(testCases) {
				log.Println("Invalid set number.")
				continue
			}

			resetAllNodes()
			executeTestSet(testCases[setNum-1])
		case "7":
			log.Println("Exiting runner.")
			return
		default:
			log.Println("Invalid option. Please try again.")
		}
	}
}

func printMenu() {
	fmt.Println("\n=====================================")
	fmt.Println("           PAXOS RUNNER MENU         ")
	fmt.Println("-------------------------------------")
	fmt.Println("1. Execute Next Transaction Set")
	fmt.Println("2. PrintView (Cluster-wide)")
	fmt.Println("3. PrintBalance (ID)")
	fmt.Println("4. Performance (last set)")
	fmt.Println("5. PrintReshard")
	fmt.Println("6. Execute Specific Transaction Set")
	fmt.Println("7. Exit")
	fmt.Println("=====================================")
	fmt.Print("Enter your choice: ")
}
func executeTestSet(tc TransactionSet) {
	log.Printf("--- EXECUTING SET %d ---", tc.SetNumber)
	histMu.Lock()
    txEdges = nil
    keyFreq = make(map[int32]int)
    histMu.Unlock()
	setupNodeStatesForSet(tc.LiveNodes)
	var (
		mu              sync.Mutex
		totalOps        int           
		totalLatency    time.Duration 
		successCount    int
		failCount       int
		intraShardCount int
		crossShardCount int
		readOnlyCount   int
		
		firstReqTime    time.Time
		lastReplyTime   time.Time
		started         bool
	)

	type chunk struct {
		ops     []string
		control string
	}
	type txJob struct {
		opStr string
		req   *proto.ClientRequest
	}
	var chunks []chunk
	cur := chunk{}
	for _, op := range tc.Operations {
		t := strings.TrimSpace(op)
		if strings.HasPrefix(t, "F") || strings.HasPrefix(t, "R") {
			if len(cur.ops) > 0 {
				chunks = append(chunks, cur)
				cur = chunk{}
			}
			chunks = append(chunks, chunk{control: t})
		} else {
			cur.ops = append(cur.ops, op)
		}
	}
	if len(cur.ops) > 0 || cur.control != "" {
		chunks = append(chunks, cur)
	}

	for _, ch := range chunks {
		if ch.control != "" {
			fixedTS := time.Now().UnixNano()
			reqID := fmt.Sprintf("%s#%d", ch.control, fixedTS)
			mu.Lock()
			if !started {
				firstReqTime = time.Now()
				started = true
			}
			mu.Unlock()

			resp, err := sendTransactionBlocking(ch.control, reqID, fixedTS)
			mu.Lock()
			lastReplyTime = time.Now()
			mu.Unlock()

			if err != nil {
				log.Printf("Control %s failed: %v", ch.control, err)
			} else {
				log.Printf("Control %s -> success=%t msg=%s", ch.control, resp.Success, resp.Message)
			}
			
			if strings.HasPrefix(strings.TrimSpace(ch.control), "F") {
				time.Sleep(200*time.Millisecond)
			}
			continue
		}

		if len(ch.ops) == 0 {
			continue
		}
		jobs := make(chan txJob, len(ch.ops))
		const workers = 3000
		var wg sync.WaitGroup

		for range workers {
			wg.Go(func() {
				for job := range jobs {
					isRO := job.req.Transaction.Receiver == ""
					sID, _ := strconv.Atoi(job.req.Transaction.Sender)
					rID, _ := strconv.Atoi(job.req.Transaction.Receiver)
					isCross := false
					if !isRO {
						isCross = shardFor(int32(sID)) != shardFor(int32(rID))
					}

					mu.Lock()
					if !started {
						firstReqTime = time.Now()
						started = true
					}
					if isRO {
						readOnlyCount++
					} else if isCross {
						crossShardCount++
					} else {
						intraShardCount++
					}
					mu.Unlock()

					start := time.Now()
					resp, err := sendTransactionBlocking(job.opStr, job.req.RequestId, job.req.Timestamp)
					lat := time.Since(start)
					now := time.Now()


					mu.Lock()
					if err != nil {
						log.Printf("Transaction %s failed (No Reply/Error): %v", job.opStr, err)
					} else {
						totalOps++
						totalLatency += lat
						if now.After(lastReplyTime) {
							lastReplyTime = now
						}

						if resp.Success {
							successCount++
							log.Printf("Transaction %s -> success=true msg=%s", job.opStr, resp.Message)
						} else {
							failCount++
							log.Printf("Transaction %s -> success=false msg=%s", job.opStr, resp.Message)
						}
					}
					mu.Unlock()
				}
			})
		}

		for _, opStr := range ch.ops {
			fixedTS := time.Now().UnixNano()
			reqID := fmt.Sprintf("%s#%d", strings.TrimSpace(opStr), fixedTS)
			req := buildClientRequest(opStr, reqID, fixedTS)
			if req == nil {
				log.Printf("Skipping malformed op: %s", opStr)
				continue
			}
			jobs <- txJob{opStr: opStr, req: req}
		}
		close(jobs)
		wg.Wait()
	}

	log.Printf("--- SET %d COMPLETE ---", tc.SetNumber)

	if totalOps > 0 {
		avgMs := float64(totalLatency.Milliseconds()) / float64(totalOps)
		
		experimentDuration := max(lastReplyTime.Sub(firstReqTime), time.Millisecond)

		throughput := float64(totalOps) / experimentDuration.Seconds()

		lastPerf = &perfStats{
			ops:        totalOps,
			success:    successCount,
			failed:     failCount,
			intraShard: intraShardCount,
			crossShard: crossShardCount,
			readOnly:   readOnlyCount,
			throughput: throughput,
			avgMs:      avgMs,
			duration:   experimentDuration,
		}
		// printPerformance()
	} else {
		log.Println("No successful transactions to calculate stats.")
	}
	
	pauseAllNodes()
}

func printPerformance() {
	if lastPerf == nil {
		log.Println("No performance data yet. Run a test set first.")
		return
	}
	fmt.Println("\n--- Performance Metrics (Last Set) ---")
	fmt.Printf("Total Requests Sent:     %d\n", lastPerf.intraShard + lastPerf.crossShard + lastPerf.readOnly)
	fmt.Printf("  - Intra-Shard:         %d\n", lastPerf.intraShard)
	fmt.Printf("  - Cross-Shard:         %d\n", lastPerf.crossShard)
	fmt.Printf("  - Read-Only:           %d\n", lastPerf.readOnly)
	fmt.Println("--------------------------------------")
	fmt.Printf("Requests with Outcome:   %d\n", lastPerf.ops)
	fmt.Printf("  - Successful:          %d\n", lastPerf.success)
	fmt.Printf("  - Failed (Logic):      %d\n", lastPerf.failed)
	fmt.Println("--------------------------------------")
	fmt.Printf("Experiment Duration:     %.2f s\n", lastPerf.duration.Seconds())
	fmt.Printf("Throughput:              %.2f ops/s\n", lastPerf.throughput)
	fmt.Printf("Average Latency:         %.2f ms\n", lastPerf.avgMs)
	fmt.Println("--------------------------------------")
}

func sendTransactionBlocking(opStr string, reqID string, fixedTS int64) (*proto.ClientResponse, error) {
	trim := strings.TrimSpace(opStr)
	if trim == "" {
		return nil, fmt.Errorf("empty operation")
	}
	if strings.HasPrefix(trim, "F") || strings.HasPrefix(trim, "R") {
		nodeStr := strings.TrimSpace(trim[1:])
		nodeStr = strings.Trim(nodeStr, "() ")
		nodeStr = strings.TrimPrefix(nodeStr, "n")
		nodeStr = strings.TrimPrefix(nodeStr, "N")
		nodeID, err := strconv.Atoi(nodeStr)
		if err != nil {
			return nil, fmt.Errorf("bad node id in command: %s", opStr)
		}
		client, ok := nodeClients[int32(nodeID)]
		if !ok {
			return nil, fmt.Errorf("unknown node %d", nodeID)
		}
		if strings.HasPrefix(trim, "F") {
			_, err = client.FailNode(context.Background(), &proto.Empty{})
			liveStatus[int32(nodeID)] = false
			sh := shardFor(int32(nodeID))
			nodes := getNodesInShard(sh)
			if len(nodes) > 0 {
				setLeaderHint(sh, nodes[0])
			}
		} else {
			_, err = client.RecoverNode(context.Background(), &proto.Empty{})
			liveStatus[int32(nodeID)] = true
		}
		return &proto.ClientResponse{Success: err == nil, Message: trim}, err
	}

	parts := strings.Split(strings.Trim(trim, "() "), ",")
	if len(parts) < 1 || len(parts) > 4 {
		return nil, fmt.Errorf("malformed transaction: %s", opStr)
	}

	sender := strings.TrimSpace(parts[0])
	receiver := ""
	amount := 0

	consistency := "sequential"
	if len(parts) > 0 {
		consistency = parseConsistencyTag(parts)
	}
	dataParts := parts
	if consistency != "sequential" || (len(parts) > 0 && strings.ToLower(strings.TrimSpace(parts[len(parts)-1])) == "sequential") {
		dataParts = parts[:len(parts)-1]
	}

	if len(dataParts) >= 2 {
		receiver = strings.TrimSpace(dataParts[1])
	}
	if len(dataParts) == 3 {
		val, err := strconv.Atoi(strings.TrimSpace(dataParts[2]))
		if err != nil {
			return nil, fmt.Errorf("invalid amount: %s", opStr)
		}
		amount = val
	}

	sIDInt, _ := strconv.Atoi(sender)
	var rIDInt int
	if receiver != "" && amount != 0 {
		rIDInt, _ = strconv.Atoi(receiver)
		recordHistory(int32(sIDInt), int32(rIDInt))
	}

	sh := shardFor(int32(sIDInt))
	finalReqID := fmt.Sprintf("%s|%s", reqID, consistency)

	req := &proto.ClientRequest{
		Transaction: &proto.Transaction{Sender: sender, Receiver: receiver, Amount: int32(amount)},
		ClientId:    fmt.Sprintf("acct-%s", sender),
		RequestId:   finalReqID,
		Timestamp:   fixedTS,
	}

	target := getLeaderHint(sh)
	if target == 0 {
		target = clusterLeaders[sh]
	}
	shardNodes := getNodesInShard(sh)
	if len(shardNodes) == 0 {
		return nil, fmt.Errorf("no live nodes in shard %d", sh)
	}
	isLive := false
	for _, n := range shardNodes {
		if n == target {
			isLive = true
			break
		}
	}
	if !isLive {
		target = shardNodes[rand.Intn(len(shardNodes))]
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		if targetClient, ok := nodeClients[target]; ok {
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			resp, err := targetClient.HandleClientRequest(ctx, req)
			cancel()
			if err == nil && resp != nil {
				if resp.LeaderId != 0 {
					setLeaderHint(shardFor(resp.LeaderId), resp.LeaderId)
					target = resp.LeaderId
				}
				if resp.Success || strings.Contains(resp.Message, "insufficient") || strings.Contains(resp.Message, "abort") {
					return resp, nil
				}
			}
		}

		if time.Now().After(deadline) {
			return nil, fmt.Errorf("no reply within 10s")
		}
		if len(shardNodes) > 0 {
			target = shardNodes[rand.Intn(len(shardNodes))]
		}
	}
}

func buildClientRequest(opStr, reqID string, fixedTS int64) *proto.ClientRequest {
	trim := strings.TrimSpace(opStr)
	if trim == "" {
		return nil
	}
	parts := strings.Split(strings.Trim(trim, "() "), ",")
	if len(parts) < 1 || len(parts) > 4 {
		return nil
	}

	sender := strings.TrimSpace(parts[0])
	receiver := ""
	amount := 0

	consistency := "sequential"
	if len(parts) > 0 {
		consistency = parseConsistencyTag(parts)
	}
	
	dataParts := parts
	last := strings.ToLower(strings.TrimSpace(parts[len(parts)-1]))
	if last == "linearizable" || last == "eventual" || last == "sequential" {
		dataParts = parts[:len(parts)-1]
	}

	if len(dataParts) >= 2 {
		receiver = strings.TrimSpace(dataParts[1])
	}
	if len(dataParts) == 3 {
		val, err := strconv.Atoi(strings.TrimSpace(dataParts[2]))
		if err != nil {
			return nil
		}
		amount = val
	}
	finalReqID := fmt.Sprintf("%s|%s", reqID, consistency)

	return &proto.ClientRequest{
		Transaction: &proto.Transaction{Sender: sender, Receiver: receiver, Amount: int32(amount)},
		ClientId:    fmt.Sprintf("acct-%s", sender),
		RequestId:   finalReqID,
		Timestamp:   fixedTS,
	}
}

func printView() {
	log.Println("--- Fetching New-View History from All Nodes ---")
	var wg sync.WaitGroup
	viewHistories := make(map[int32]string)
	var mu sync.Mutex

	for i := int32(1); i <= int32(len(nodeClients)); i++ {
		wg.Add(1)
		go func(nodeID int32) {
			defer wg.Done()
			res, err := nodeClients[nodeID].PrintView(context.Background(), &proto.Empty{})

			mu.Lock()
			defer mu.Unlock()

			if err != nil {
				viewHistories[nodeID] = fmt.Sprintf("Error fetching view history: %v", err)
			} else {
				var builder strings.Builder
				if len(res.NewViews) == 0 {
					builder.WriteString("  <empty>\n")
				}
				for _, view := range res.NewViews {
					ballot := view.BallotNumber
					builder.WriteString(fmt.Sprintf("  - Ballot <%d, %d>:\n", ballot.Number, ballot.NodeId))
					if len(view.AcceptLog) == 0 {
						builder.WriteString("    - Log: <empty>\n")
					} else {
						sort.Slice(view.AcceptLog, func(i, j int) bool {
							return view.AcceptLog[i].Slot < view.AcceptLog[j].Slot
						})

						for _, entry := range view.AcceptLog {
							val := entry.AcceptedValue
							if req := val.GetRequest(); req != nil {
								tx := req.Transaction
								builder.WriteString(fmt.Sprintf("    - Slot %d: Req(%s -> %s, %d)\n",
									entry.Slot, tx.Sender, tx.Receiver, tx.Amount))
							} else if tv := val.GetTwoPc(); tv != nil {
								tx := tv.Tx
								phase := "Unknown"
								if entry.Phase != "" {
									phase = entry.Phase
								}
								builder.WriteString(fmt.Sprintf("    - Slot %d: 2PC-%s(%s -> %s, %d) [TxID: %s]\n",
									entry.Slot, phase, tx.Sender, tx.Receiver, tx.Amount, tv.Meta.TxId))
							} else if val.GetNoOp() {
								builder.WriteString(fmt.Sprintf("    - Slot %d: <no-op>\n", entry.Slot))
							} else {
								builder.WriteString(fmt.Sprintf("    - Slot %d: <unknown>\n", entry.Slot))
							}
						}
					}
				}
				viewHistories[nodeID] = builder.String()
			}
		}(i)
	}
	wg.Wait()
	for i := int32(1); i <= int32(len(nodeClients)); i++ {
		fmt.Printf("--- View History for Node %d ---\n", i)
		fmt.Println(viewHistories[i])
	}
}

func connectToNodes() {
	for id, port := range nodePorts {
		conn, err := grpc.NewClient("localhost"+port, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatalf("Failed to connect to node %d: %v", id, err)
		}
		nodeClients[id] = proto.NewPaxosNodeClient(conn)
	}
	log.Println("Successfully connected to all nodes.")
}

func loadTestCases(filePath string) ([]TransactionSet, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	reader := csv.NewReader(file)
	var testCases []TransactionSet
	var currentTC *TransactionSet
	records, err := reader.ReadAll()
	if err != nil && err != io.EOF {
		return nil, err
	}
	for i, record := range records {
		if i == 0 || len(record) < 3 {
			continue
		}
		setNumStr := strings.TrimSpace(record[0])
		opStr := strings.TrimSpace(record[1])
		liveNodesStr := strings.TrimSpace(record[2])
		if opStr == "" {
			continue
		}
		if setNumStr != "" {
			if currentTC != nil {
				testCases = append(testCases, *currentTC)
			}
			setNum, _ := strconv.Atoi(setNumStr)
			liveNodes, _ := parseLiveNodes(liveNodesStr)
			currentTC = &TransactionSet{
				SetNumber:  setNum,
				LiveNodes:  liveNodes,
				Operations: []string{opStr},
			}
		} else if currentTC != nil {
			currentTC.Operations = append(currentTC.Operations, opStr)
		}
	}
	if currentTC != nil {
		testCases = append(testCases, *currentTC)
	}
	return testCases, nil
}

func parseLiveNodes(nodesStr string) (map[int32]bool, error) {
	liveNodes := make(map[int32]bool)
	trimmed := strings.Trim(nodesStr, "[]")
	if trimmed == "" {
		for id := range nodePorts {
			liveNodes[id] = true
		}
		return liveNodes, nil
	}
	parts := strings.Split(trimmed, ",")
	for _, part := range parts {
		idStr := strings.Trim(part, " n")
		id, err := strconv.Atoi(idStr)
		if err != nil {
			return nil, err
		}
		liveNodes[int32(id)] = true
	}
	return liveNodes, nil
}

func setupNodeStatesForSet(liveNodes map[int32]bool) {
	log.Println("Configuring node states for the set...")
	var wg sync.WaitGroup
	for id := range nodePorts {
		liveStatus[id] = liveNodes[id]
	}
	for c, lid := range clusterLeaders {
		client := nodeClients[lid]
		if client == nil {
			continue
		}
		ctx := context.Background()
		if liveNodes[lid] {
			log.Printf("Node %d (cluster %d leader): RECOVERING", lid, c)
			client.RecoverNode(ctx, &proto.Empty{})
		} else {
			log.Printf("Node %d (cluster %d leader): FAILING", lid, c)
			client.FailNode(ctx, &proto.Empty{})
		}
	}


	for id, client := range nodeClients {
		isLeader := false
		for _, lid := range clusterLeaders {
			if id == lid {
				isLeader = true
				break
			}
		}
		if isLeader {
			continue
		}

		wg.Add(1)
		go func(i int32, c proto.PaxosNodeClient) {
			defer wg.Done()
			ctx := context.Background()
			if liveNodes[i] {
				log.Printf("Node %d: RECOVERING", i)
				c.RecoverNode(ctx, &proto.Empty{})
			} else {
				log.Printf("Node %d: FAILING", i)
				c.FailNode(ctx, &proto.Empty{})
			}
		}(id, client)
	}
	wg.Wait()
}

func pauseAllNodes() {
	log.Println("Pausing all nodes (timers off).")
	var wg sync.WaitGroup
	for _, client := range nodeClients {
		wg.Add(1)
		go func(c proto.PaxosNodeClient) {
			defer wg.Done()
			_, _ = c.FailNode(context.Background(), &proto.Empty{})
		}(client)
	}
	wg.Wait()
}

func resetAllNodes() {
	initLeaderHints()
	for id := range nodePorts {
		liveStatus[id] = true
	}

	log.Println("Resetting all nodes (Hard Reset)...")
	var wg sync.WaitGroup

	for id, client := range nodeClients {
		wg.Add(1)
		go func(i int32, c proto.PaxosNodeClient) {
			defer wg.Done()
			_, err := c.ResetState(context.Background(), &proto.Empty{})
			if err != nil {
				log.Printf("Warning: Failed to reset node %d: %v", i, err)
			}
		}(id, client)
	}
	wg.Wait()
	log.Println("All nodes reset complete.")
}

func printBalance(reader *bufio.Reader) {
	fmt.Print("Enter client/data item ID: ")
	input, _ := reader.ReadString('\n')
	id, err := strconv.Atoi(strings.TrimSpace(input))
	if err != nil || id < 1 || id > 9000 {
		log.Println("Invalid ID.")
		return
	}
	sh := shardFor(int32(id))
	start := clusterLeaders[sh]

	var nodes []int32
	for i := 0; i < nodesPerCluster; i++ {
		nodes = append(nodes, start+int32(i))
	}
	results := make([]string, 0, 3)
	for _, n := range nodes {
		client, ok := nodeClients[n]
		if !ok {
			results = append(results, fmt.Sprintf("n%d: ERR", n))
			continue
		}
		res, err := client.PrintDB(context.Background(), &proto.Empty{})
		if err != nil {
			results = append(results, fmt.Sprintf("n%d: ERR", n))
			continue
		}
		bal := parseBalance(res.Content, int32(id))
		results = append(results, fmt.Sprintf("n%d: %d", n, bal))
	}
	fmt.Printf("Balances for %d -> %s\n", id, strings.Join(results, ", "))
}

func parseConsistencyTag(parts []string) string {
	if len(parts) < 1 {
		return "sequential"
	}
	last := strings.TrimSpace(parts[len(parts)-1])
	lastLower := strings.ToLower(last)
	if lastLower == "linearizable" || lastLower == "eventual" || lastLower == "sequential" {
		return lastLower
	}
	return "sequential"
}

func parseBalance(content string, id int32) int64 {
	lines := strings.Split(content, "\n")
	target := fmt.Sprintf("Client %d:", id)
	for _, line := range lines {
		if strings.Contains(line, target) {
			parts := strings.Fields(line)
			if len(parts) >= 3 {
				val, _ := strconv.ParseInt(parts[2], 10, 64)
				return val
			}
		}
	}
	return -1
}

func computeAssignment(numShards int) []int {
	if len(keyFreq) == 0 {
		return nil
	}
	assign := make([]int, numKeys+1)
	load := make([]int, numShards+1)
	
	for id := 1; id <= numKeys; id++ {
		currentShard := shardFor(int32(id))
		if currentShard == 0 {
			currentShard = (id % numShards) + 1
		}
		assign[id] = currentShard
		load[currentShard] += keyFreq[int32(id)]
	}

	adj := make(map[int32]map[int32]int)
	for _, e := range txEdges {
		if adj[e.A] == nil { adj[e.A] = make(map[int32]int) }
		if adj[e.B] == nil { adj[e.B] = make(map[int32]int) }
		adj[e.A][e.B]++
		adj[e.B][e.A]++
	}

	totalFreq := 0
	for _, f := range keyFreq { totalFreq += f }
	idealLoad := totalFreq / numShards
	
	maxPasses := 5 
	changed := true

	for pass := 0; pass < maxPasses && changed; pass++ {
		changed = false
		for id := 1; id <= numKeys; id++ {
			k := int32(id)
			freq := keyFreq[k]
			if freq == 0 { continue }

			currentS := assign[id]
			bestShard := currentS
			currentCost := calcScore(k, currentS, assign, adj, load, idealLoad, freq)
			
			bestCost := currentCost
			for s := 1; s <= numShards; s++ {
				if s == currentS { continue }

				newCost := calcScore(k, s, assign, adj, load, idealLoad, freq)
				if newCost < bestCost {
					bestCost = newCost
					bestShard = s
				}
			}
			if bestShard != currentS {
				load[currentS] -= freq
				load[bestShard] += freq
				assign[id] = bestShard
				changed = true
			}
		}
	}

	return assign
}

func calcScore(k int32, shard int, assign []int, adj map[int32]map[int32]int, load []int, idealLoad int, kFreq int) int {
	crossEdges := 0
	for neighbor, w := range adj[k] {
		neighborShard := assign[int(neighbor)]
		if neighborShard != 0 && neighborShard != shard {
			crossEdges += w
		}
	}
	
	currentShardLoad := load[shard]
	isCurrent := (assign[int(k)] == shard)
	
	predictedLoad := currentShardLoad
	if !isCurrent {
		predictedLoad += kFreq
	}
	balancePenalty := 0
	if predictedLoad > idealLoad {
		diff := predictedLoad - idealLoad
		balancePenalty = diff * diff 
	}
	const EdgeWeight = 10 
	const BalanceWeight = 1

	return (crossEdges * EdgeWeight) + (balancePenalty * BalanceWeight)
}

func saveAssignmentToFile(path string, m map[int]int) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	return enc.Encode(m)
}


func printReshard() {
	if len(txEdges) == 0 {
		log.Println("No transaction history recorded yet; run some transaction sets first.")
		return
	}

	assign := computeAssignment(numClusters)
	if assign == nil {
		log.Println("No hot keys to partition.")
		return
	}

	log.Println("\n--- Account Migrations ---")
	movedCount := 0
	
	moves := make(map[string][]int)

	for id := 1; id <= numKeys; id++ {
		oldShard := shardFor(int32(id))
		newShard := assign[id]
		if newShard == 0 { 
			newShard = oldShard 
		}

		if oldShard != 0 && newShard != 0 && oldShard != newShard {
			key := fmt.Sprintf("%d->%d", oldShard, newShard)
			moves[key] = append(moves[key], id)
			movedCount++
		}
	}

	if movedCount == 0 {
		log.Println("Optimal assignment matches current state. No moves needed.")
		return
	}

	for direction, accounts := range moves {
		limit := min(len(accounts), 10)
		fmt.Printf("Moving Cluster %s: %v ... (%d total)\n", direction, accounts[:limit], len(accounts))
	}
	fmt.Printf("Total accounts moving: %d\n", movedCount)
	m := make(map[int]int, numKeys)
	for id := 1; id <= numKeys; id++ {
		m[id] = assign[id]
	}
	if err := saveAssignmentToFile(assignmentFile, m); err != nil {
		log.Printf("Failed to save assignment: %v", err)
		return
	}
	log.Printf("Saved new assignment to %s.", assignmentFile)

	keyShard = assign

	log.Println("Sending UpdateShardMap RPC to all nodes...")
	var wg sync.WaitGroup
	for id, client := range nodeClients {
		wg.Add(1)
		go func(nid int32, c proto.PaxosNodeClient) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err := c.UpdateShardMap(ctx, &proto.Empty{})
			if err != nil {
				log.Printf("Failed to update node %d: %v", nid, err)
			} else {
				log.Printf("Node %d updated successfully.", nid)
			}
		}(id, client)
	}
	wg.Wait()
	
	log.Println("Resharding complete. Please run '1. Execute Next Transaction Set' (which performs a ResetState) to apply balances.")
}
