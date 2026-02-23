package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"net"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	bolt "go.etcd.io/bbolt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	proto "two_pc/proto"
)
const DebugMode = false 
func debugLog(format string, v ...interface{}) {
    if DebugMode {
        debugLog(format, v...)
    }
}
const (
	numClusters     = 3
	nodesPerCluster = 3
	basePort        = 50051
	numKeys         = 9000
	assignmentFile  = "reshard.json"
)

type ShardRange struct {
	Start int32
	End   int32
}

var (
	nodePorts            map[int32]string
	nodeCluster          map[int32]int
	initialClusterLeader map[int]int32
	keyShard             []int
	dbBucketName         = []byte("accounts")
	walBucketName        = []byte("wal")
)

var errInsufficientFunds = errors.New("insufficient funds")

var (
	shardMu sync.RWMutex
)

type TxPhase string

func init() {
	initTopology()
	loadShardingConfig(true)
}

func initTopology() {
	nodePorts = make(map[int32]string)
	nodeCluster = make(map[int32]int)
	initialClusterLeader = make(map[int]int32)

	var id int32 = 1
	for c := 1; c <= numClusters; c++ {
		for n := 0; n < nodesPerCluster; n++ {
			port := fmt.Sprintf(":%d", basePort+int(id)-1)
			nodePorts[id] = port
			nodeCluster[id] = c
			if n == 0 {
				initialClusterLeader[c] = id
			}
			id++
		}
	}
}

func clusterRangeFor(cluster int) ShardRange {
	shardMu.RLock()
	defer shardMu.RUnlock()

	var start, end int32
	for id := 1; id <= numKeys; id++ {
		if keyShard[id] == cluster {
			if start == 0 {
				start = int32(id)
			}
			end = int32(id)
		}
	}
	return ShardRange{Start: start, End: end}
}

func loadShardingConfig(ignoreFile bool) {
	newMap := make([]int, numKeys+1)
	per := numKeys / numClusters
	extra := numKeys % numClusters
	key := 1
	for c := 1; c <= numClusters; c++ {
		size := per
		if c <= extra {
			size++
		}
		for i := 0; i < size && key <= numKeys; i++ {
			newMap[key] = c
			key++
		}
	}

	if !ignoreFile {
		f, err := os.Open(assignmentFile)
		if err == nil {
			defer f.Close()
			var m map[int]int
			dec := json.NewDecoder(f)
			if err := dec.Decode(&m); err == nil {
				for id, shard := range m {
					if id >= 1 && id <= numKeys && shard >= 1 && shard <= numClusters {
						newMap[id] = shard
					}
				}
			}
		}
	}

	shardMu.Lock()
	keyShard = newMap
	shardMu.Unlock()
}

const (
	PhasePrepare TxPhase = "P"
	PhaseCommit  TxPhase = "C"
	PhaseAbort   TxPhase = "A"
)

type walRecord struct {
	Sender      int32
	Receiver    int32
	SenderBal   int64
	ReceiverBal int64
	Phase       TxPhase
}

type TransactionMeta struct {
	TxID               string
	Tx                 *proto.Transaction
	SenderCluster      int
	ReceiverCluster    int
	CoordinatorCluster int
}

type Coordinator2PC struct {
	TxID      string
	Meta      *TransactionMeta
	Slot      int64
	Phase     TxPhase
	Prepared  bool
	Finalized bool
	Outcome   TxPhase
}

type Participant2PC struct {
	TxID      string
	Meta      *TransactionMeta
	Slot      int64
	Phase     TxPhase
	Outcome   TxPhase
	Finalized bool
	timer     *time.Timer
}

type Node struct {
	proto.UnimplementedPaxosNodeServer

	mu      sync.Mutex
	appMu   sync.Mutex
	id      int32
	port    string
	cluster int
	shard   ShardRange

	grpcServer *grpc.Server
	isFailed   bool

	peers              map[int32]proto.PaxosNodeClient
	leaderID           int32
	promisedBallot     *proto.BallotNumber
	localBallotCounter int32
	acceptLog          map[int64]*proto.AcceptLogEntry
	nextSequenceNumber int32
	lastCommittedSlot  int64
	lastExecutedSlot   int64
	committedLog       map[int64]bool
	executedLog        map[int64]bool
	acceptedVotes      map[int64]int
	pendingRequests    map[int64]*pendingRequest
	inflight           map[string]int64
	rebuilding         bool
	isInViewChange     bool

	clientLastTimestamp map[string]int64
	clientReplies       map[string]*proto.ClientResponse

	lastLeaderActivity time.Time
	timer              *time.Timer
	viewLog            []*proto.NewViewRequest

	coordAwaitAck map[string]chan struct{}

	nextSlot int64
	slotSeq  map[int64]int32

	txSeq map[string]int32

	coordTimers map[string]*time.Timer

	db    *bolt.DB
	locks map[int32]string

	coordinatorTxs map[string]*Coordinator2PC
	participantTxs map[string]*Participant2PC
}
type pendingRequest struct {
	req  *proto.ClientRequest
	resp chan *proto.ClientResponse
}

func dedupKey(req *proto.ClientRequest) string {
	if req == nil {
		return ""
	}
	if req.RequestId != "" {
		return req.ClientId + "|" + req.RequestId
	}
	return fmt.Sprintf("%s|%d", req.ClientId, req.Timestamp)
}

func (n *Node) PrintDB(ctx context.Context, _ *proto.Empty) (*proto.PrintResponse, error) {
	content, err := n.snapshotDB()
	if err != nil {
		return &proto.PrintResponse{Content: fmt.Sprintf("error: %v", err)}, nil
	}
	return &proto.PrintResponse{Content: content}, nil
}

func (n *Node) snapshotDB() (string, error) {
	var out string
	err := n.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(dbBucketName)
		if b == nil {
			return fmt.Errorf("bucket missing")
		}
		c := b.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			if len(k) != 4 || len(v) != 8 {
				continue
			}
			id := int32(binary.BigEndian.Uint32(k))
			bal := int64(binary.BigEndian.Uint64(v))
			out += fmt.Sprintf("Client %d: %d\n", id, bal)
		}
		return nil
	})
	return out, err
}

func NewNode(id int32) (*Node, error) {
	port, ok := nodePorts[id]
	if !ok {
		return nil, fmt.Errorf("unknown node id %d", id)
	}
	cluster, ok := nodeCluster[id]
	if !ok {
		return nil, fmt.Errorf("no cluster configured for node %d", id)
	}
	sr := clusterRangeFor(cluster)
	dbPath := fmt.Sprintf("data/node%d.db", id)
	db, err := bolt.Open(dbPath, 0o600, &bolt.Options{
		Timeout: 1 * time.Second,
		NoSync:  true,
	})
	if err != nil {
		return nil, fmt.Errorf("open bbolt: %w", err)
	}
	debugLog("[Node %d] BoltDB opened at %s", id, dbPath)
	err = db.Update(func(tx *bolt.Tx) error {
		if _, e := tx.CreateBucketIfNotExists(dbBucketName); e != nil {
			return e
		}
		_, e := tx.CreateBucketIfNotExists(walBucketName)
		return e
	})
	if err != nil {
		return nil, fmt.Errorf("create bucket: %w", err)
	}

	n := &Node{
		id:                 id,
		port:               port,
		cluster:            cluster,
		shard:              sr,
		leaderID:           initialClusterLeader[cluster],
		localBallotCounter: 0,
		peers:              make(map[int32]proto.PaxosNodeClient),

		acceptLog:           make(map[int64]*proto.AcceptLogEntry),
		committedLog:        make(map[int64]bool),
		executedLog:         make(map[int64]bool),
		acceptedVotes:       make(map[int64]int),
		pendingRequests:     make(map[int64]*pendingRequest),
		inflight:            make(map[string]int64),
		clientLastTimestamp: make(map[string]int64),
		clientReplies:       make(map[string]*proto.ClientResponse),
		lastLeaderActivity:  time.Now(),
		viewLog:             []*proto.NewViewRequest{},
		coordAwaitAck:       make(map[string]chan struct{}),
		coordTimers:         make(map[string]*time.Timer),

		slotSeq:  make(map[int64]int32),
		nextSlot: 1,

		db:             db,
		locks:          make(map[int32]string),
		coordinatorTxs: make(map[string]*Coordinator2PC),
		participantTxs: make(map[string]*Participant2PC),
		txSeq:          make(map[string]int32),
	}

	if err := n.resetBalances(); err != nil {
		return nil, fmt.Errorf("seed balances: %w", err)
	}

	return n, nil
}

func (n *Node) Start() error {
	lis, err := net.Listen("tcp", n.port)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", n.port, err)
	}
	grpcServer := grpc.NewServer()
	n.grpcServer = grpcServer
	proto.RegisterPaxosNodeServer(grpcServer, n)

	debugLog("[Node %d] Listening on %s (cluster %d, shard [%d,%d])",
		n.id, n.port, n.cluster, n.shard.Start, n.shard.End)

	n.connectToPeers()
	n.resetTimer()

	go func() {
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("[Node %d] gRPC server error: %v", n.id, err)
		}
	}()

	return nil
}

func (n *Node) connectToPeers() {
	for otherID, otherPort := range nodePorts {
		if otherID == n.id {
			continue
		}
		addr := "localhost" + otherPort
		conn, err := grpc.NewClient(addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			debugLog("[Node %d] Failed to connect to node %d (%s): %v", n.id, otherID, addr, err)
			continue
		}
		n.peers[otherID] = proto.NewPaxosNodeClient(conn)
		debugLog("[Node %d] Connected to node %d (%s)", n.id, otherID, addr)
	}
}

func shardForKey(id int32) int {
	if id < 1 || int(id) > numKeys {
		return 0
	}
	shardMu.RLock()
	defer shardMu.RUnlock()
	return keyShard[id]
}

func clusterLeaderFor(cluster int) int32 {
	if lid, ok := initialClusterLeader[cluster]; ok {
		return lid
	}
	return 0
}

func parseSenderID(tx *proto.Transaction) (int32, error) {
	if tx.Sender == "" {
		return 0, fmt.Errorf("empty sender")
	}
	val, err := strconv.Atoi(tx.Sender)
	if err != nil {
		return 0, fmt.Errorf("sender not an int: %v", err)
	}
	return int32(val), nil
}

func parseReceiverID(tx *proto.Transaction) (int32, error) {
	if tx.Receiver == "" {
		return 0, nil
	}
	val, err := strconv.Atoi(tx.Receiver)
	if err != nil {
		return 0, fmt.Errorf("receiver not an int: %v", err)
	}
	return int32(val), nil
}

func classifyTransaction(tx *proto.Transaction) (isReadOnly bool, isIntra bool, senderID, receiverID int32, err error) {
	sID, err := parseSenderID(tx)
	if err != nil {
		return false, false, 0, 0, err
	}
	rID, err := parseReceiverID(tx)
	if err != nil {
		return false, false, 0, 0, err
	}
	if tx.Receiver == "" || tx.Amount == 0 {
		return true, false, sID, 0, nil
	}
	cs := shardForKey(sID)
	cr := shardForKey(rID)
	if cs == 0 || cr == 0 {
		return false, false, 0, 0, fmt.Errorf("invalid shard for sender or receiver")
	}
	return false, cs == cr, sID, rID, nil
}

func ballotGreater(a, b *proto.BallotNumber) bool {
	if b == nil {
		return true
	}
	if a == nil {
		return false
	}
	if a.Number > b.Number {
		return true
	}
	if a.Number < b.Number {
		return false
	}
	return a.NodeId > b.NodeId
}

func ballotGreaterOrEqual(a, b *proto.BallotNumber) bool {
	if b == nil {
		return true
	}
	if a == nil {
		return false
	}
	if a.Number > b.Number {
		return true
	}
	if a.Number < b.Number {
		return false
	}
	return a.NodeId >= b.NodeId
}

func copyAcceptLogEntry(e *proto.AcceptLogEntry, ballot *proto.BallotNumber) *proto.AcceptLogEntry {
	if e == nil {
		return nil
	}

	out := &proto.AcceptLogEntry{
		BallotNumber:   &proto.BallotNumber{},
		SequenceNumber: e.SequenceNumber,
		Slot:           e.Slot,
		Phase:          e.Phase,
		AcceptedValue:  &proto.AcceptValue{},
	}

	if ballot != nil {
		out.BallotNumber.Number = ballot.Number
		out.BallotNumber.NodeId = ballot.NodeId
	} else if e.BallotNumber != nil {
		out.BallotNumber.Number = e.BallotNumber.Number
		out.BallotNumber.NodeId = e.BallotNumber.NodeId
	}

	switch v := e.AcceptedValue.GetValue().(type) {
	case *proto.AcceptValue_Request:
		if v.Request != nil {
			req := &proto.ClientRequest{
				ClientId:  v.Request.ClientId,
				Timestamp: v.Request.Timestamp,
				RequestId: v.Request.RequestId,
			}
			if v.Request.Transaction != nil {
				req.Transaction = &proto.Transaction{
					Sender:   v.Request.Transaction.Sender,
					Receiver: v.Request.Transaction.Receiver,
					Amount:   v.Request.Transaction.Amount,
				}
			}
			out.AcceptedValue.Value = &proto.AcceptValue_Request{Request: req}
		}
	case *proto.AcceptValue_TwoPc:
		if v.TwoPc != nil {
			tw := &proto.TwoPCValue{
				Meta: &proto.CrossShardMeta{},
			}
			if v.TwoPc.Meta != nil {
				tw.Meta.TxId = v.TwoPc.Meta.TxId
				tw.Meta.CoordinatorCluster = v.TwoPc.Meta.CoordinatorCluster
				tw.Meta.ParticipantCluster = v.TwoPc.Meta.ParticipantCluster
				tw.Meta.SequenceNumber = v.TwoPc.Meta.SequenceNumber
			}
			if v.TwoPc.Tx != nil {
				tw.Tx = &proto.Transaction{
					Sender:   v.TwoPc.Tx.Sender,
					Receiver: v.TwoPc.Tx.Receiver,
					Amount:   v.TwoPc.Tx.Amount,
				}
			}
			out.AcceptedValue.Value = &proto.AcceptValue_TwoPc{TwoPc: tw}
		}
	case *proto.AcceptValue_NoOp:
		out.AcceptedValue.Value = &proto.AcceptValue_NoOp{NoOp: v.NoOp}
	}

	return out
}

func (n *Node) consolidateAndRebroadcastOnNewLeader(ballot *proto.BallotNumber, collected []*proto.AcceptLogEntry) {
	merged := make(map[int64]*proto.AcceptLogEntry)
	var maxSlot int64
	n.mu.Lock()
	for _, e := range n.acceptLog {
		if e != nil {
			if e.Slot > maxSlot {
				maxSlot = e.Slot
			}
			merged[e.Slot] = e
		}
	}
	n.mu.Unlock()

	for _, e := range collected {
		if e == nil {
			continue
		}
		if e.Slot > maxSlot {
			maxSlot = e.Slot
		}
		existing, ok := merged[e.Slot]
		if !ok || existing == nil || ballotGreater(e.BallotNumber, existing.BallotNumber) {
			merged[e.Slot] = e
		}
	}

	for s := int64(1); s < maxSlot; s++ {
		if _, ok := merged[s]; !ok {
			merged[s] = &proto.AcceptLogEntry{
				BallotNumber:   ballot,
				Slot:           s,
				SequenceNumber: 0,
				AcceptedValue:  &proto.AcceptValue{Value: &proto.AcceptValue_NoOp{NoOp: true}},
			}
		}
	}

	var toSend []*proto.AcceptLogEntry

	n.mu.Lock()
	for slot, e := range merged {
		if e == nil {
			continue
		}
		clone := copyAcceptLogEntry(e, ballot)
		n.acceptLog[slot] = clone
		toSend = append(toSend, clone)
	}

	nvReq := &proto.NewViewRequest{
		BallotNumber: ballot,
		AcceptLog:    toSend,
	}
	n.viewLog = append(n.viewLog, nvReq)

	if maxSlot >= n.nextSlot {
		n.nextSlot = maxSlot + 1
	}
	if n.timer != nil {
		n.timer.Stop()
		n.timer = nil
	}
	n.mu.Unlock()
	peers := n.clusterPeerIDs()
	for _, pid := range peers {
		client, ok := n.peers[pid]
		if !ok {
			continue
		}
		go func(c proto.PaxosNodeClient) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, _ = c.SendNewView(ctx, nvReq)
		}(client)
	}

	for _, e := range toSend {
		n.broadcastAccept(e)
	}
}

func (n *Node) participantTimeoutAbort(txID string) {
	n.mu.Lock()
	part, ok := n.participantTxs[txID]
	if !ok || part == nil || part.Finalized {
		n.mu.Unlock()
		return
	}
	rec, _ := n.walGet(txID)
	if rec != nil {
		_ = n.restoreBalances(rec, false, true)
		if rec.Receiver != 0 {
			delete(n.locks, rec.Receiver)
		}
		_ = n.walDelete(txID)
	}
	if part.timer != nil {
		part.timer.Stop()
		part.timer = nil
	}
	part.Finalized = true
	part.Outcome = PhaseAbort
	delete(n.txSeq, txID)
	debugLog("[Node %d] Participant abort timeout for tx=%s", n.id, txID)
	n.mu.Unlock()
}

func (n *Node) clusterPeerIDs() []int32 {
	var ids []int32
	for otherID := range nodePorts {
		if otherID == n.id {
			continue
		}
		if nodeCluster[otherID] == n.cluster {
			ids = append(ids, otherID)
		}
	}
	return ids
}

func (n *Node) clusterSize() int {
	return len(n.clusterPeerIDs()) + 1
}

func (n *Node) quorumSize() int {
	return n.clusterSize()/2 + 1
}

func (n *Node) markCommittedLocked(slot int64) {
	if n.committedLog[slot] {
		return
	}
	n.committedLog[slot] = true
	for s := n.lastCommittedSlot + 1; n.committedLog[s]; s++ {
		n.lastCommittedSlot = s
	}
}

func (n *Node) tryExecuteLogsLocked() {
	type execItem struct {
		slot  int64
		req   *proto.ClientRequest
		tw    *proto.TwoPCValue
		phase string
	}
	var toExecute []execItem

	for s := n.lastExecutedSlot + 1; ; s++ {
		entry, ok := n.acceptLog[s]
		if !ok || !n.committedLog[s] {
			break
		}
		n.lastExecutedSlot = s
		if n.executedLog[s] {
			continue
		}

		val := entry.AcceptedValue
		switch {
		case val == nil, val.GetNoOp():
			n.executedLog[s] = true
		default:
			if req := val.GetRequest(); req != nil {
				toExecute = append(toExecute, execItem{slot: s, req: req})
			} else if tv := val.GetTwoPc(); tv != nil {
				var origReq *proto.ClientRequest
				if pr, exists := n.pendingRequests[s]; exists && pr != nil {
					origReq = pr.req
				}
				toExecute = append(toExecute, execItem{slot: s, req: origReq, tw: tv, phase: entry.Phase})
			}
			n.executedLog[s] = true
		}
	}

	if len(toExecute) == 0 {
		return
	}

	n.mu.Unlock()
	type execResult struct {
		slot int64
		req  *proto.ClientRequest
		resp *proto.ClientResponse
	}
	var results []execResult
	for _, item := range toExecute {
		if item.tw != nil {
			debugLog("[Node %d] Executing 2PC log slot=%d phase=%s tx=%s", n.id, item.slot, item.phase, item.tw.Meta.TxId)
			results = append(results, execResult{slot: item.slot, req: item.req, resp: n.applyTwoPC(item.tw, item.phase)})
			continue
		}
		resp, err := n.executeRequest(item.req)
		if err != nil {
			resp = &proto.ClientResponse{
				Success:  false,
				LeaderId: n.id,
				Message:  fmt.Sprintf("execution error: %v", err),
			}
		}
		results = append(results, execResult{slot: item.slot, req: item.req, resp: resp})
	}
	n.mu.Lock()
	for _, r := range results {
		leaderNow := n.leaderID == n.id
		if r.resp != nil && r.req != nil && leaderNow {
			key := dedupKey(r.req)
			if key != "" {
				n.clientReplies[key] = r.resp
				n.clientLastTimestamp[r.req.ClientId] = r.req.Timestamp
			}
			debugLog("[Node %d] Replying to client %s ts=%d success=%t msg=%s", n.id, r.req.ClientId, r.req.Timestamp, r.resp.Success, r.resp.Message)
		}
		if pr, ok := n.pendingRequests[r.slot]; ok && pr.resp != nil {
			if leaderNow {
				select {
				case pr.resp <- r.resp:
				default:
				}
			}
			if r.req != nil {
				if key := dedupKey(r.req); key != "" {
					delete(n.inflight, key)
				}
			}
			delete(n.pendingRequests, r.slot)
		}
	}
}

func (n *Node) executeRequest(req *proto.ClientRequest) (*proto.ClientResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("nil request")
	}
	debugLog("[Node %d] Executing request client=%s ts=%d", n.id, req.ClientId, req.Timestamp)
	isRO, isIntra, sID, rID, err := classifyTransaction(req.Transaction)
	if err != nil {
		debugLog("[Node %d] executeRequest classify error: %v", n.id, err)
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	switch {
	case isRO:
		return n.handleReadOnly(ctx, req, sID)
	case isIntra:
		return n.handleIntraShard(req, sID, rID)
	default:
		return n.handleCrossShard(ctx, req, sID, rID)
	}
}

func (n *Node) applyTwoPC(tv *proto.TwoPCValue, phase string) *proto.ClientResponse {
	if tv == nil || tv.Meta == nil {
		return nil
	}
	meta := tv.Meta
	tx := tv.Tx
	isCoordinator := meta.CoordinatorCluster == int32(n.cluster)
	isParticipant := meta.ParticipantCluster == int32(n.cluster)
	n.mu.Lock()
	var coord *Coordinator2PC
	if isCoordinator {
		if c, ok := n.coordinatorTxs[meta.TxId]; ok {
			coord = c
		} else {
			coord = &Coordinator2PC{TxID: meta.TxId, Meta: &TransactionMeta{TxID: meta.TxId}}
			n.coordinatorTxs[meta.TxId] = coord
		}
	}
	var part *Participant2PC
	if isParticipant {
		if p, ok := n.participantTxs[meta.TxId]; ok {
			part = p
		} else {
			part = &Participant2PC{TxID: meta.TxId, Meta: &TransactionMeta{TxID: meta.TxId}}
			n.participantTxs[meta.TxId] = part
		}
	}
	n.mu.Unlock()
	if phase == "P" {
		if isCoordinator {
			sID, _ := strconv.Atoi(tx.Sender)
			rID, _ := strconv.Atoi(tx.Receiver)
			s := int32(sID)
			r := int32(rID)

			n.appMu.Lock()
			if owner, ok := n.locks[s]; ok && owner != meta.TxId {
				n.appMu.Unlock()
				return nil
			}
			n.appMu.Unlock()
			if _, err := n.walGet(meta.TxId); err != nil {
				n.appMu.Lock()
				sBal, _ := n.getBalance(s)
				rBal, _ := n.getBalance(int32(r))
				n.appMu.Unlock()

				if err := n.walPut(meta.TxId, &walRecord{
					Sender:      s,
					Receiver:    r,
					SenderBal:   sBal,
					ReceiverBal: rBal,
					Phase:       PhasePrepare,
				}); err != nil {
					debugLog("[Node %d] 2PC P walPut error: %v", n.id, err)
					return nil
				}
				n.appMu.Lock()
				_ = n.setBalance(s, sBal-int64(tx.Amount))
				n.locks[s] = meta.TxId
				n.appMu.Unlock()
				debugLog("[Node %d] 2PC P locked & updated sender=%d tx=%s", n.id, s, meta.TxId)
			} else {
				n.appMu.Lock()
				n.locks[s] = meta.TxId
				n.appMu.Unlock()
			}
		}

		if isParticipant {
			rID, _ := strconv.Atoi(tx.Receiver)
			r := int32(rID)

			n.appMu.Lock()
			if owner, ok := n.locks[r]; ok && owner != meta.TxId {
				n.appMu.Unlock()
				return nil
			}
			n.appMu.Unlock()

			if _, err := n.walGet(meta.TxId); err != nil {
				n.appMu.Lock()
				rBal, _ := n.getBalance(r)
				n.appMu.Unlock()

				if err := n.walPut(meta.TxId, &walRecord{
					Sender:      0,
					Receiver:    r,
					SenderBal:   0,
					ReceiverBal: rBal,
					Phase:       PhasePrepare,
				}); err != nil {
					debugLog("[Node %d] 2PC P walPut error (participant): %v", n.id, err)
					return nil
				}
				n.appMu.Lock()
				_ = n.setBalance(r, rBal+int64(tx.Amount))
				n.locks[r] = meta.TxId
				n.appMu.Unlock()
				debugLog("[Node %d] 2PC P locked & updated receiver=%d tx=%s", n.id, r, meta.TxId)
			} else {
				n.appMu.Lock()
				n.locks[r] = meta.TxId
				n.appMu.Unlock()
			}

			n.mu.Lock()
			if part != nil {
				if part.timer != nil {
					part.timer.Stop()
				}
				part.timer = time.AfterFunc(3*time.Second, func() { n.participantTimeoutAbort(meta.TxId) })
			}
			n.mu.Unlock()
		}
		return &proto.ClientResponse{Success: true, Message: "prepared"}
	}

	n.mu.Lock()
	if coord != nil && coord.Finalized {
		n.mu.Unlock()
		success := (coord.Outcome == PhaseCommit)
		msg := "committed"
		if !success {
			msg = "aborted"
		}
		return &proto.ClientResponse{Success: success, Message: msg, LeaderId: n.id}
	}
	if part != nil && part.Finalized {
		n.mu.Unlock()
		success := (part.Outcome == PhaseCommit)
		msg := "committed"
		if !success {
			msg = "aborted"
		}
		return &proto.ClientResponse{Success: success, Message: msg, LeaderId: n.id}
	}
	n.mu.Unlock()

	rec, _ := n.walGet(meta.TxId)

	switch phase {
	case "C":
		if isCoordinator {
			sID, _ := strconv.Atoi(tx.Sender)
			s := int32(sID)
			n.appMu.Lock()
			delete(n.locks, s)
			_ = n.walDelete(meta.TxId)
			n.appMu.Unlock()

			n.mu.Lock()
			delete(n.txSeq, meta.TxId)
			if coord != nil {
				coord.Finalized = true
				coord.Outcome = PhaseCommit
			}
			n.mu.Unlock()

			go n.send2PCCommit(meta, tx)

			return &proto.ClientResponse{
				Success:  true,
				LeaderId: n.id,
				Message:  fmt.Sprintf("cross-shard transfer %s->%s amt=%d OK", tx.Sender, tx.Receiver, tx.Amount),
			}
		}
		if isParticipant {
			rID, _ := strconv.Atoi(tx.Receiver)
			r := int32(rID)
			n.appMu.Lock()
			delete(n.locks, r)
			_ = n.walDelete(meta.TxId)
			n.appMu.Unlock()

			n.mu.Lock()
			delete(n.txSeq, meta.TxId)
			if part != nil {
				if part.timer != nil {
					part.timer.Stop()
					part.timer = nil
				}
				part.Finalized = true
				part.Outcome = PhaseCommit
			}
			n.mu.Unlock()

			return &proto.ClientResponse{Success: true, Message: "participant commit"}
		}

	case "A":
		if isCoordinator {
			sID, _ := strconv.Atoi(tx.Sender)
			s := int32(sID)
			n.appMu.Lock()
			_ = n.restoreBalances(rec, true, true)
			_ = n.walDelete(meta.TxId)
			delete(n.locks, s)
			n.appMu.Unlock()

			n.mu.Lock()
			delete(n.txSeq, meta.TxId)
			if coord != nil {
				coord.Finalized = true
				coord.Outcome = PhaseAbort
			}
			n.mu.Unlock()

			go n.send2PCAbort(meta, tx)
			return &proto.ClientResponse{
				Success:  false,
				LeaderId: n.id,
				Message:  "cross-shard abort",
			}
		}
		if isParticipant {
			rID, _ := strconv.Atoi(tx.Receiver)
			r := int32(rID)
			n.appMu.Lock()
			_ = n.restoreBalances(rec, false, true)
			_ = n.walDelete(meta.TxId)
			delete(n.locks, r)
			n.appMu.Unlock()

			n.mu.Lock()
			if part != nil {
				if part.timer != nil {
					part.timer.Stop()
					part.timer = nil
				}
				part.Finalized = true
				part.Outcome = PhaseAbort
			}
			n.mu.Unlock()

			return &proto.ClientResponse{Success: false, Message: "participant abort"}
		}
	}
	return nil
}

func (n *Node) nextBallotLocked() *proto.BallotNumber {
	if n.promisedBallot != nil && n.promisedBallot.Number > n.localBallotCounter {
		n.localBallotCounter = n.promisedBallot.Number
	}
	n.localBallotCounter++
	n.promisedBallot = &proto.BallotNumber{
		Number: n.localBallotCounter,
		NodeId: n.id,
	}
	return n.promisedBallot
}

func (n *Node) nextElectionTimeout() time.Duration {
	return time.Duration(2000+rand.Intn(400)) * time.Millisecond
}

func (n *Node) resetTimerUnlocked() {
	if n.isFailed {
		return
	}
	if n.isInViewChange {
		if n.timer != nil {
			n.timer.Stop()
			n.timer = nil
		}
		return
	}
	if n.lastLeaderActivity.IsZero() {
		n.lastLeaderActivity = time.Now()
	}
	if n.leaderID == n.id {
		if n.timer != nil {
			n.timer.Stop()
			n.timer = nil
		}
		return
	}
	if n.timer != nil {
		n.timer.Stop()
	}
	timeout := n.nextElectionTimeout()
	n.timer = time.AfterFunc(timeout, func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.isFailed {
			return
		}
		if time.Since(n.lastLeaderActivity) >= timeout {
			go n.startElection(context.Background())
		}
	})
}

func (n *Node) resetTimer() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.resetTimerUnlocked()
}

func (n *Node) startElection(ctx context.Context) bool {

	n.mu.Lock()
	if n.isFailed || n.isInViewChange {
		n.mu.Unlock()
		return false
	}
	n.isInViewChange = true
	n.leaderID = 0

	ballot := n.nextBallotLocked()
	peers := n.clusterPeerIDs()
	q := n.quorumSize()

	var collected []*proto.AcceptLogEntry
	n.mu.Unlock()

	debugLog("[Node %d] Starting election with ballot <%d,%d> (quorum=%d)", n.id, ballot.Number, ballot.NodeId, q)

	type res struct {
		resp *proto.PromiseResponse
		err  error
	}
	resCh := make(chan res, len(peers))

	for _, pid := range peers {
		client, ok := n.peers[pid]
		if !ok {
			continue
		}
		go func(c proto.PaxosNodeClient) {
			cctx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			debugLog("[Node %d] Sending PREPARE ballot=<%d,%d> to peer", n.id, ballot.Number, ballot.NodeId)
			pr, err := c.SendPrepare(cctx, &proto.PrepareRequest{BallotNumber: ballot})
			resCh <- res{resp: pr, err: err}
		}(client)
	}

	promised := 1
	highestBallot := ballot

	waitFor := len(peers)
	for i := 0; i < waitFor; i++ {
		select {
		case r := <-resCh:
			if r.err != nil || r.resp == nil {
				continue
			}
			if ballotGreater(r.resp.BallotNumber, highestBallot) {
				highestBallot = r.resp.BallotNumber
			}
			if r.resp.Promised {
				promised++
				collected = append(collected, r.resp.AcceptLog...)
			}
		case <-ctx.Done():
			n.mu.Lock()
			n.isInViewChange = false
			n.mu.Unlock()
			return false
		}
	}

	if promised < q {
		n.mu.Lock()
		if highestBallot != nil && ballotGreater(highestBallot, n.promisedBallot) {
			n.promisedBallot = highestBallot
			if highestBallot.Number > n.localBallotCounter {
				n.localBallotCounter = highestBallot.Number
			}
			n.leaderID = highestBallot.NodeId
		}
		n.isInViewChange = false
		leaderToCatch := n.leaderID
		n.mu.Unlock()
		if leaderToCatch != 0 {
			go n.requestCatchUp(leaderToCatch)
		}
		debugLog("[Node %d] Election failed (promised=%d, quorum=%d). Highest seen=<%d,%d>", n.id, promised, q, highestBallot.Number, highestBallot.NodeId)
		return false
	}

	n.mu.Lock()
	n.promisedBallot = ballot
	if ballot.Number > n.localBallotCounter {
		n.localBallotCounter = ballot.Number
	}
	n.leaderID = n.id
	n.lastLeaderActivity = time.Now()
	if n.timer != nil {
		n.timer.Stop()
		n.timer = nil
	}
	n.mu.Unlock()

	debugLog("[Node %d] Became leader for cluster %d with ballot <%d,%d>", n.id, n.cluster, ballot.Number, ballot.NodeId)

	n.consolidateAndRebroadcastOnNewLeader(ballot, collected)

	n.mu.Lock()
	n.isInViewChange = false
	n.mu.Unlock()
	return true
}

func (n *Node) proposeAsLeaderLocked(req *proto.ClientRequest) int64 {
	if n.leaderID != n.id || n.isInViewChange {
		return 0
	}
	if n.promisedBallot == nil {
		n.nextBallotLocked()
	}
	seq := n.nextSequenceNumber
	n.nextSequenceNumber++
	slot := n.nextSlot
	n.nextSlot++

	entry := &proto.AcceptLogEntry{
		BallotNumber:   n.promisedBallot,
		SequenceNumber: seq,
		Slot:           slot,
		AcceptedValue: &proto.AcceptValue{
			Value: &proto.AcceptValue_Request{
				Request: req,
			},
		},
		Phase: "",
	}

	n.acceptLog[slot] = entry
	n.pendingRequests[slot] = &pendingRequest{req: req, resp: make(chan *proto.ClientResponse, 1)}
	n.acceptedVotes[slot] = 1
	n.slotSeq[slot] = seq

	go n.broadcastAccept(entry)
	return slot
}

func (n *Node) proposeWithPhaseLocked(tv *proto.TwoPCValue, phase string, reqForReply *proto.ClientRequest) int64 {
	if n.leaderID != n.id || n.isInViewChange {
		return 0
	}
	if n.promisedBallot == nil {
		n.nextBallotLocked()
	}
	var seq int32
	if tv != nil && tv.Meta != nil {
		txid := tv.Meta.TxId
		seq = n.txSeq[txid]
		if seq == 0 {
			seq = n.nextSequenceNumber
			n.nextSequenceNumber++
			n.txSeq[txid] = seq
		}
		tv.Meta.SequenceNumber = int64(seq)
	} else {
		seq = n.nextSequenceNumber
		n.nextSequenceNumber++
	}
	slot := n.nextSlot
	n.nextSlot++

	entry := &proto.AcceptLogEntry{
		BallotNumber:   n.promisedBallot,
		SequenceNumber: seq,
		Slot:           slot,
		AcceptedValue: &proto.AcceptValue{
			Value: &proto.AcceptValue_TwoPc{
				TwoPc: tv,
			},
		},
		Phase: phase,
	}

	n.acceptLog[slot] = entry
	n.pendingRequests[slot] = &pendingRequest{req: reqForReply, resp: make(chan *proto.ClientResponse, 1)}
	n.acceptedVotes[slot] = 1
	n.slotSeq[slot] = seq

	go n.broadcastAccept(entry)
	return slot
}

func (n *Node) pendingRespChan(slot int64) chan *proto.ClientResponse {
	if slot == 0 {
		return nil
	}
	pr, ok := n.pendingRequests[slot]
	if !ok || pr == nil {
		return nil
	}
	return pr.resp
}

func (n *Node) broadcastAccept(entry *proto.AcceptLogEntry) {
	peers := n.clusterPeerIDs()
	req := &proto.AcceptRequest{LogEntry: entry}
	debugLog("[Node %d] Sending ACCEPT seq=%d ballot=<%d,%d> to peers", n.id, entry.SequenceNumber, entry.BallotNumber.Number, entry.BallotNumber.NodeId)

	for _, id := range peers {
		client, ok := n.peers[id]
		if !ok {
			continue
		}
		go func(pid int32, c proto.PaxosNodeClient) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := c.SendAccept(ctx, req)
			if err != nil {
				debugLog("[Node %d] broadcastAccept to %d failed: %v", n.id, pid, err)
			}
		}(id, client)
	}
}

func (n *Node) broadcastCommit(entry *proto.AcceptLogEntry) {
	peers := n.clusterPeerIDs()
	req := &proto.CommitRequest{LogEntry: entry}
	debugLog("[Node %d] Sending COMMIT seq=%d", n.id, entry.SequenceNumber)

	for _, id := range peers {
		client, ok := n.peers[id]
		if !ok {
			continue
		}
		go func(pid int32, c proto.PaxosNodeClient) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := c.SendCommit(ctx, req)
			if err != nil {
				debugLog("[Node %d] broadcastCommit to %d failed: %v", n.id, pid, err)
			}
		}(id, client)
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	n.markCommittedLocked(entry.Slot)
	n.tryExecuteLogsLocked()
}

func (n *Node) getBalance(id int32) (int64, error) {
	var val int64
	err := n.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(dbBucketName)
		if b == nil {
			return fmt.Errorf("bucket missing")
		}
		k := make([]byte, 4)
		binary.BigEndian.PutUint32(k, uint32(id))
		v := b.Get(k)
		if v == nil {
			val = 0
			return nil
		}
		if len(v) != 8 {
			return fmt.Errorf("invalid value length for key %d", id)
		}
		val = int64(binary.BigEndian.Uint64(v))
		return nil
	})
	return val, err
}

func putUint32(buf []byte, v int32) []byte {
	binary.BigEndian.PutUint32(buf, uint32(v))
	return buf[:4]
}

func encodeWalRecord(rec *walRecord) []byte {
	buf := make([]byte, 4+4+8+8+1)
	binary.BigEndian.PutUint32(buf[0:4], uint32(rec.Sender))
	binary.BigEndian.PutUint32(buf[4:8], uint32(rec.Receiver))
	binary.BigEndian.PutUint64(buf[8:16], uint64(rec.SenderBal))
	binary.BigEndian.PutUint64(buf[16:24], uint64(rec.ReceiverBal))
	if len(rec.Phase) > 0 {
		buf[24] = rec.Phase[0]
	}
	return buf
}

func decodeWalRecord(buf []byte) (*walRecord, error) {
	if len(buf) < 25 {
		return nil, fmt.Errorf("invalid wal record length %d", len(buf))
	}
	rec := &walRecord{
		Sender:      int32(binary.BigEndian.Uint32(buf[0:4])),
		Receiver:    int32(binary.BigEndian.Uint32(buf[4:8])),
		SenderBal:   int64(binary.BigEndian.Uint64(buf[8:16])),
		ReceiverBal: int64(binary.BigEndian.Uint64(buf[16:24])),
		Phase:       TxPhase(buf[24:25]),
	}
	return rec, nil
}

func (n *Node) walPut(txID string, rec *walRecord) error {
	if rec == nil {
		return fmt.Errorf("nil wal record")
	}
	return n.db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists(walBucketName)
		if err != nil {
			return err
		}
		return b.Put([]byte(txID), encodeWalRecord(rec))
	})
}

func (n *Node) walGet(txID string) (*walRecord, error) {
	var out *walRecord
	err := n.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(walBucketName)
		if b == nil {
			return fmt.Errorf("wal bucket missing")
		}
		v := b.Get([]byte(txID))
		if v == nil {
			return bolt.ErrBucketNotFound
		}
		rec, err := decodeWalRecord(v)
		if err != nil {
			return err
		}
		out = rec
		return nil
	})
	return out, err
}

func (n *Node) walDelete(txID string) error {
	return n.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(walBucketName)
		if b == nil {
			return nil
		}
		return b.Delete([]byte(txID))
	})
}

func (n *Node) send2PCCommit(meta *proto.CrossShardMeta, tx *proto.Transaction) {
	if meta == nil || tx == nil {
		return
	}
	leader := clusterLeaderFor(int(meta.ParticipantCluster))
	client, ok := n.peers[leader]
	if !ok {
		return
	}

	ackCh := make(chan struct{}, 1)
	n.mu.Lock()
	n.coordAwaitAck[meta.TxId] = ackCh
	n.mu.Unlock()

	go func() {
		defer func() {
			n.mu.Lock()
			delete(n.coordAwaitAck, meta.TxId)
			n.mu.Unlock()
		}()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			_, err := client.TwoPCCommit(ctx, &proto.Commit2PCRequest{Meta: meta, Tx: tx})
			cancel()

			if err != nil {
				debugLog("[Node %d] Retry 2PC Commit for %s: %v", n.id, meta.TxId, err)
			}

			select {
			case <-ackCh:
				debugLog("[Node %d] ACK received for Commit %s", n.id, meta.TxId)
				return
			case <-time.After(500 * time.Millisecond):
			}
		}
	}()
}

func (n *Node) send2PCAbort(meta *proto.CrossShardMeta, tx *proto.Transaction) {
	if meta == nil || tx == nil {
		return
	}
	leader := clusterLeaderFor(int(meta.ParticipantCluster))
	client, ok := n.peers[leader]
	if !ok {
		return
	}
	ackCh := make(chan struct{}, 1)
	n.mu.Lock()
	n.coordAwaitAck[meta.TxId] = ackCh
	n.mu.Unlock()
	go func() {
		defer func() {
			n.mu.Lock()
			delete(n.coordAwaitAck, meta.TxId)
			n.mu.Unlock()
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()

		_, err := client.TwoPCAbort(ctx, &proto.Abort2PCRequest{Meta: meta, Tx: tx})
		if err != nil {
			debugLog("[Node %d] Failed to send 2PC Abort (best effort): %v", n.id, err)
		}
	}()
}

func (n *Node) TwoPCAck(ctx context.Context, req *proto.Ack2PCRequest) (*proto.Ack2PCResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if ch, ok := n.coordAwaitAck[req.Meta.TxId]; ok {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	if t := n.coordTimers[req.Meta.TxId]; t != nil {
		t.Stop()
	}
	delete(n.coordTimers, req.Meta.TxId)
	return &proto.Ack2PCResponse{Meta: req.Meta}, nil
}

func (n *Node) send2PCAck(req *proto.Ack2PCRequest) {
	if req == nil || req.Meta == nil {
		return
	}
	leader := clusterLeaderFor(int(req.Meta.CoordinatorCluster))
	client, ok := n.peers[leader]
	if !ok {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()
		_, err := client.TwoPCAck(ctx, req)
		if err != nil {
			debugLog("[Node %d] Failed to send 2PC Ack: %v", n.id, err)
		}
	}()
}

func (n *Node) restoreBalances(rec *walRecord, restoreSender, restoreReceiver bool) error {
	if rec == nil {
		return nil
	}
	return n.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(dbBucketName)
		if b == nil {
			return fmt.Errorf("bucket missing")
		}
		k := make([]byte, 4)
		if restoreSender {
			buf := make([]byte, 8)
			binary.BigEndian.PutUint64(buf, uint64(rec.SenderBal))
			if err := b.Put(putUint32(k, rec.Sender), buf); err != nil {
				return err
			}
		}
		if restoreReceiver {
			buf := make([]byte, 8)
			binary.BigEndian.PutUint64(buf, uint64(rec.ReceiverBal))
			if err := b.Put(putUint32(k, rec.Receiver), buf); err != nil {
				return err
			}
		}
		return nil
	})
}

func (n *Node) setBalance(id int32, newVal int64) error {
	return n.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(dbBucketName)
		if b == nil {
			return fmt.Errorf("bucket missing")
		}
		k := make([]byte, 4)
		binary.BigEndian.PutUint32(k, uint32(id))
		v := make([]byte, 8)
		binary.BigEndian.PutUint64(v, uint64(newVal))
		return b.Put(k, v)
	})
}

func (n *Node) resetBalances() error {
	return n.db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists(dbBucketName)
		if err != nil {
			return err
		}
		k := make([]byte, 4)
		v := make([]byte, 8)

		for id := int32(1); id <= int32(numKeys); id++ {
			if shardForKey(id) != n.cluster {
				continue
			}
			binary.BigEndian.PutUint32(k, uint32(id))
			binary.BigEndian.PutUint64(v, uint64(10))
			if err := b.Put(k, v); err != nil {
				return err
			}
		}
		return nil
	})
}

func getConsistencyLevel(reqID string) string {
	parts := strings.Split(reqID, "|")
	if len(parts) > 1 {
		return strings.ToLower(parts[len(parts)-1])
	}
	return "sequential"
}

func (n *Node) verifyLeadership(ctx context.Context) error {
	peers := n.clusterPeerIDs()
	needed := n.quorumSize()
	votes := 1

	type res struct {
		ok bool
	}
	resCh := make(chan res, len(peers))

	for _, pid := range peers {
		client, ok := n.peers[pid]
		if !ok {
			continue
		}
		go func(c proto.PaxosNodeClient) {
			pctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
			defer cancel()
			resp, err := c.GetStatus(pctx, &proto.Empty{})
			if err == nil && resp != nil {
				resCh <- res{ok: true}
			} else {
				resCh <- res{ok: false}
			}
		}(client)
	}

	timeout := time.After(300 * time.Millisecond)
	for i := 0; i < len(peers); i++ {
		select {
		case r := <-resCh:
			if r.ok {
				votes++
			}
			if votes >= needed {
				return nil
			}
		case <-timeout:
			return fmt.Errorf("verifyLeadership timeout")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return fmt.Errorf("quorum lost")
}

func (n *Node) HandleClientRequest(ctx context.Context, req *proto.ClientRequest) (*proto.ClientResponse, error) {
	debugLog("[Node %d] Received client transaction: %v", n.id, req.Transaction)

	if n.rebuilding {
		return &proto.ClientResponse{Success: false, Message: "node rebuilding"}, nil
	}
	n.mu.Lock()
	if n.isInViewChange {
		n.mu.Unlock()
		return nil, nil
	}
	key := dedupKey(req)
	if resp, ok := n.clientReplies[key]; ok {
		n.mu.Unlock()
		debugLog("[Node %d] Dedup hit for %s, returning cached response", n.id, key)
		return resp, nil
	}
	if last, ok := n.clientLastTimestamp[req.ClientId]; ok && req.Timestamp <= last {
		if resp, ok := n.clientReplies[key]; ok {
			n.mu.Unlock()
			return resp, nil
		}
	}
	n.mu.Unlock()

	senderNum, err := strconv.Atoi(req.Transaction.Sender)
	if err == nil {
		targetShard := shardForKey(int32(senderNum))
		if targetShard != n.cluster {
			debugLog("[Node %d] Rejecting request for shard %d (I am shard %d)", n.id, targetShard, n.cluster)
			return &proto.ClientResponse{
				Success:  false,
				LeaderId: clusterLeaderFor(targetShard),
				Message:  "wrong shard",
			}, nil
		}
	}

	tx := req.Transaction
	isRO, isIntra, sID, rID, err := classifyTransaction(tx)
	if err != nil {
		return &proto.ClientResponse{
			Success:  false,
			LeaderId: n.id,
			Message:  fmt.Sprintf("bad transaction: %v", err),
		}, nil
	}

	n.mu.Lock()
	if n.isFailed {
		n.mu.Unlock()
		return nil, fmt.Errorf("node %d is failed", n.id)
	}
	leader := n.leaderID
	isLeader := (leader == n.id)
	n.mu.Unlock()

	if !isLeader {
		n.mu.Lock()
		if n.isInViewChange {
			n.mu.Unlock()
			return nil, nil
		}
		n.mu.Unlock()
		client, ok := n.peers[leader]
		if ok {
			debugLog("[Node %d] Redirecting request to known leader %d", n.id, leader)
			resp, err := client.HandleClientRequest(ctx, req)
			if err == nil {
				return resp, nil
			}
			debugLog("[Node %d] Redirect to leader %d failed: %v", n.id, leader, err)
		}

		n.mu.Lock()
		n.leaderID = 0
		if !n.isFailed && !n.rebuilding && !n.isInViewChange {
			go n.startElection(context.Background())
		}
		n.resetTimerUnlocked()
		n.mu.Unlock()
		return nil, nil
	}

	if isRO || isIntra {

		if isIntra {
			txID := fmt.Sprintf("%s-%d", req.ClientId, req.Timestamp)
			n.appMu.Lock()
			if owner, ok := n.locks[sID]; ok && owner != txID {
				n.appMu.Unlock()
				debugLog("[Node %d] Pre-lock conflict on sender %d held by %s (skip)", n.id, sID, owner)
				return nil, nil
			}
			if owner, ok := n.locks[rID]; ok && owner != txID {
				n.appMu.Unlock()
				debugLog("[Node %d] Pre-lock conflict on receiver %d held by %s (skip)", n.id, rID, owner)
				return nil, nil
			}
			n.locks[sID] = txID
			n.locks[rID] = txID
			debugLog("[Node %d] Pre-locks acquired sender=%d receiver=%d tx=%s", n.id, sID, rID, txID)
			n.appMu.Unlock()
		}

		if isRO {
			resp, err := n.handleReadOnly(ctx, req, sID)
			if err == nil && resp != nil && key != "" {
				n.mu.Lock()
				n.clientReplies[key] = resp
				n.clientLastTimestamp[req.ClientId] = req.Timestamp
				n.mu.Unlock()
			}
			return resp, err
		}

		n.mu.Lock()
		if slot, ok := n.inflight[key]; ok {
			if pr, ok2 := n.pendingRequests[slot]; ok2 && pr != nil && pr.resp != nil {
				respCh := pr.resp
				n.mu.Unlock()
				select {
				case resp := <-respCh:
					return resp, nil
				case <-ctx.Done():
					return &proto.ClientResponse{
						Success:  false,
						LeaderId: n.id,
						Message:  "timeout waiting for commit",
					}, nil
				}
			}
		}
		if n.isFailed {
			n.mu.Unlock()
			n.appMu.Lock()
			delete(n.locks, sID)
			delete(n.locks, rID)
			n.appMu.Unlock()
			return nil, fmt.Errorf("node %d is failed", n.id)
		}

		slot := n.proposeAsLeaderLocked(req)

		if slot == 0 {
			n.mu.Unlock()
			n.appMu.Lock()
			delete(n.locks, sID)
			delete(n.locks, rID)
			n.appMu.Unlock()
			return &proto.ClientResponse{
				Success:  false,
				LeaderId: 0,
				Message:  "proposal failed (lost leadership)",
			}, nil
		}

		pr := n.pendingRequests[slot]
		respCh := pr.resp
		if key != "" {
			n.inflight[key] = slot
		}
		n.mu.Unlock()

		consistency := getConsistencyLevel(req.RequestId)

		if consistency == "eventual" {
			go func() {
				select {
				case <-respCh:
				case <-time.After(10 * time.Second):
					debugLog("[Node %d] Eventual intra-shard tx timed out in background", n.id)
				}
			}()
			return &proto.ClientResponse{
				Success:  true,
				LeaderId: n.id,
				Message:  "intra-shard (eventual) queued",
			}, nil
		}

		select {
		case resp := <-respCh:
			return resp, nil
		case <-ctx.Done():
			return &proto.ClientResponse{
				Success:  false,
				LeaderId: n.id,
				Message:  "timeout waiting for commit",
			}, nil
		}
	}
	return n.handleCrossShard(ctx, req, sID, rID)
}

func (n *Node) handleReadOnly(ctx context.Context, req *proto.ClientRequest, sID int32) (*proto.ClientResponse, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	n.mu.Lock()
	if n.isFailed {
		n.mu.Unlock()
		return nil, fmt.Errorf("node failed")
	}
	if n.leaderID != n.id {
		n.mu.Unlock()
		return nil, nil
	}
	n.mu.Unlock()
	consistency := getConsistencyLevel(req.RequestId)

	if consistency == "linearizable" {
		if err := n.verifyLeadership(ctx); err != nil {
			debugLog("[Node %d] Linearizable read failed: %v", n.id, err)
			n.mu.Lock()
			n.leaderID = 0
			n.mu.Unlock()
			return nil, nil
		}
	}

	txID := fmt.Sprintf("%s-%d", req.ClientId, req.Timestamp)
	var bal int64
	var err error

	lockedByOther := func() bool {
		n.appMu.Lock()
		defer n.appMu.Unlock()

		if owner, ok := n.locks[sID]; ok && owner != txID {
			return true
		}
		bal, err = n.getBalance(sID)
		return false
	}()

	if lockedByOther {
		return nil, nil
	}
	if err != nil {
		return &proto.ClientResponse{Success: false, LeaderId: n.id, Message: fmt.Sprintf("read error: %v", err)}, nil
	}

	return &proto.ClientResponse{
		Success:  true,
		LeaderId: n.id,
		Message:  fmt.Sprintf("balance(%d)=%d", sID, bal),
	}, nil
}
func (n *Node) handleIntraShard(req *proto.ClientRequest, sID, rID int32) (*proto.ClientResponse, error) {
	amt := req.Transaction.Amount
	txID := fmt.Sprintf("%s-%d", req.ClientId, req.Timestamp)

	n.appMu.Lock()
	if owner, ok := n.locks[sID]; ok && owner != txID {
		debugLog("[Node %d] IntraShard lock busy on sender %d held by %s", n.id, sID, owner)
		n.appMu.Unlock()
		return nil, nil
	}
	if owner, ok := n.locks[rID]; ok && owner != txID {
		debugLog("[Node %d] IntraShard lock busy on receiver %d held by %s", n.id, rID, owner)
		n.appMu.Unlock()
		return nil, nil
	}
	n.locks[sID] = txID
	n.locks[rID] = txID
	debugLog("[Node %d] IntraShard locks acquired sender=%d receiver=%d tx=%s", n.id, sID, rID, txID)
	n.appMu.Unlock()

	defer func() {
		n.appMu.Lock()
		delete(n.locks, sID)
		delete(n.locks, rID)
		debugLog("[Node %d] IntraShard locks released sender=%d receiver=%d tx=%s", n.id, sID, rID, txID)
		n.appMu.Unlock()
	}()
	n.appMu.Lock()
	err := n.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(dbBucketName)
		if b == nil {
			return fmt.Errorf("bucket missing")
		}
		sKey := make([]byte, 4)
		putUint32(sKey, sID)
		sv := b.Get(sKey)
		var sBal int64
		if sv != nil {
			if len(sv) != 8 {
				return fmt.Errorf("invalid sender value len")
			}
			sBal = int64(binary.BigEndian.Uint64(sv))
		}
		if sBal < int64(amt) {
			return errInsufficientFunds
		}
		rKey := make([]byte, 4)
		putUint32(rKey, rID)
		rv := b.Get(rKey)
		var rBal int64
		if rv != nil {
			if len(rv) != 8 {
				return fmt.Errorf("invalid receiver value len")
			}
			rBal = int64(binary.BigEndian.Uint64(rv))
		}
		bufSender := make([]byte, 8)
		binary.BigEndian.PutUint64(bufSender, uint64(sBal-int64(amt)))
		if err := b.Put(sKey, bufSender); err != nil {
			return err
		}

		bufReceiver := make([]byte, 8)
		binary.BigEndian.PutUint64(bufReceiver, uint64(rBal+int64(amt)))
		return b.Put(rKey, bufReceiver)
	})
	n.appMu.Unlock()
	if errors.Is(err, errInsufficientFunds) {
		debugLog("[Node %d] IntraShard insufficient funds sender=%d amt=%d tx=%s", n.id, sID, amt, txID)
		return &proto.ClientResponse{
			Success:  false,
			LeaderId: n.id,
			Message:  "insufficient funds",
		}, nil
	}
	if err != nil {
		return &proto.ClientResponse{
			Success:  false,
			LeaderId: n.id,
			Message:  fmt.Sprintf("apply error: %v", err),
		}, nil
	}
	debugLog("[Node %d] IntraShard transfer sender=%d->receiver=%d amt=%d tx=%s",
		n.id, sID, rID, amt, txID)

	return &proto.ClientResponse{
		Success:  true,
		LeaderId: n.id,
		Message:  fmt.Sprintf("intra-shard transfer %d->%d amt=%d OK", sID, rID, amt),
	}, nil
}

func (n *Node) handleCrossShard(ctx context.Context, req *proto.ClientRequest, sID, rID int32) (*proto.ClientResponse, error) {
	txID := fmt.Sprintf("%s-%d", req.ClientId, req.Timestamp)
	cs := shardForKey(sID)
	cr := shardForKey(rID)
	n.mu.Lock()
	if coord, ok := n.coordinatorTxs[txID]; ok && coord.Finalized {
		n.mu.Unlock()
		success := (coord.Outcome == PhaseCommit)
		msg := "already committed"
		if !success {
			msg = "already aborted"
		}
		return &proto.ClientResponse{Success: success, Message: msg, LeaderId: n.id}, nil
	}
	n.mu.Unlock()

	n.appMu.Lock()
	if owner, locked := n.locks[sID]; locked && owner != txID {
		n.appMu.Unlock()
		debugLog("[Node %d] Cross-shard Pre-check Failed: Sender %d locked by %s", n.id, sID, owner)
		return &proto.ClientResponse{Success: false, LeaderId: n.id, Message: "sender locked (pre-check)"}, nil
	}
	bal, err := n.getBalance(sID)
	n.appMu.Unlock()

	if err != nil {
		return &proto.ClientResponse{Success: false, LeaderId: n.id, Message: "db error reading balance"}, nil
	}
	if bal < int64(req.Transaction.Amount) {
		debugLog("[Node %d] Cross-shard Pre-check Failed: Insufficient funds %d < %d", n.id, bal, req.Transaction.Amount)
		return &proto.ClientResponse{Success: false, LeaderId: n.id, Message: "insufficient funds (pre-check)"}, nil
	}

	meta := &proto.CrossShardMeta{
		TxId:               txID,
		CoordinatorCluster: int32(cs),
		ParticipantCluster: int32(cr),
		SequenceNumber:     0,
	}
	tv := &proto.TwoPCValue{Meta: meta, Tx: req.Transaction}

	doLocalAbort := func(reason string) (*proto.ClientResponse, error) {
		n.mu.Lock()
		aSlot := n.proposeWithPhaseLocked(tv, "A", req)
		aRespCh := n.pendingRespChan(aSlot)
		n.mu.Unlock()

		select {
		case resp := <-aRespCh:
			if resp != nil {
				resp.Message = fmt.Sprintf("Aborted: %s", reason)
			}
			return resp, nil
		case <-ctx.Done():
			return &proto.ClientResponse{Success: false, LeaderId: n.id, Message: "timeout committing abort"}, nil
		}
	}

	participantLeader := clusterLeaderFor(cr)
	participantClient, ok := n.peers[participantLeader]

	if !ok {
		return doLocalAbort("participant leader unavailable")
	}

	prepReq := &proto.Prepare2PCRequest{Meta: meta, Tx: req.Transaction}
	pctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()

	prepResp, err := participantClient.TwoPCPrepare(pctx, prepReq)

	if err != nil || prepResp == nil || !prepResp.Prepared {
		go func() {
			ctxA, cA := context.WithTimeout(context.Background(), time.Second)
			if pc, exists := n.peers[participantLeader]; exists {
				pc.TwoPCAbort(ctxA, &proto.Abort2PCRequest{Meta: meta, Tx: req.Transaction})
			}
			cA()
		}()
		return doLocalAbort("participant reject/timeout")
	}
	n.mu.Lock()
	pSlot := n.proposeWithPhaseLocked(tv, "P", nil)
	pRespCh := n.pendingRespChan(pSlot)
	n.mu.Unlock()

	prepTimeout := time.After(1 * time.Second)
	select {
	case pResp := <-pRespCh:
		if pResp == nil || !pResp.Success {
			return &proto.ClientResponse{Success: false, LeaderId: n.id, Message: "local prepare failed"}, nil
		}
	case <-prepTimeout:
		go func() {
			ctxA, cA := context.WithTimeout(context.Background(), time.Second)
			if pc, exists := n.peers[participantLeader]; exists {
				pc.TwoPCAbort(ctxA, &proto.Abort2PCRequest{Meta: meta, Tx: req.Transaction})
			}
			cA()
		}()
		return doLocalAbort("local prepare timeout")
	case <-ctx.Done():
		return doLocalAbort("client timeout during prepare")
	}
	n.mu.Lock()
	commitSlot := n.proposeWithPhaseLocked(tv, "C", req)
	cRespCh := n.pendingRespChan(commitSlot)

	abortCh := make(chan struct{}, 1)
	timer := time.AfterFunc(3*time.Second, func() {
		select {
		case abortCh <- struct{}{}:
		default:
		}
	})
	n.coordTimers[txID] = timer
	n.mu.Unlock()
	consistency := getConsistencyLevel(req.RequestId)

	if consistency == "eventual" {
		go func() {
			select {
			case <-cRespCh:
				n.mu.Lock()
				if t := n.coordTimers[txID]; t != nil {
					t.Stop()
				}
				delete(n.coordTimers, txID)
				n.mu.Unlock()
			case <-abortCh:
			}
		}()
		return &proto.ClientResponse{Success: true, Message: "cross-shard (eventual) queued"}, nil
	}
	select {
	case <-abortCh:
		return doLocalAbort("coordinator commit timeout")
	case resp := <-cRespCh:
		n.mu.Lock()
		if t := n.coordTimers[txID]; t != nil {
			t.Stop()
		}
		delete(n.coordTimers, txID)
		n.mu.Unlock()
		return resp, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (n *Node) SendPrepare(ctx context.Context, req *proto.PrepareRequest) (*proto.PromiseResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.isFailed || n.rebuilding {
		return nil, fmt.Errorf("node %d is failed", n.id)
	}

	n.lastLeaderActivity = time.Now()
	debugLog("[Node %d] Received PREPARE ballot=<%d,%d>", n.id, req.BallotNumber.Number, req.BallotNumber.NodeId)

	if ballotGreater(req.BallotNumber, n.promisedBallot) {
		n.promisedBallot = req.BallotNumber
		if req.BallotNumber.Number > n.localBallotCounter {
			n.localBallotCounter = req.BallotNumber.Number
		}
		n.leaderID = req.BallotNumber.NodeId
		n.lastLeaderActivity = time.Now()
		n.resetTimerUnlocked()
		debugLog("[Node %d] Promising ballot=<%d,%d> (leader now %d)", n.id, n.promisedBallot.Number, n.promisedBallot.NodeId, n.leaderID)
		var logSlice []*proto.AcceptLogEntry
		for seq, entry := range n.acceptLog {
			if entry == nil {
				continue
			}
			_ = seq
			logSlice = append(logSlice, entry)
		}

		return &proto.PromiseResponse{
			Promised:     true,
			BallotNumber: n.promisedBallot,
			AcceptLog:    logSlice,
		}, nil
	}
	return &proto.PromiseResponse{
		Promised:     false,
		BallotNumber: n.promisedBallot,
		AcceptLog:    nil,
	}, nil
}

func (n *Node) SendNewView(ctx context.Context, req *proto.NewViewRequest) (*proto.NewViewResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.isFailed || n.rebuilding {
		return nil, fmt.Errorf("node %d is failed", n.id)
	}
	debugLog("[Node %d] Received NEW-VIEW ballot=<%d,%d>", n.id, req.BallotNumber.Number, req.BallotNumber.NodeId)

	if ballotGreater(req.BallotNumber, n.promisedBallot) {
		n.promisedBallot = req.BallotNumber
		if req.BallotNumber.Number > n.localBallotCounter {
			n.localBallotCounter = req.BallotNumber.Number
		}
		n.leaderID = req.BallotNumber.NodeId
		for _, e := range req.AcceptLog {
			if e == nil {
				continue
			}
			n.acceptLog[e.Slot] = e
		}
		n.resetTimerUnlocked()
	}

	n.viewLog = append(n.viewLog, req)
	return &proto.NewViewResponse{}, nil
}

func (n *Node) SendAccept(ctx context.Context, req *proto.AcceptRequest) (*proto.AcceptResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.isFailed || n.rebuilding {
		return nil, fmt.Errorf("node %d is failed", n.id)
	}

	entry := req.LogEntry
	if entry == nil {
		return &proto.AcceptResponse{}, nil
	}
	if n.leaderID != entry.BallotNumber.NodeId {
		return &proto.AcceptResponse{}, nil
	}
	debugLog("[Node %d] Received ACCEPT slot=%d seq=%d ballot=<%d,%d>", n.id, entry.Slot, entry.SequenceNumber, entry.BallotNumber.Number, entry.BallotNumber.NodeId)

	if !ballotGreaterOrEqual(entry.BallotNumber, n.promisedBallot) {
		debugLog("[Node %d] Rejecting ACCEPT for slot=%d (old ballot)", n.id, entry.Slot)
		return &proto.AcceptResponse{}, nil
	}

	if tv := entry.GetAcceptedValue().GetTwoPc(); tv != nil && entry.Phase == "P" {
		meta := tv.Meta
		tx := tv.Tx
		if meta != nil && tx != nil {
			txID := meta.TxId
			coord := int(meta.CoordinatorCluster)
			part := int(meta.ParticipantCluster)
			switch n.cluster {
			case coord:
				sID, _ := strconv.Atoi(tx.Sender)
				s := int32(sID)
				if owner, ok := n.locks[s]; ok && owner != txID {
					debugLog("[Node %d] 2PC ACCEPT P conflict on sender %d held by %s", n.id, s, owner)
					return &proto.AcceptResponse{}, nil
				}
				if _, err := n.walGet(txID); err != nil {
					sBal, _ := n.getBalance(s)
					rBal, _ := n.getBalance(int32(coord))
					_ = n.walPut(txID, &walRecord{Sender: s, Receiver: int32(coord), SenderBal: sBal, ReceiverBal: rBal, Phase: PhasePrepare})
				}
				n.locks[s] = txID
			case part:
				rID, _ := strconv.Atoi(tx.Receiver)
				r := int32(rID)
				if owner, ok := n.locks[r]; ok && owner != txID {
					debugLog("[Node %d] 2PC ACCEPT P conflict on receiver %d held by %s", n.id, r, owner)
					return &proto.AcceptResponse{}, nil
				}
				if _, err := n.walGet(txID); err != nil {
					rBal, _ := n.getBalance(r)
					_ = n.walPut(txID, &walRecord{Sender: 0, Receiver: r, SenderBal: 0, ReceiverBal: rBal, Phase: PhasePrepare})
				}
				n.locks[r] = txID
			}
		}
	}

	n.promisedBallot = entry.BallotNumber
	if entry.BallotNumber.Number > n.localBallotCounter {
		n.localBallotCounter = entry.BallotNumber.Number
	}
	n.leaderID = entry.BallotNumber.NodeId
	n.lastLeaderActivity = time.Now()
	n.resetTimerUnlocked()

	slot := entry.Slot
	n.acceptLog[slot] = entry
	debugLog("[Node %d] Received ACCEPT slot=%d seq=%d ballot=<%d,%d>", n.id, slot, entry.SequenceNumber, entry.BallotNumber.Number, entry.BallotNumber.NodeId)
	if val := entry.AcceptedValue; val != nil {
		if creq := val.GetRequest(); creq != nil {
			if _, ok := n.pendingRequests[slot]; !ok {
				n.pendingRequests[slot] = &pendingRequest{
					req:  creq,
					resp: make(chan *proto.ClientResponse, 1),
				}
			}
		}
	}

	if n.leaderID != n.id {
		leaderID := n.leaderID
		leaderClient, ok := n.peers[leaderID]
		if ok {
			go func() {
				debugLog("[Node %d] Sending ACCEPTED to leader %d slot=%d", n.id, leaderID, slot)
				ar := &proto.AcceptedRequest{LogEntry: entry}
				cctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				_, err := leaderClient.SendAccepted(cctx, ar)
				if err != nil {
					debugLog("[Node %d] Failed to send Accepted to leader %d: %v", n.id, leaderID, err)
				}
			}()
		}
	}

	return &proto.AcceptResponse{}, nil
}

func (n *Node) SendAccepted(ctx context.Context, req *proto.AcceptedRequest) (*proto.AcceptedResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.isFailed || n.rebuilding {
		return nil, fmt.Errorf("node %d is failed", n.id)
	}
	if req.LogEntry != nil {
		debugLog("[Node %d] Received ACCEPTED seq=%d ballot=<%d,%d>", n.id, req.LogEntry.SequenceNumber, req.LogEntry.BallotNumber.Number, req.LogEntry.BallotNumber.NodeId)
	}
	n.resetTimerUnlocked()
	if n.leaderID != n.id {
		go n.requestCatchUp(n.leaderID)
		return &proto.AcceptedResponse{}, nil
	}

	entry := req.LogEntry
	if entry == nil {
		return &proto.AcceptedResponse{}, nil
	}

	slot := entry.Slot

	if existing, ok := n.acceptLog[slot]; !ok || existing == nil {
		n.acceptLog[slot] = entry
	}

	n.acceptedVotes[slot]++
	votes := n.acceptedVotes[slot]
	q := n.quorumSize()

	if votes >= q && !n.committedLog[slot] {

		debugLog("[Node %d] Quorum ACCEPTED for slot=%d (votes=%d >= %d), committing.",
			n.id, slot, votes, q)
		n.markCommittedLocked(slot)

		n.tryExecuteLogsLocked()

		entryCopy := n.acceptLog[slot]
		go n.broadcastCommit(entryCopy)
	}

	return &proto.AcceptedResponse{}, nil
}

func (n *Node) SendCommit(ctx context.Context, req *proto.CommitRequest) (*proto.CommitResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.isFailed || n.rebuilding {
		return nil, fmt.Errorf("node %d is failed", n.id)
	}
	n.resetTimerUnlocked()

	entry := req.LogEntry
	if entry == nil {
		return &proto.CommitResponse{}, nil
	}
	debugLog("[Node %d] Received COMMIT slot=%d seq=%d ballot=<%d,%d>", n.id, entry.Slot, entry.SequenceNumber, entry.BallotNumber.Number, entry.BallotNumber.NodeId)

	slot := entry.Slot

	if existing, ok := n.acceptLog[slot]; !ok || existing == nil {
		n.acceptLog[slot] = entry
	}
	if val := entry.AcceptedValue; val != nil {
		if creq := val.GetRequest(); creq != nil {
			if _, ok := n.pendingRequests[slot]; !ok {
				n.pendingRequests[slot] = &pendingRequest{
					req:  creq,
					resp: make(chan *proto.ClientResponse, 1),
				}
			}
		}
	}

	n.lastLeaderActivity = time.Now()
	n.markCommittedLocked(slot)

	n.tryExecuteLogsLocked()

	return &proto.CommitResponse{}, nil
}

func (n *Node) TwoPCPrepare(ctx context.Context, req *proto.Prepare2PCRequest) (*proto.Prepare2PCResponse, error) {
	debugLog("[Node %d] TwoPCPrepare: tx=%s", n.id, req.Meta.TxId)
	n.mu.Lock()

	if n.isFailed {
		n.mu.Unlock()
		return nil, fmt.Errorf("node %d failed", n.id)
	}
	if n.isInViewChange {
		n.mu.Unlock()
		return nil, nil
	}
	if n.leaderID != n.id {
		n.mu.Unlock()
		return nil, fmt.Errorf("not leader")
	}

	rID, _ := strconv.Atoi(req.Tx.Receiver)
	n.appMu.Lock()
	owner, locked := n.locks[int32(rID)]
	isLockedByOther := locked && owner != req.Meta.TxId
	n.appMu.Unlock()
	if isLockedByOther {
		debugLog("[Node %d] TwoPCPrepare Locked! Proposing ABORT for %s", n.id, req.Meta.TxId)
		slot := n.proposeWithPhaseLocked(&proto.TwoPCValue{Meta: req.Meta, Tx: req.Tx}, "A", nil)
		respCh := n.pendingRespChan(slot)
		n.mu.Unlock()
		select {
		case <-respCh:
			return &proto.Prepare2PCResponse{Meta: req.Meta, Prepared: false}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	slot := n.proposeWithPhaseLocked(&proto.TwoPCValue{Meta: req.Meta, Tx: req.Tx}, "P", nil)
	respCh := n.pendingRespChan(slot)
	n.mu.Unlock()

	select {
	case resp := <-respCh:
		success := (resp != nil && resp.Success)
		return &proto.Prepare2PCResponse{Meta: req.Meta, Prepared: success}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (n *Node) TwoPCCommit(ctx context.Context, req *proto.Commit2PCRequest) (*proto.Commit2PCResponse, error) {
	debugLog("[Node %d] TwoPCCommit: tx=%s", n.id, req.Meta.TxId)
	n.mu.Lock()
	if n.isFailed {
		n.mu.Unlock()
		return nil, fmt.Errorf("node %d failed", n.id)
	}
	if part, ok := n.participantTxs[req.Meta.TxId]; ok {
		if part.Finalized || part.Outcome == PhaseCommit {
			n.mu.Unlock()
			debugLog("[Node %d] Ignoring duplicate TwoPCCommit for tx=%s", n.id, req.Meta.TxId)
			go n.send2PCAck(&proto.Ack2PCRequest{Meta: req.Meta, Commit: true})
			return &proto.Commit2PCResponse{Meta: req.Meta}, nil
		}
	}
	if n.isInViewChange {
		n.mu.Unlock()
		return nil, nil
	}
	if n.leaderID != n.id {
		leader := n.leaderID
		client, ok := n.peers[leader]
		n.mu.Unlock()
		if ok {
			return client.TwoPCCommit(ctx, req)
		}
		return &proto.Commit2PCResponse{Meta: req.Meta}, nil
	}
	slot := n.proposeWithPhaseLocked(&proto.TwoPCValue{Meta: req.Meta, Tx: req.Tx}, "C", nil)
	var respCh chan *proto.ClientResponse
	if pr, ok := n.pendingRequests[slot]; ok {
		respCh = pr.resp
	}
	n.mu.Unlock()

	select {
	case <-respCh:
		go n.send2PCAck(&proto.Ack2PCRequest{Meta: req.Meta, Commit: true})
	case <-ctx.Done():
	}
	return &proto.Commit2PCResponse{Meta: req.Meta}, nil
}

func (n *Node) TwoPCAbort(ctx context.Context, req *proto.Abort2PCRequest) (*proto.Abort2PCResponse, error) {
	debugLog("[Node %d] TwoPCAbort: tx=%s", n.id, req.Meta.TxId)
	n.mu.Lock()
	if n.isFailed {
		n.mu.Unlock()
		return nil, fmt.Errorf("node %d failed", n.id)
	}
	if part, ok := n.participantTxs[req.Meta.TxId]; ok {
		if part.Finalized || part.Outcome == PhaseAbort {
			n.mu.Unlock()
			debugLog("[Node %d] Ignoring duplicate TwoPCAbort for tx=%s", n.id, req.Meta.TxId)
			go n.send2PCAck(&proto.Ack2PCRequest{Meta: req.Meta, Commit: false})
			return &proto.Abort2PCResponse{Meta: req.Meta}, nil
		}
	}
	if n.isInViewChange {
		n.mu.Unlock()
		return nil, nil
	}
	if n.leaderID != n.id {
		leader := n.leaderID
		client, ok := n.peers[leader]
		n.mu.Unlock()
		if ok {
			return client.TwoPCAbort(ctx, req)
		}
		return &proto.Abort2PCResponse{Meta: req.Meta}, nil
	}
	slot := n.proposeWithPhaseLocked(&proto.TwoPCValue{Meta: req.Meta, Tx: req.Tx}, "A", nil)
	var respCh chan *proto.ClientResponse
	if pr, ok := n.pendingRequests[slot]; ok {
		respCh = pr.resp
	}
	n.mu.Unlock()

	select {
	case <-respCh:
		go n.send2PCAck(&proto.Ack2PCRequest{Meta: req.Meta, Commit: false})
	case <-ctx.Done():
	}
	return &proto.Abort2PCResponse{Meta: req.Meta}, nil
}

func (n *Node) FailNode(ctx context.Context, _ *proto.Empty) (*proto.Empty, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.isFailed = true
	if n.timer != nil {
		n.timer.Stop()
		n.timer = nil
	}
	debugLog("[Node %d] Marked as FAILED", n.id)
	return &proto.Empty{}, nil
}

func (n *Node) RecoverNode(ctx context.Context, _ *proto.Empty) (*proto.Empty, error) {
	n.mu.Lock()
	n.isFailed = false
	n.lastLeaderActivity = time.Now()
	n.resetTimerUnlocked()
	n.mu.Unlock()
	debugLog("[Node %d] RECOVERED (Intra-Set). Attempting to catch up...", n.id)
	n.requestCatchUp(n.leaderID)
	return &proto.Empty{}, nil
}

func (n *Node) ResetState(ctx context.Context, _ *proto.Empty) (*proto.Empty, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	debugLog("[Node %d] --- HARD RESET INITIATED ---", n.id)
	if n.timer != nil {
		n.timer.Stop()
		n.timer = nil
	}
	for _, t := range n.coordTimers {
		t.Stop()
	}
	for _, p := range n.participantTxs {
		if p.timer != nil {
			p.timer.Stop()
		}
	}
	n.isFailed = false
	n.rebuilding = false
	n.isInViewChange = false
	n.leaderID = initialClusterLeader[n.cluster]
	n.promisedBallot = nil
	n.localBallotCounter = 0

	n.acceptLog = make(map[int64]*proto.AcceptLogEntry)
	n.committedLog = make(map[int64]bool)
	n.executedLog = make(map[int64]bool)
	n.acceptedVotes = make(map[int64]int)
	n.pendingRequests = make(map[int64]*pendingRequest)
	n.inflight = make(map[string]int64)
	n.clientLastTimestamp = make(map[string]int64)
	n.clientReplies = make(map[string]*proto.ClientResponse)
	n.viewLog = []*proto.NewViewRequest{}

	n.coordAwaitAck = make(map[string]chan struct{})
	n.coordTimers = make(map[string]*time.Timer)
	n.nextSlot = 1
	n.slotSeq = make(map[int64]int32)
	n.txSeq = make(map[string]int32)

	n.locks = make(map[int32]string)
	n.coordinatorTxs = make(map[string]*Coordinator2PC)
	n.participantTxs = make(map[string]*Participant2PC)
	n.nextSequenceNumber = 1
	n.lastCommittedSlot = 0
	n.lastExecutedSlot = 0
	n.lastLeaderActivity = time.Now()
	_ = n.db.Update(func(tx *bolt.Tx) error {
		_ = tx.DeleteBucket(walBucketName)
		_, _ = tx.CreateBucket(walBucketName)
		return nil
	})

	if err := n.resetBalances(); err != nil {
		debugLog("[Node %d] ResetState DB error: %v", n.id, err)
	}

	debugLog("[Node %d] --- HARD RESET COMPLETE ---", n.id)
	return &proto.Empty{}, nil
}

func (n *Node) GetStatus(ctx context.Context, _ *proto.Empty) (*proto.StatusResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	state := "ACTIVE"
	if n.isFailed {
		state = "FAILED"
	}
	return &proto.StatusResponse{
		NodeId:   n.id,
		LeaderId: n.leaderID,
		State:    state,
	}, nil
}

func (n *Node) PrintView(ctx context.Context, _ *proto.Empty) (*proto.PrintViewResponse, error) {
	n.mu.Lock()
	views := make([]*proto.NewViewRequest, len(n.viewLog))
	copy(views, n.viewLog)
	n.mu.Unlock()
	return &proto.PrintViewResponse{NewViews: views}, nil
}

func (n *Node) CatchUp(ctx context.Context, req *proto.CatchUpRequest) (*proto.CatchUpResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.isFailed {
		return nil, fmt.Errorf("node %d failed", n.id)
	}
	var entries []*proto.AcceptLogEntry
	maxSlot := max(n.lastCommittedSlot, req.LastKnownSeq)
	ballot := n.promisedBallot
	if ballot == nil {
		ballot = &proto.BallotNumber{Number: n.localBallotCounter, NodeId: n.id}
	}
	for slot := req.LastKnownSeq + 1; slot <= maxSlot; slot++ {
		entry, ok := n.acceptLog[slot]
		if !ok || entry == nil {
			entries = append(entries, &proto.AcceptLogEntry{
				BallotNumber:   ballot,
				SequenceNumber: n.slotSeq[slot],
				Slot:           slot,
				AcceptedValue:  &proto.AcceptValue{Value: &proto.AcceptValue_NoOp{NoOp: true}},
			})
		} else {
			entries = append(entries, entry)
		}
	}
	if len(entries) > 0 {
		var slots []int32
		for _, e := range entries {
			slots = append(slots, int32(e.Slot))
		}
		debugLog("[Node %d] CatchUp requested by %d from slot>%d; sending %d entries slots=%v", n.id, req.NodeId, req.LastKnownSeq, len(entries), slots)
	} else {
		debugLog("[Node %d] CatchUp requested by %d from slot>%d; nothing to send", n.id, req.NodeId, req.LastKnownSeq)
	}
	return &proto.CatchUpResponse{MissingEntries: entries}, nil
}

func (n *Node) requestCatchUp(peerID int32) {
	client, ok := n.peers[peerID]
	if !ok {
		return
	}
	n.mu.Lock()
	if n.rebuilding {
		n.mu.Unlock()
		return
	}
	n.rebuilding = true
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		n.rebuilding = false
		n.mu.Unlock()
	}()
	if peerID == 0 || peerID == n.id {
		if lid, err := n.refreshLeader(); err == nil {
			peerID = lid
			client = n.peers[peerID]
			if client == nil {
				return
			}
		}
	}
	n.mu.Lock()
	last := n.lastCommittedSlot
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resp, err := client.CatchUp(ctx, &proto.CatchUpRequest{NodeId: n.id, LastKnownSeq: last})
	if err != nil || resp == nil {
		return
	}
	n.mu.Lock()
	maxSlot := n.nextSlot - 1
	var mergedSlots []int64
	for _, e := range resp.MissingEntries {
		if e == nil {
			continue
		}
		if _, ok := n.acceptLog[e.Slot]; !ok {
			n.acceptLog[e.Slot] = e
		}
		n.committedLog[e.Slot] = true
		mergedSlots = append(mergedSlots, e.Slot)
		if e.Slot > maxSlot {
			maxSlot = e.Slot
		}
	}
	if len(mergedSlots) > 0 {
		sort.Slice(mergedSlots, func(i, j int) bool { return mergedSlots[i] < mergedSlots[j] })
		for _, s := range mergedSlots {
			n.markCommittedLocked(s)
		}
	}
	if maxSlot+1 > n.nextSlot {
		n.nextSlot = maxSlot + 1
	}
	if len(resp.MissingEntries) > 0 {
		var slots []int32
		for _, e := range resp.MissingEntries {
			if e != nil {
				slots = append(slots, int32(e.Slot))
			}
		}
		debugLog("[Node %d] CatchUp merged %d entries from %d slots=%v (nextSlot now %d)", n.id, len(resp.MissingEntries), peerID, slots, n.nextSlot)
		n.tryExecuteLogsLocked()
	} else {
		debugLog("[Node %d] CatchUp from %d returned no entries", n.id, peerID)
	}
	n.mu.Unlock()
}

func (n *Node) UpdateShardMap(ctx context.Context, _ *proto.Empty) (*proto.Empty, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	debugLog("[Node %d] Received Reshard signal. Reloading %s...", n.id, assignmentFile)
	loadShardingConfig(false)
	n.shard = clusterRangeFor(n.cluster)
	debugLog("[Node %d] Shard map updated. New range: [%d, %d]", n.id, n.shard.Start, n.shard.End)
	return &proto.Empty{}, nil
}

func (n *Node) refreshLeader() (int32, error) {
	for _, client := range n.peers {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		status, err := client.GetStatus(ctx, &proto.Empty{})
		cancel()
		if err == nil && status != nil && status.LeaderId != 0 {
			n.leaderID = status.LeaderId
			return status.LeaderId, nil
		}
	}
	return 0, fmt.Errorf("leader not found")
}

func main() {
	if len(os.Args) < 2 {
		log.Fatalf("Usage: %s <nodeID>", os.Args[0])
	}
	idVal, err := strconv.Atoi(os.Args[1])
	if err != nil {
		log.Fatalf("invalid nodeID %q: %v", os.Args[1], err)
	}
	nodeID := int32(idVal)

	n, err := NewNode(nodeID)
	if err != nil {
		log.Fatalf("NewNode error: %v", err)
	}
	if err := n.Start(); err != nil {
		log.Fatalf("Node start error: %v", err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	s := <-sigCh
	debugLog("[Node %d] Caught signal %v, shutting down...", nodeID, s)
	if n.grpcServer != nil {
		n.grpcServer.GracefulStop()
	}
	if n.db != nil {
		_ = n.db.Close()
	}
	debugLog("[Node %d] Shutdown complete", nodeID)
}
