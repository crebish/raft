package test

import (
	"context"
	raft "raft/pkg"
	"sync"
	"testing"
	"time"
)

// helper function to append entries to a client
func edgeAppend(t *testing.T, m *MockRaft, req *raft.AppendEntriesRequest) *raft.AppendEntriesReply {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	reply, err := m.studentRaftClient.AppendEntriesCaller(ctx, req)
	if err != nil {
		t.Fatalf("AppendEntries RPC failed: %v", err)
	}
	return reply
}

// helper function to call a vote 
func edgeVote(t *testing.T, m *MockRaft, req *raft.RequestVoteRequest) *raft.RequestVoteReply {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	reply, err := m.studentRaftClient.RequestVoteCaller(ctx, req)
	if err != nil {
		t.Fatalf("RequestVote RPC failed: %v", err)
	}
	return reply
}

// helper function to check clientrequest rpc
func edgeClientRequest(t *testing.T, m *MockRaft) *raft.ClientReply {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	reply, err := m.studentRaftClient.ClientRequestCaller(ctx, &raft.ClientRequest{
		ClientId:        1,
		SequenceNum:     1,
		StateMachineCmd: 1,
		Data:            []byte("edge"),
	})
	if err != nil {
		t.Fatalf("ClientRequest RPC failed: %v", err)
	}
	return reply
}

// do nothing, send a type no-op
func edgeNoop(index, term uint64) *raft.LogEntry {
	return &raft.LogEntry{
		Index:  index,
		TermId: term,
		Type:   raft.CommandType_NOOP,
		Data:   []byte{},
	}
}

// we send an expired appendentries using a smaller term, and check if it
// doesn't change anything 
func TestEdgeStaleAppendEntriesIgnored(t *testing.T) {
	suppressLoggers()
	student, mocks, err := createFollowerMockClusterWith3Entries(t)
	if err != nil {
		t.Fatal("unable to create cluster", err)
	}
	defer cleanupMockCluster(student, mocks)

	term := student.GetCurrentTerm()
	lli := student.LastLogIndex()
	llt := student.GetLog(lli).GetTermId()
	if term < 1 {
		t.Skip("need a term of at least 1")
	}

	// the real current leader announces itself
	ok := edgeAppend(t, mocks[0], &raft.AppendEntriesRequest{
		Term: term, Leader: mocks[0].RemoteSelf, PrevLogIndex: lli, PrevLogTerm: llt,
	})
	if !ok.GetSuccess() {
		t.Fatal("valid heartbeat was rejected")
	}

	// the old leader tries to send entries
	stale := edgeAppend(t, mocks[1], &raft.AppendEntriesRequest{
		Term: term - 1, Leader: mocks[1].RemoteSelf, PrevLogIndex: lli, PrevLogTerm: llt,
		Entries: []*raft.LogEntry{edgeNoop(lli+1, term-1)},
	})

	if stale.GetSuccess() {
		t.Error("stale AppendEntries was accepted") // not good
	}
	if stale.GetTerm() != term {
		t.Errorf("reply term: expected %v, got %v", term, stale.GetTerm())
	}
	if student.GetCurrentTerm() != term {
		t.Errorf("student term changed: expected %v, got %v", term, student.GetCurrentTerm())
	}
	if student.LastLogIndex() != lli {
		t.Errorf("stale entries were appended: last log index %v -> %v", lli, student.LastLogIndex())
	}
	if student.Leader.GetId() != mocks[0].RemoteSelf.Id {
		t.Errorf("leader was overwritten by stale sender: got %v", student.Leader.GetId())
	}
}

// receiving the same appendentries shouldn't do anything
func TestEdgeDuplicateAppendEntriesIdempotent(t *testing.T) {
	suppressLoggers()
	student, mocks, err := createFollowerMockClusterWith3Entries(t)
	if err != nil {
		t.Fatal("unable to create cluster", err)
	}
	defer cleanupMockCluster(student, mocks)

	term := student.GetCurrentTerm()
	lli := student.LastLogIndex()
	llt := student.GetLog(lli).GetTermId()

	req := &raft.AppendEntriesRequest{
		Term: term, Leader: mocks[0].RemoteSelf, PrevLogIndex: lli, PrevLogTerm: llt,
		Entries: []*raft.LogEntry{edgeNoop(lli+1, term), edgeNoop(lli+2, term)},
	}
	
	// run two append entries of the same request, see if it does any changes
	for attempt := 1; attempt <= 2; attempt++ {
		reply := edgeAppend(t, mocks[0], req)
		if !reply.GetSuccess() {
			t.Fatalf("attempt %d: request was rejected", attempt)
		}
		if student.LastLogIndex() != lli+2 {
			t.Errorf("attempt %d: expected last log index %v, got %v", attempt, lli+2, student.LastLogIndex())
		}
		if got := student.GetLog(lli + 2).GetTermId(); got != term {
			t.Errorf("attempt %d: expected last entry term %v, got %v", attempt, term, got)
		}
	}
}

// a leader commit beyond our log must be capped at the last known log idx
func TestEdgeLeaderCommitBeyondLogIsCapped(t *testing.T) {
	suppressLoggers()
	student, mocks, err := createFollowerMockClusterWith3Entries(t)
	if err != nil {
		t.Fatal("unable to create cluster", err)
	}
	defer cleanupMockCluster(student, mocks)

	term := student.GetCurrentTerm()
	lli := student.LastLogIndex()
	llt := student.GetLog(lli).GetTermId()

	// process the 2 new requests
	student.CommitIndex.Store(lli)
	student.LastApplied.Store(lli)

	/// check if our new append entries request gets capped
	reply := edgeAppend(t, mocks[0], &raft.AppendEntriesRequest{
		Term: term, Leader: mocks[0].RemoteSelf, PrevLogIndex: lli, PrevLogTerm: llt,
		Entries:      []*raft.LogEntry{edgeNoop(lli+1, term), edgeNoop(lli+2, term)},
		LeaderCommit: lli + 100,
	})
	if !reply.GetSuccess() {
		t.Fatal("request was rejected")
	}
	if got := student.CommitIndex.Load(); got != lli+2 {
		t.Errorf("commit index: expected %v (capped at last log index), got %v", lli+2, got)
	}
	if got := student.LastApplied.Load(); got != lli+2 {
		t.Errorf("last applied: expected %v, got %v", lli+2, got)
	}
}

// a new leader can overwrite a follower's log
func TestEdgeConflictingLogReplacedFromIndexZero(t *testing.T) {
	suppressLoggers()
	student, mocks, err := createFollowerMockClusterWith3Entries(t)
	if err != nil {
		t.Fatal("unable to create cluster", err)
	}
	defer cleanupMockCluster(student, mocks)

	term := student.GetCurrentTerm()
	student.CommitIndex.Store(0)
	student.LastApplied.Store(0)

	marker := []byte("edge-replaced")
	reply := edgeAppend(t, mocks[0], &raft.AppendEntriesRequest{
		Term: term, Leader: mocks[0].RemoteSelf,
		PrevLogIndex: 0, PrevLogTerm: student.GetLog(0).GetTermId(),
		Entries: []*raft.LogEntry{
			{Index: 1, TermId: term, Type: raft.CommandType_NOOP, Data: marker},
			edgeNoop(2, term),
		},
	})
	if !reply.GetSuccess() {
		t.Fatal("request was rejected")
	}
	if student.LastLogIndex() != 2 {
		t.Errorf("expected log to be cut down to index 2, got %v", student.LastLogIndex())
	}
	if got := string(student.GetLog(1).GetData()); got != string(marker) {
		t.Errorf("entry 1 was not replaced by the leader's entry, data is %q", got)
	}
}

// tests that a follower tredirects requests to the leader
func TestEdgeFollowerRedirectsToLeader(t *testing.T) {
	suppressLoggers()
	student, mocks, err := createFollowerMockClusterWith3Entries(t)
	if err != nil {
		t.Fatal("unable to create cluster", err)
	}
	defer cleanupMockCluster(student, mocks)

	term := student.GetCurrentTerm()
	lli := student.LastLogIndex()
	llt := student.GetLog(lli).GetTermId()

	hb := edgeAppend(t, mocks[0], &raft.AppendEntriesRequest{
		Term: term, Leader: mocks[0].RemoteSelf, PrevLogIndex: lli, PrevLogTerm: llt,
	})
	if !hb.GetSuccess() {
		t.Fatal("heartbeat was rejected")
	}

	reply := edgeClientRequest(t, mocks[1])
	if reply.GetStatus() != raft.ClientStatus_NOT_LEADER {
		t.Errorf("expected NOT_LEADER, got %v", reply.GetStatus())
	}
	if reply.GetLeaderHint().GetId() != mocks[0].RemoteSelf.Id {
		t.Errorf("expected leader hint %v, got %v", mocks[0].RemoteSelf.Id, reply.GetLeaderHint().GetId())
	}
}

// tests that when a candidate has no leader it retires throguh election
func TestCandidateElection(t *testing.T) {
	suppressLoggers()
	student, mocks, err := createCandidateMockCluster(t)
	if err != nil {
		t.Fatal("unable to create cluster", err)
	}
	defer cleanupMockCluster(student, mocks)

	if student.GetState() != raft.CandidateState {
		t.Fatalf("precondition failed: student is %v, not a candidate", student.GetState())
	}

	reply := edgeClientRequest(t, mocks[0])
	if reply.GetStatus() != raft.ClientStatus_ELECTION_IN_PROGRESS {
		t.Errorf("expected ELECTION_IN_PROGRESS, got %v", reply.GetStatus())
	}
	if reply.GetLeaderHint() != nil {
		t.Errorf("candidate should not give a leader hint, got %v", reply.GetLeaderHint())
	}
}

// test that a stale vote doesn't affect anything and a node a revote
func TestStaleVote(t *testing.T) {
	suppressLoggers()
	student, mocks, err := createFollowerMockClusterWith3Entries(t)
	if err != nil {
		t.Fatal("unable to create cluster", err)
	}
	defer cleanupMockCluster(student, mocks)

	term := student.GetCurrentTerm()
	lli := student.LastLogIndex()
	llt := student.GetLog(lli).GetTermId()
	votedBefore := student.GetVotedFor()
	if term < 1 {
		t.Skip("need a term of at least 1")
	}

	stale := edgeVote(t, mocks[0], &raft.RequestVoteRequest{
		Term: term - 1, Candidate: mocks[0].RemoteSelf, LastLogIndex: lli, LastLogTerm: llt,
	})
	if stale.GetVoteGranted() {
		t.Error("granted a vote to a candidate from an older term")
	}
	if stale.GetTerm() != term {
		t.Errorf("reply term: expected %v, got %v", term, stale.GetTerm())
	}
	if student.GetCurrentTerm() != term {
		t.Errorf("term changed: expected %v, got %v", term, student.GetCurrentTerm())
	}
	if student.GetVotedFor() != votedBefore {
		t.Errorf("votedFor changed from %q to %q", votedBefore, student.GetVotedFor())
	}

	// a real candidate still gets the node's vote
	good := edgeVote(t, mocks[1], &raft.RequestVoteRequest{
		Term: term + 1, Candidate: mocks[1].RemoteSelf, LastLogIndex: lli, LastLogTerm: llt,
	})
	if !good.GetVoteGranted() {
		t.Error("refused a valid candidate after rejecting a stale one")
	}
}


// ensure there is no way two leader are elected at the same time
func TestOneLeaderPerTerm(t *testing.T) {
	suppressLoggers()
	config := raft.DefaultConfig()
	config.ClusterSize = 3
	cluster, err := raft.CreateLocalCluster(config)
	defer cleanupCluster(cluster)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second * WaitPeriod)

	var mu sync.Mutex
	violation := false
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		streak := 0
		for {
			select {
			case <-stop:
				return
			default:
			}
			leadersPerTerm := map[uint64]int{}
			for _, node := range cluster {
				if node.GetState() == raft.LeaderState {
					leadersPerTerm[node.GetCurrentTerm()]++
				}
			}
			duplicate := false
			for _, count := range leadersPerTerm {
				if count > 1 {
					duplicate = true
				}
			}
			if duplicate {
				streak++
			} else {
				streak = 0
			}
			if streak >= 3 {
				mu.Lock()
				violation = true
				mu.Unlock()
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	// force two rounds of leader churn while the monitor runs
	for round := 0; round < 2; round++ {
		leader, err := findLeader(cluster)
		if err != nil {
			close(stop)
			wg.Wait()
			t.Fatal(err)
		}
		leader.NetworkPolicy.PauseWorld(true)
		time.Sleep(time.Second * WaitPeriod)
		leader.NetworkPolicy.PauseWorld(false)
		time.Sleep(time.Second * WaitPeriod)
	}

	close(stop)
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if violation {
		t.Error("observed two leaders in the same term")
	}
}

// test if a partitioned follower can rejoin the cluster
func TestPartition(t *testing.T) {
	suppressLoggers()
	config := raft.DefaultConfig()
	config.ClusterSize = 3
	cluster, err := raft.CreateLocalCluster(config)
	defer cleanupCluster(cluster)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second * WaitPeriod)

	var loner *raft.Node
	for _, node := range cluster {
		if node.GetState() == raft.FollowerState {
			loner = node
			break
		}
	}

	loner.NetworkPolicy.PauseWorld(true)
	time.Sleep(time.Second * WaitPeriod)
	loner.NetworkPolicy.PauseWorld(false)
	time.Sleep(time.Second * WaitPeriod * 2)

	leaders, followers, candidates := 0, 0, 0
	terms := map[uint64]bool{}
	for _, node := range cluster {
		switch node.GetState() {
		case raft.LeaderState:
			leaders++
		case raft.FollowerState:
			followers++
		case raft.CandidateState:
			candidates++
		}
		terms[node.GetCurrentTerm()] = true
	}
	if leaders != 1 || followers != 2 || candidates != 0 {
		t.Errorf("expected 1 leader / 2 followers / 0 candidates, got %v / %v / %v", leaders, followers, candidates)
	}
	if len(terms) != 1 {
		t.Errorf("nodes did not converge on one term: %v", terms)
	}
}

// simultaneous RPCs must not deadlock the state
func TestConcurrentDeadlock(t *testing.T) {
	suppressLoggers()
	student, mocks, err := createFollowerMockClusterWith3Entries(t)
	if err != nil {
		t.Fatal("unable to create cluster", err)
	}
	defer cleanupMockCluster(student, mocks)

	term := student.GetCurrentTerm()
	lli := student.LastLogIndex()
	llt := student.GetLog(lli).GetTermId()
	if term < 1 {
		t.Skip("need a term of at least 1")
	}

	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			if i%2 == 0 {
				// Valid heartbeat from the "leader".
				_, err := mocks[0].studentRaftClient.AppendEntriesCaller(ctx, &raft.AppendEntriesRequest{
					Term: term, Leader: mocks[0].RemoteSelf, PrevLogIndex: lli, PrevLogTerm: llt,
				})
				if err != nil {
					t.Errorf("heartbeat %d failed: %v", i, err)
				}
			} else {
				// Stale vote request, which must always be refused.
				reply, err := mocks[1].studentRaftClient.RequestVoteCaller(ctx, &raft.RequestVoteRequest{
					Term: term - 1, Candidate: mocks[1].RemoteSelf, LastLogIndex: lli, LastLogTerm: llt,
				})
				if err != nil {
					t.Errorf("vote request %d failed: %v", i, err)
				} else if reply.GetVoteGranted() {
					t.Errorf("vote request %d was granted", i)
				}
			}
		}(i)
	}
	wg.Wait()

	if student.GetState() != raft.FollowerState {
		t.Errorf("student left follower state: %v", student.GetState())
	}
	if student.GetCurrentTerm() != term {
		t.Errorf("term changed: expected %v, got %v", term, student.GetCurrentTerm())
	}
}