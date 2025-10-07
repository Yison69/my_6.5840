package raft

//
// this is an outline of the API that raft must expose to
// the service (or tester). see comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester)
//   in the same server.
//

import (
	"bytes" //for lab3C
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"6.5840/labgob" //for lab3C
	"6.5840/labrpc"
)

// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
//
// in part 3D you'll want to send other kinds of messages (e.g.,
// snapshots) on the applyCh, but set CommandValid to false for these
// other uses.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int

	// For 3D:
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

// randomizedElectionTimeout 返回一个随机的选举超时时间。
// 范围应大于 Leader 的心跳间隔，例如 200ms 到 400ms 之间。
func randomizedElectionTimeout() time.Duration {
	// 确保随机性，避免多个节点同时超时
	const min = 200
	const max = 400
	// rand.Int63() % (max - min) + min
	return time.Duration(min+(rand.Int63()%(max-min))) * time.Millisecond
}

// small helper for older Go versions
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:     peers,
		persister: persister,
		me:        me,
		dead:      0,

		currentTerm: 0,
		state:       Follower,
		votedFor:    -1,
		// initialize logs with a dummy entry at index 0 so log indices are 1-based
		logs: []LogEntry{{Command: nil, Term: 0}},

		commitIndex: 0,
		lastApplied: 0,
		applyCh:     applyCh,
		stopCh:      make(chan struct{}),

		matchIndex:     make([]int, len(peers)),
		nextIndex:      make([]int, len(peers)),
		lastAppendTime: make([]time.Time, len(peers)),

		electionTimer:  time.NewTimer(randomizedElectionTimeout()),
		heartbeatTimer: time.NewTimer(100 * time.Millisecond),
	}

	// Your initialization code here (3A, 3B, 3C).

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// initialize nextIndex/matchIndex defaults
	for j := range rf.peers {
		rf.nextIndex[j] = len(rf.logs) // next index to send is end of log (1)
		rf.matchIndex[j] = 0
	}

	// start ticker goroutine to start elections
	go rf.ticker()

	// start applier goroutine: apply committed entries to state machine in order
	go func() {
		for {
			select {
			case <-rf.stopCh:
				return
			default:
				rf.mu.Lock()
				for rf.lastApplied < rf.commitIndex {
					rf.lastApplied++
					msg := ApplyMsg{CommandValid: true, Command: rf.logs[rf.lastApplied].Command, CommandIndex: rf.lastApplied}
					rf.mu.Unlock()
					rf.applyCh <- msg
					rf.mu.Lock()
				}
				rf.mu.Unlock()
				// small sleep to avoid busy loop
				time.Sleep(5 * time.Millisecond)
			}
		}
	}()

	return rf
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *Persister          // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]
	dead      int32               // set by Kill()

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

	// Persistent state on all servers
	//这些状态必须写入到磁盘或其他稳定存储中，以在节点崩溃重启后恢复
	currentTerm int        //最新的任期号
	votedFor    int        //当前任期内收到选票的候选人的Id，如果没有投票则为-1
	logs        []LogEntry //日志条目;每个条目包含一个命令和任期号

	// Volatile state on all servers
	//这些状态可以在重启后重新初始化
	commitIndex int   //已知被提交的最高日志条目的索引
	lastApplied int   //已被应用到状态机的最高日志条目的索引
	state       State // 当前节点的状态/角色

	// Volatile state on leaders
	//只有当服务器是 Leader 时才需要维护 nextIndex[i]表示第i个服务器的下一个日志条目的索引
	nextIndex  []int //对于每个服务器，要发送到该服务器的下一个日志条目的索引 //初始化为 leader 最后一个日志索引 + 1,因为论文中索引从 1 开始
	matchIndex []int //对于每个服务器，已知已被复制到该服务器的最高日志条目的索引 //初始化为 0，单调递增。所以nextIndex为len(logs) + 1

	//******计时器与通道***********
	//为了处理异步事件和超时，Raft 结构体需要管理以下机制
	electionTimer  *time.Timer   //选举计时器，用于触发选举
	heartbeatTimer *time.Timer   //心跳计时器，用于保持与Leader的联系
	applyCh        chan ApplyMsg //用于将已提交的日志条目应用到状态机的通道
	stopCh         chan struct{} //用于停止Raft服务器的通道
	lastAppendTime []time.Time   // last time we sent a full AppendEntries with entries to a follower
}

// State represents the role of a Raft peer.
type State int

const (
	Follower State = iota
	Candidate
	Leader
)

// LogEntry represents a single entry in the Raft log.
type LogEntry struct {
	Command interface{}
	Term    int
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	var term int
	var isleader bool
	// Your code here (3A).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	term = rf.currentTerm
	isleader = rf.state == Leader

	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// snapshots for lab3D
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().//(第二个参数 nil 是为 3D 实验中的快照功能预留的，现在我们暂时忽略它)。
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
	// Example:
	// 步骤 1: 创建一个内存中的“写入缓冲区”
	w := new(bytes.Buffer)

	// 步骤 2: 创建一个编码器，并指定它向我们的缓冲区写入
	e := labgob.NewEncoder(w)

	// 步骤 3: 依次对需要持久化的字段进行编码
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.logs)

	// 步骤 4: 从缓冲区获取最终序列化完成的字节数据
	raftstate := w.Bytes()

	// 步骤 5: 将字节数据交给 Persister 对象进行真正的“保存”
	//rf.persister 是实验框架提供给我们的一个对象，它模拟了稳定存储（比如硬盘）。我们不需要关心它的内部实现。
	//我们只需要调用它的 Save() 方法，把我们刚刚精心准备好的 raftstate (字节切片) 交给它。
	// Persister 会负责把这些字节数据“存起来”。

	rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	// Example:
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm int
	var votedFor int
	var logs []LogEntry
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&logs) != nil {
		// 如果解码失败，可能意味着数据损坏，可以打印错误日志
		fmt.Printf("[readPersist] server %d failed to decode persisted state\n", rf.me)
	} else {
		// 成功解码后，恢复状态
		rf.currentTerm = currentTerm
		rf.votedFor = votedFor
		rf.logs = logs
	}
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int //候选人的任期号
	CandidateId  int //请求选票的候选人的Id
	LastLogIndex int //候选人最后一个日志条目的索引
	LastLogTerm  int //候选人最后一个日志条目的任期号 	//如果候选人的日志至少和接收者一样新，则为真，
	// 如果任期更大则投票，如果任期相同则比较索引
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int  //当前任期号，以便候选人更新自己的任期号
	VoteGranted bool //候选人赢得了此张选票时为真

}

// AppendEntries RPC arguments structure.3B
type AppendEntriesArgs struct {
	Term         int // Leader's term
	LeaderId     int // so follower can redirect clients
	PrevLogIndex int // index of log entry immediately preceding new ones紧接在新日志条目之前的日志条目的索引
	//PrevLogIndex = nextIndex - 1
	PrevLogTerm  int        // term of prevLogIndex entry
	Entries      []LogEntry // log entries to store (empty for heartbeat)
	LeaderCommit int        // leader's commitIndex
}

// AppendEntries RPC reply structure.3B
type AppendEntriesReply struct {
	Term    int  // currentTerm, for leader to update itself
	Success bool // true if follower contained entry matching prevLogIndex and prevLogTerm
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).

	rf.mu.Lock()
	defer rf.mu.Unlock()
	// 1. 候选人的任期号小于当前任期号，拒绝投票
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	// If candidate's term is newer, update own term and convert to follower
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = Follower
		// persist would be called here in full implementation
		rf.persist()
	}
	// 2. 比较日志新旧：先计算本地最后一个日志的 index/term（小心空日志）
	lastIndex := -1
	lastTerm := 0
	if len(rf.logs) > 0 {
		lastIndex = len(rf.logs) - 1
		lastTerm = rf.logs[lastIndex].Term
	}
	// If candidate's log is older, reject
	if args.LastLogTerm < lastTerm || (args.LastLogTerm == lastTerm && args.LastLogIndex < lastIndex) {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	// Only grant vote if haven't voted this term or already voted for this candidate
	if rf.votedFor == -1 || rf.votedFor == args.CandidateId {
		reply.Term = rf.currentTerm
		reply.VoteGranted = true
		rf.votedFor = args.CandidateId
		// reset election timer
		if rf.electionTimer != nil {
			rf.electionTimer.Reset(randomizedElectionTimeout())
		}
		// persist voting info in full implementation
		// rf.persist()
		return
	}

	// otherwise, reject
	reply.Term = rf.currentTerm
	reply.VoteGranted = false
	return

}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	// 1. 检查是否是leader
	if rf.state != Leader {
		isLeader = false
		return index, term, isLeader
	}
	// 2. 追加日志
	index = len(rf.logs)
	term = rf.currentTerm
	rf.logs = append(rf.logs, LogEntry{Term: term, Command: command})
	rf.persist() // 持久化日志 for lab3C
	// leader's own matchIndex/nextIndex should reflect the appended entry
	if rf.state == Leader {
		rf.matchIndex[rf.me] = len(rf.logs) - 1
		rf.nextIndex[rf.me] = len(rf.logs)
	}

	// Replication is handled by the leader's periodic ticker goroutine.
	// Start() only appends the command to the log and updates leader's local
	// bookkeeping. The ticker will take care of sending AppendEntries and
	// retrying as needed, which avoids duplicate sends and reduces RPCs.

	// Replication will be handled by the ticker goroutine. Reset the heartbeat
	// timer so the ticker will send AppendEntries (missing suffixes or
	// heartbeats) promptly. This avoids duplicated full-suffix RPCs caused by
	// both Start() and ticker sending the same entries.
	if rf.state == Leader {
		if rf.heartbeatTimer != nil {
			// schedule heartbeat to run very soon
			rf.heartbeatTimer.Reset(10 * time.Millisecond)
		}
	}
	//for lab3C:
	//rf.persist() // 持久化日志 for lab3C// 注意：Raft 论文中的日志索引从 1 开始，而 Go 的切片从 0 开始。// 这里返回的 index 需要是基于 1 的。

	return index, term, isLeader
}

// Follower's AppendEntries RPC handler.3B
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	fmt.Printf("[AppendEntries handler] server=%d receive from leader=%d term=%d PrevLogIndex=%d PrevLogTerm=%d entries=%d commit=%d localTerm=%d\n", rf.me, args.LeaderId, args.Term, args.PrevLogIndex, args.PrevLogTerm, len(args.Entries), args.LeaderCommit, rf.currentTerm)
	// 1. 任期号小于当前任期号，拒绝
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}
	// 任何时候收到来自合法 Leader（Term 不小于自己）的 RPC，都重置选举计时器
	rf.electionTimer.Reset(randomizedElectionTimeout())
	// 2. 如果收到的任期号大于当前任期号，更新当前任期号并转换为跟随者
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = Follower
		// persist would be called here in full implementation
		rf.persist() //for lab3C
	}
	// 3. 如果日志在 prevLogIndex 位置的任期号与 prevLogTerm 不匹配，拒绝
	if args.PrevLogIndex >= len(rf.logs) {
		// follower's log is too short to contain prevLogIndex
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}
	if args.PrevLogIndex >= 0 {
		if rf.logs[args.PrevLogIndex].Term != args.PrevLogTerm {
			reply.Term = rf.currentTerm
			reply.Success = false
			return
		}
	}
	// 4. 如果日志在 prevLogIndex 位置的任期号与 prevLogTerm 匹配，
	// 则删除 prevLogIndex 位置后的所有日志，
	// 并将 args.Log 中的日志追加到日志中
	if args.PrevLogIndex < len(rf.logs) { //copilot 给的是len -1,自我感觉不对
		rf.logs = rf.logs[:args.PrevLogIndex+1] //右边开区间，所以要+1
	}
	rf.logs = append(rf.logs, args.Entries...)
	// 5. 如果 leaderCommit > commitIndex，则将 commitIndex 更新为
	// leaderCommit 和最后一个新日志条目索引中的较小值
	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = min(args.LeaderCommit, len(rf.logs)-1) //math.Min for float64
	}
	//for lab3C:
	rf.persist() // 持久化日志 for lab3C
	reply.Term = rf.currentTerm
	reply.Success = true
	// reset election timer on successful append
	rf.electionTimer.Reset(randomizedElectionTimeout())
	return

}
func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

// 3A
func (rf *Raft) ticker() {
	for rf.killed() == false {

		// Your code here (3A)
		// Check if a leader election should be started.
		select {
		case <-rf.electionTimer.C:
			// 选举超时，启动新一轮选举
			rf.StartElection()
		case <-rf.heartbeatTimer.C:
			// 心跳超时，只有 Leader 会发送心跳
			if rf.state == Leader {
				// 发送心跳
				// Reset election timer to avoid leader starting an election while sending heartbeats
				if rf.electionTimer != nil {
					rf.electionTimer.Reset(randomizedElectionTimeout())
				}
				// For each follower, send an empty AppendEntries as a heartbeat.
				hbInterval := 100 * time.Millisecond
				for i := range rf.peers {
					if i == rf.me {
						continue
					}
					// build args under lock then send without holding rf.mu
					rf.mu.Lock()
					term := rf.currentTerm
					leaderLastIndex := len(rf.logs) - 1
					// determine follower's nextIndex (may be uninitialized)
					nextIdx := rf.nextIndex[i]
					if nextIdx < 1 {
						nextIdx = 1
					}
					if nextIdx > len(rf.logs) {
						nextIdx = len(rf.logs)
					}
					var prevIndex int
					var prevTerm int
					var entries []LogEntry
					// Decide per-follower whether to send missing log suffix or an empty heartbeat.
					// If follower's nextIndex is behind leader's last index, send the missing entries
					// starting at nextIndex; otherwise send an empty heartbeat (no entries).
					if rf.nextIndex[i] < len(rf.logs) {
						// follower is behind, send suffix starting at nextIndex[i]
						if rf.nextIndex[i] < 1 {
							rf.nextIndex[i] = 1
						}
						prevIndex = rf.nextIndex[i] - 1
						if prevIndex < 0 {
							prevIndex = 0
						}
						if prevIndex < len(rf.logs) {
							prevTerm = rf.logs[prevIndex].Term
						} else {
							prevTerm = 0
						}
						// throttle repeated full-suffix sends: if we recently sent a full
						// AppendEntries to this follower, skip sending the full suffix
						// here and send an empty heartbeat instead. This avoids duplicate
						// large RPCs when Start() also proactively pushes entries.
						if time.Since(rf.lastAppendTime[i]) < hbInterval {
							// send empty heartbeat instead
							prevIndex = leaderLastIndex
							if prevIndex >= 0 {
								prevTerm = rf.logs[prevIndex].Term
							} else {
								prevTerm = 0
							}
							entries = []LogEntry{}
						} else {
							// entries are the suffix that follower needs
							entries = append([]LogEntry{}, rf.logs[prevIndex+1:]...)
							// record that we're sending a full AppendEntries now
							rf.lastAppendTime[i] = time.Now()
						}
					} else {
						// follower is up-to-date; send an empty heartbeat to maintain authority
						prevIndex = leaderLastIndex
						if prevIndex >= 0 {
							prevTerm = rf.logs[prevIndex].Term
						} else {
							prevTerm = 0
						}
						entries = []LogEntry{}
					}
					args := AppendEntriesArgs{
						Term:         term,
						LeaderId:     rf.me,
						PrevLogIndex: prevIndex,
						PrevLogTerm:  prevTerm,
						Entries:      entries,
						LeaderCommit: rf.commitIndex,
					}
					rf.mu.Unlock()
					// send asynchronously so leader isn't blocked by a slow follower
					go func(server int, args AppendEntriesArgs, sentNext int) {
						var reply AppendEntriesReply
						ok := rf.sendAppendEntries(server, &args, &reply)
						if !ok {
							return
						}
						rf.mu.Lock()
						defer rf.mu.Unlock()
						// If follower's term is newer, step down
						if reply.Term > rf.currentTerm {
							rf.currentTerm = reply.Term
							rf.state = Follower
							rf.votedFor = -1
							if rf.electionTimer != nil {
								rf.electionTimer.Reset(randomizedElectionTimeout())
							}
							return
						}

						if reply.Success {
							// compute match and next indices based on what was sent
							newMatch := args.PrevLogIndex + len(args.Entries)
							if newMatch > rf.matchIndex[server] {
								rf.matchIndex[server] = newMatch
							}
							rf.nextIndex[server] = rf.matchIndex[server] + 1

							// Try to advance commitIndex: find N > commitIndex such that a majority have matchIndex >= N
							for N := len(rf.logs) - 1; N > rf.commitIndex; N-- {
								if rf.logs[N].Term != rf.currentTerm {
									continue
								}
								count := 1
								for peer := range rf.peers {
									if peer == rf.me {
										continue
									}
									if rf.matchIndex[peer] >= N {
										count++
									}
								}
								majority := len(rf.peers)/2 + 1
								if count >= majority {
									rf.commitIndex = N
									break
								}
							}
						} else {
							// follower rejected due to log inconsistency
							// optimize backoff: try to find matching point faster
							if rf.nextIndex[server] > 1 {
								// back off to half of current nextIndex, but not below 1
								rf.nextIndex[server] = max(1, rf.nextIndex[server]/2)
							}
						}
					}(i, args, nextIdx)
				}
				//AppendEntries RPCs 已经实现了重置选举计时器的功能
				// 重置心跳计时器
				rf.heartbeatTimer.Reset(100 * time.Millisecond)
			}
		default:
			// 其他情况，继续等待
		}

		// pause briefly to avoid busy loop; keep small so heartbeats and elections fire promptly
		ms := 10 + (rand.Int63() % 20)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

// 3A
func (rf *Raft) StartElection() {
	// Start a new election
	rf.mu.Lock()
	fmt.Printf("[StartElection] server=%d starting election (was state=%d term=%d)\n", rf.me, rf.state, rf.currentTerm)
	rf.currentTerm++
	rf.state = Candidate
	rf.votedFor = rf.me
	term := rf.currentTerm
	rf.persist() //for lab3C
	// compute last log index/term
	lastIndex := -1
	lastTerm := 0
	if len(rf.logs) > 0 {
		lastIndex = len(rf.logs) - 1
		lastTerm = rf.logs[lastIndex].Term
	}
	// reset election timer
	if rf.electionTimer != nil {
		rf.electionTimer.Reset(randomizedElectionTimeout())
	}
	rf.mu.Unlock()

	// send RequestVote RPCs to all peers
	votes := 1
	majority := len(rf.peers)/2 + 1
	nTargets := len(rf.peers) - 1 // 目标服务器数量，不包括自己
	// buffered channel so goroutines never block on send
	buf := nTargets
	if buf < 1 {
		buf = 1
	}
	replyCh := make(chan bool, buf)

	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		// 异步发送请求投票RPC
		go func(server int) {
			args := RequestVoteArgs{
				Term:         term,
				CandidateId:  rf.me,
				LastLogIndex: lastIndex,
				LastLogTerm:  lastTerm,
			}
			var reply RequestVoteReply
			ok := rf.sendRequestVote(server, &args, &reply)
			if !ok {
				replyCh <- false
				return
			}
			rf.mu.Lock()
			// if reply term is greater, step down
			if reply.Term > rf.currentTerm {
				rf.currentTerm = reply.Term
				rf.state = Follower
				rf.votedFor = -1
				rf.persist()
				rf.mu.Unlock()
				replyCh <- false
				return
			}
			rf.mu.Unlock()

			if reply.VoteGranted {
				replyCh <- true
			} else {
				replyCh <- false
			}
		}(i)
	}

	// collect replies with a timeout; become leader as soon as we have a majority
	if votes >= majority {
		// already have majority (single-node cluster)
		rf.mu.Lock()
		if rf.currentTerm == term && rf.state == Candidate {
			rf.state = Leader
			fmt.Printf("[StartElection] server=%d became leader term=%d\n", rf.me, rf.currentTerm)
			for j := range rf.peers {
				rf.nextIndex[j] = len(rf.logs)
				rf.matchIndex[j] = 0
			}
			// leader knows it has all entries up to end of log
			rf.matchIndex[rf.me] = len(rf.logs) - 1
			rf.nextIndex[rf.me] = len(rf.logs)
			// reset heartbeat timer when becoming leader
			if rf.heartbeatTimer != nil {
				rf.heartbeatTimer.Reset(100 * time.Millisecond)
			}
		}
		rf.mu.Unlock()
		return
	}

	// wait up to half of a randomized election timeout for replies
	collectTimeout := randomizedElectionTimeout() / 2
	received := 0
	timeout := time.After(collectTimeout)
	for received < nTargets {
		select {
		case granted := <-replyCh:
			received++
			if granted {
				votes++
				if votes >= majority {
					rf.mu.Lock()
					if rf.currentTerm == term && rf.state == Candidate {
						rf.state = Leader
						for j := range rf.peers {
							rf.nextIndex[j] = len(rf.logs)
							rf.matchIndex[j] = 0
						}
						// leader knows it has all entries up to end of log
						rf.matchIndex[rf.me] = len(rf.logs) - 1
						rf.nextIndex[rf.me] = len(rf.logs)
						if rf.heartbeatTimer != nil {
							rf.heartbeatTimer.Reset(100 * time.Millisecond)
						}
					}
					rf.mu.Unlock()
					return
				}
			}
		case <-timeout:
			// collection timeout: end this election attempt
			return
		}
	}

	// end of StartElection

}
