package kvsrv

import (
	"log"
	"sync"
)

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}

type KVServer struct {
	mu sync.Mutex

	// Your definitions here.
	kv map[string]string
	// per-client sequence to detect duplicate requests
	clientSeq map[int64]int64 //key: clientId, value: last seq number/Seq
	// per-client last reply for PutAppend/Append (we store the reply value) key: clientId, value: last reply
	clientReply map[int64]string
}

//对于Get请求，不需要检查重复请求，因为get是幂等的
//up主写了 kv.clientSeq[args.ClientId]= args.Seq,感觉没必要，
/*
何时可以在 Get 中更新 clientSeq

只有当你同时做到：
在 KVServer 中为 Get 缓存 reply（例如 clientReply[clientId] = reply.Value）；
在收到重复 seq 时直接返回该缓存 reply；
考虑缓存回收（防止无限增长）； 并且清楚接受“如果第一次处理成功后、但客户端未收到回复且此后有写入，客户端重试将看到首次处理时的旧值”的语义。
换句话说：要么两样都不做（不记录 seq 也不缓存 Get），要么两样都做（记录 seq + 缓存 reply 并在重复时返回缓存）。
*/
func (kv *KVServer) Get(args *GetArgs, reply *GetReply) {
	// Your code here.
	kv.mu.Lock()
	defer kv.mu.Unlock()
	value, ok := kv.kv[args.Key]
	if ok {
		reply.Value = value
	} else {
		reply.Value = ""
	}
}

func (kv *KVServer) Put(args *PutAppendArgs, reply *PutAppendReply) {
	// Your code here.
	kv.mu.Lock()
	defer kv.mu.Unlock()
	// deduplicate by client id and sequence
	if lastSeq, ok := kv.clientSeq[args.ClientId]; ok {
		if args.Seq <= lastSeq {
			// duplicate or old request; return cached reply
			reply.Value = kv.clientReply[args.ClientId]
			return
		}
	}

	kv.kv[args.Key] = args.Value
	// Put returns no value; avoid caching the full put value per-client to
	// prevent unbounded memory growth when many clients send large values.
	reply.Value = ""
	kv.clientSeq[args.ClientId] = args.Seq
	// For Put we store an empty reply (no large string)
	kv.clientReply[args.ClientId] = reply.Value
}

func (kv *KVServer) Append(args *PutAppendArgs, reply *PutAppendReply) {
	// Your code here.
	kv.mu.Lock()
	defer kv.mu.Unlock()
	// deduplicate
	if lastSeq, ok := kv.clientSeq[args.ClientId]; ok {
		if args.Seq <= lastSeq {
			reply.Value = kv.clientReply[args.ClientId]
			return
		}
	}

	oldValue, ok := kv.kv[args.Key]
	if ok {
		kv.kv[args.Key] = oldValue + args.Value
	} else {
		kv.kv[args.Key] = args.Value
	}
	reply.Value = oldValue
	kv.clientSeq[args.ClientId] = args.Seq
	kv.clientReply[args.ClientId] = reply.Value
}

func StartKVServer() *KVServer {
	kv := new(KVServer)

	// You may need initialization code here.
	kv.kv = make(map[string]string)
	kv.clientSeq = make(map[int64]int64)
	kv.clientReply = make(map[int64]string)
	return kv
}
