package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"os"
	"strconv"
)

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.
// 任务类型常量
const (
	TASK_TYPE_MAP    = "Map"
	TASK_TYPE_REDUCE = "Reduce"
	TASK_TYPE_WAIT   = "Wait"
	TASK_TYPE_EXIT   = "Exit"
)

// 任务状态常量
const (
	TASK_STATUS_IDLE        = "idle"       //未分配
	TASK_STATUS_IN_PROGRESS = "inProgress" //进行中
	TASK_STATUS_COMPLETED   = "completed"  //已完成
)

// *******************************************************************************
// 请求任务的参数
type GetTaskArgs struct {
	WorkerId int
}

// 请求任务的回复
type GetTaskReply struct {
	TaskType      string //Map or Reduce or Wait or Exit 见上常量
	WorkerId      int
	TaskId        int
	Filename      string //map任务对应的文件名
	MapTaskNum    int    //map任务编号。0 - len(files)-1//在实际构造中赋值为taskId，taskId就是根据文件顺序生成的
	ReduceTaskNum int    //reduce任务编号  0 - (NReduce-1)
	NMap          int    //map任务总数，比如有三个文件就有三个map任务
	NReduce       int    //reduce任务总数(输出分区数) hash（key）% NReduce

}

// *******************************************************************************
// 汇报任务完成的参数
type ReportTaskArgs struct {
	TaskType  string // 见上常量
	TaskId    int
	WorkerId  int
	Completed bool
}

// 汇报任务完成的回复
type ReportTaskReply struct {
	Ok bool //是否成功
}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
