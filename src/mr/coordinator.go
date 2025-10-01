package mr

import (
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

// 管理任务状态
// 处理worker的RPC请求
// 检测任务是否超时
// 协调map，reduce任务的分配
type Task struct {
	FileName  string //map任务对应的文件
	status    string //idle, inProgress, done
	taskId    int
	startTime time.Time //任务开始时间
	TaskType  string
}

type Coordinator struct {
	// Your definitions here.
	mu             sync.Mutex
	reduceTasks    []Task //reduce任务队列
	mapTasks       []Task //map任务队列(不是先进先出)，就代表是一堆任务
	nReduce        int    //reduce任务分区，指定该reduce任务进入哪个桶/槽，应该是由hash（key）% nReduce决定
	mapTaskDone    bool   //所有maptask完成为true 在ReportTask里更新
	reduceTaskDone bool   //所有reducetask完成为true 在ReportTask里更新
	files          []string
	nextTaskID     int
}

//************************实现分配任务**************************************************
// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	//检查是否有任务超时
	c.checkTaskTimeout() //实现在后面

	//所有任务都已经完成
	if c.mapTaskDone && c.reduceTaskDone {
		reply.TaskType = TASK_TYPE_EXIT
		return nil
	}
	//分配map任务
	if !c.mapTaskDone {
		for i := range c.mapTasks {
			if c.mapTasks[i].status == "idle" { //未分配
				c.mapTasks[i].status = "inProgress" //更新任务状态：分配中
				reply.TaskType = TASK_TYPE_MAP      //分配map任务
				reply.TaskId = c.mapTasks[i].taskId
				reply.Filename = c.mapTasks[i].FileName
				reply.MapTaskNum = c.mapTasks[i].taskId
				reply.NReduce = c.nReduce
				reply.NMap = len(c.mapTasks)
				c.mapTasks[i].startTime = time.Now()
				log.Printf("分配map任务: %v, 文件名: %v\n", reply.TaskId, reply.Filename)
				return nil
			}
		}
		//如果map任务都已经分配，但还未完成
		reply.TaskType = TASK_TYPE_WAIT
		return nil
	}
	//分配reduce任务
	if c.mapTaskDone && !c.reduceTaskDone {
		for i := range c.reduceTasks {
			if c.reduceTasks[i].status == "idle" { //未分配
				c.reduceTasks[i].status = "inProgress" //更新任务状态：分配中
				reply.TaskType = TASK_TYPE_REDUCE      //分配reduce任务
				reply.TaskId = c.reduceTasks[i].taskId
				reply.ReduceTaskNum = c.reduceTasks[i].taskId
				reply.NReduce = c.nReduce
				reply.NMap = len(c.mapTasks)
				c.reduceTasks[i].startTime = time.Now()
				log.Printf("分配reduce任务: %v\n", reply.TaskId)
				return nil
			}
		}
		//如果reduce任务都已经分配，但还未完成
		reply.TaskType = TASK_TYPE_WAIT
		return nil
	}

	// No matching case found; return wait by default
	reply.TaskType = TASK_TYPE_WAIT
	return nil
}

// up的实现顺带把maptaskdone的更新也做了,我这里没用，b站视频：coordinator实现下8:53
func (c *Coordinator) checkTaskTimeout() {
	//超时时间
	timeoutDuration := 10 * time.Second
	now := time.Now()
	//检查map任务是否超时
	if !c.mapTaskDone {
		for i := range c.mapTasks {
			if c.mapTasks[i].status == TASK_STATUS_IN_PROGRESS {
				if now.Sub(c.mapTasks[i].startTime) > timeoutDuration {
					//任务超时，重新分配
					log.Printf("map任务超时,重新分配: %v, 文件名: %v\n", c.mapTasks[i].taskId, c.mapTasks[i].FileName)
					c.mapTasks[i].status = TASK_STATUS_IDLE
				}
			}
		}
	}
	//检查reduce任务是否超时
	if !c.reduceTaskDone {
		for i := range c.reduceTasks {
			if c.reduceTasks[i].status == TASK_STATUS_IN_PROGRESS {
				if time.Since(c.reduceTasks[i].startTime) > timeoutDuration {
					//任务超时，重新分配
					log.Printf("reduce任务超时,重新分配: %v\n", c.reduceTasks[i].taskId)
					c.reduceTasks[i].status = TASK_STATUS_IDLE
				}
			}
		}
	}
}

//************************报告任务是否已经完成******************************************

func (c *Coordinator) ReportTaskDone(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if args.TaskType == TASK_TYPE_MAP {
		c.mapTasks[args.TaskId].status = "completed"

		// 检查是否所有 Map 都完成
		allDone := true
		for _, t := range c.mapTasks {
			if t.status != "completed" {
				allDone = false
				break
			}
		}
		if allDone {
			c.mapTaskDone = true
			fmt.Println("所有 Map 任务完成，进入 Reduce 阶段")
		}

	}

	if args.TaskType == TASK_TYPE_REDUCE {
		c.reduceTasks[args.TaskId].status = "completed"
		// 检查 Reduce 是否都完成
		allDone := true
		for _, t := range c.reduceTasks {
			if t.status != "completed" {
				allDone = false
				break
			}
		}
		if allDone {
			c.reduceTaskDone = true
			fmt.Println("所有 Reduce 任务完成 ")
		}
	}

	return nil
}

// start a thread that listens for RPCs from worker.go
// 用于实现coordinator和worker的通信，coordinator监听rpc请求，worker发送rpc请求
// coordinator监听rpc请求，worker发送rpc请求，coordinator根据请求类型调用对应的处理函数
func (c *Coordinator) server() {
	// 注册Coordinator结构体的方法，使其可以通过RPC调用
	rpc.Register(c)
	// 设置RPC通过HTTP处理
	rpc.HandleHTTP()
	// l, e := net.Listen("tcp", ":1234")
	// 生成UNIX域套接字文件名
	sockname := coordinatorSock()
	// 删除可能已存在的套接字文件
	os.Remove(sockname)
	// 使用UNIX域套接字监听连接
	l, e := net.Listen("unix", sockname)
	// 检查监听是否出错
	if e != nil {
		log.Fatal("listen error:", e)
	}
	// 在新的goroutine中启动HTTP服务
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	ret := false

	// Your code here.
	if c.mapTaskDone && c.reduceTaskDone {
		ret = true
	}

	return ret
}

/*
// 主进程调用，用来判断整个 MapReduce 是否完成
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mapTaskDone && c.reduceTaskDone
}
*/
// ************初始化coordinator,分配map和reduce任务***********************
// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{
		//mu sync.Mutex
		reduceTasks:    make([]Task, nReduce),
		mapTasks:       make([]Task, len(files)),
		nReduce:        nReduce, //感觉有点多余
		mapTaskDone:    false,
		reduceTaskDone: false,
		files:          files,
		nextTaskID:     0,
	}
	//初始化map任务
	for i, task := range c.files {
		c.mapTasks[i] = Task{
			taskId:   i, //taskId就是map任务编号
			FileName: task,
			status:   "idle",
		}
	}
	//初始化reduce任务 nReduce就是hash槽，也即是中间文件的数量
	for i := 0; i < nReduce; i++ {
		c.reduceTasks[i] = Task{
			taskId: i,
			status: "idle",
		}
	}

	// Your code here.

	c.server()
	return &c
}
