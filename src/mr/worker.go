package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// ByKey for sorting by Key
type ByKey []KeyValue

func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

//请求任务
//执行map/reduce任务
//处理文件输入输出
//汇报任务完成状态

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// Your worker implementation here.
	workerId := os.Getpid()
	log.Printf("worker start, pid=%d\n", workerId)
	for {
		task := getTask(workerId)
		switch task.TaskType {
		case TASK_TYPE_MAP:
			//执行map任务
			doMapTask(task, mapf, workerId)
		case TASK_TYPE_REDUCE:
			//执行reduce任务
			doReduceTask(task, reducef, workerId)
		case TASK_TYPE_WAIT:
			//等待一段时间继续请求任务
			log.Printf("worker %d: wait for task\n", workerId)
			time.Sleep(time.Second)
		case TASK_TYPE_EXIT:
			//退出
			log.Printf("worker %d: exit\n", workerId)
			return
		default:
			log.Fatalf("worker %d: unknown task type %s\n", workerId, task.TaskType)
		}

	}
}
func getTask(workerId int) GetTaskReply {
	//请求任务
	args := GetTaskArgs{}
	reply := GetTaskReply{}
	if ok := call("Coordinator.GetTask", &args, &reply); !ok { //call函数就在本文件最后面
		log.Fatalf("worker %d: failed to get task\n", workerId)
	}
	return reply
}

// 汇报任务完成 封装coordinatoer.ReportTaskDone的RPC调用
func reportTaskDone(workerId int, taskId int, taskType string) {
	args := ReportTaskArgs{
		TaskType:  taskType,
		TaskId:    taskId,
		WorkerId:  workerId,
		Completed: true,
	}
	reply := ReportTaskReply{
		Ok: true,
	}
	if ok := call("Coordinator.ReportTaskDone", &args, &reply); !ok {
		log.Fatalf("worker %d: failed to report task done\n", workerId)
	}

}

func doMapTask(task GetTaskReply, mapf func(string, string) []KeyValue, workerId int) {
	//读取文件内容
	file, err := os.Open(task.Filename)
	if err != nil {
		log.Fatalf("worker %d: failed to open file %s, err=%v\n", workerId, task.Filename, err)
	}
	defer file.Close()
	content, err := os.ReadFile(task.Filename)
	if err != nil {
		log.Fatalf("worker %d: failed to read file %s, err=%v\n", workerId, task.Filename, err)
	}
	//执行map函数,定义在wc.go里
	kva := mapf(task.Filename, string(content))
	//将map结果(中间结果）分成nReduce份
	intermediate := make([][]KeyValue, task.NReduce)
	for _, kv := range kva {
		bucket := ihash(kv.Key) % task.NReduce
		intermediate[bucket] = append(intermediate[bucket], kv)
		task.ReduceTaskNum = bucket //记录该map任务对应的reduce任务编号
	}
	//将每个桶放到对应的临时文件中
	for i := 0; i < task.NReduce; i++ {
		tempFileName := fmt.Sprintf("mr-%d-%d", task.MapTaskNum, i) //中间文件命名：mr-map任务编号（与文件顺序同）-bucket编号
		tempFile, err := os.Create(tempFileName)
		if err != nil {
			log.Fatalf("worker %d: failed to create temp file %s, err=%v\n", workerId, tempFileName, err)
		}
		enc := json.NewEncoder(tempFile)
		for _, kv := range intermediate[i] {
			if err := enc.Encode(&kv); err != nil {
				log.Fatalf("worker %d: failed to encode kv %v, err=%v\n", workerId, kv, err)
			}
		}
		if err := tempFile.Close(); err != nil {
			log.Fatalf("worker %d: failed to close temp file %s, err=%v\n", workerId, tempFileName, err)
		}
	}
	//汇报任务完成
	reportTaskDone(workerId, task.TaskId, TASK_TYPE_MAP)
}
func doReduceTask(task GetTaskReply, reducef func(string, []string) string, workerId int) {
	//读取对应的中间文件
	intermediate := []KeyValue{}
	for i := 0; i < task.NMap; i++ {
		fileName := fmt.Sprintf("mr-%d-%d", i, task.ReduceTaskNum) //中间文件命名：mr-map任务编号（与文件顺序同）-bucket编号
		file, err := os.Open(fileName)
		if err != nil {
			log.Fatalf("worker %d: failed to open intermediate file %s, err=%v\n", workerId, fileName, err)
		}
		dec := json.NewDecoder(file)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			intermediate = append(intermediate, kv)
		}
		if err := file.Close(); err != nil {
			log.Fatalf("worker %d: failed to close intermediate file %s, err=%v\n", workerId, fileName, err)
		}
	}
	// 对中间结果按key排序，shuffle
	sort.Sort(ByKey(intermediate))

	// 创建临时输出文件
	templeFile, err := os.CreateTemp("", "mr-out-*")
	if err != nil {
		log.Fatalf("worker %d: failed to create temp output file, err=%v\n", workerId, err)
	}
	defer templeFile.Close()
	//对每个key调用reduce函数，写入临时输出文件tempeFile。源码来自于mrsequential.go
	i := 0
	for i < len(intermediate) {
		j := i + 1
		for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, intermediate[k].Value)
		}
		output := reducef(intermediate[i].Key, values)

		// this is the correct format for each line of Reduce output.
		fmt.Fprintf(templeFile, "%v %v\n", intermediate[i].Key, output) //将结果写入临时文件templefile里（一个io.writer）

		i = j
	}
	//2025.9.20 23.13。貌似到这worker节点就定义完成了
	//将临时文件重命名为mr-out-x
	outFileName := fmt.Sprintf("mr-out-%d", task.TaskId)
	err = os.Rename(templeFile.Name(), outFileName)
	if err != nil {
		log.Fatalf("worker %d: failed to rename temp file %s to output file %s, err=%v\n", workerId, templeFile.Name(), outFileName, err)
	}
	//汇报任务完成
	reportTaskDone(workerId, task.TaskId, TASK_TYPE_REDUCE)
}

// example function to show how to make an RPC call to the coordinator.
//

// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
// rpc调用coordinator的方法，call（coordinator方法名，参数，返回值）来使得函数像本地函数一样，call就是rpc调用函数
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
