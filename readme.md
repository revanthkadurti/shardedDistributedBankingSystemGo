# 2PC IMPLEMENTATION

> If you press a menu option and **nothing happens**, just press it **again**.  

---

## Project Layout (expected)
```
.
├─ go.mod                      
├─ proto/
│  └─ paxos.proto              
│  └─ (generated) proto files
├─ server/
│  └─ server.go                 
├─ runner/
│  └─ runner.go                
│─ testdata/              
│  └─  all the test data would be stored here
│─ data/              
│  └─  all the generated db are stored here
│─ scripts/              
│  └─ generate_benchmarks.py
```

> In `proto/paxos.proto` ensure:
> ```proto
> option go_package = "two_pc/proto;proto";
> ```

---

## 1) Generate gRPC code

Run **from the project root** (folder containing `go.mod`):

**macOS / Linux**
```bash
protoc \                              
  --go_out=paths=source_relative:. \
  --go-grpc_out=paths=source_relative:. \
  proto/paxos.proto
```

**Windows (PowerShell/CMD)**
```powershell
protoc ^
  --go_out=. --go_opt=paths=source_relative ^
  --go-grpc_out=. --go-grpc_opt=paths=source_relative ^
  proto/paxos.proto
```

This generates/overwrites:
- `proto/paxos.pb.go`
- `proto/paxos_grpc.pb.go`


## 2) Run 9 or more terminals

Open **terminals** and start each node:

**Terminal 1**
```bash
cd server
go run ./server/server.go 1 or ./server/server.exe 1
```

**Terminal 2**
```bash
cd server
go run  run ./server/server.go 2 or ./server/server.exe 2
```

**Terminal 3**
```bash
cd server
go run  run ./server/server.go 3 or ./server/server.exe 3
```

**Terminal 4**
```bash
cd server
go run  run ./server/server.go 4 or ./server/server.exe 4
```

**Terminal 5**
```bash
cd server
go run  run ./server/server.go 5 or ./sevrer/server.exe 5
```

## 3) Start the Runner (interactive menu)

Open a **new terminal**:

```bash
cd runner
go run ./runner or ./runner/runner.exe
```
The data that is used in the project has to be changed manually as I have assigned variable names to paths and used them in the loadTestCases function


## 4) To generate the benchmarking data files

Open a **new terminal and go to the root directory of the project**:

```bash
 python3 scripts/generate_benchmarks.py
```

## 5) Completed bonus Consistency levels + Configurable clusters

CREATE AS MANY TERMINALS AS YOU WANT ACCODING TO YOUR NEED AND THEN UPDATE THE VARIABLES IN BOTH RUNNER.GO AND SERVER.GO 

```bash
The variables that are responsible for configuring the cluster size and number of clusters are :
    numClusters    
	nodesPerCluster
if you edit these you the rest of the sharding happens on its own
```

If you want to test different consistency levels you can just add one more parameter into the transaction csv 
eg : (6001, 6002, 1, eventual)
Available consistency levels : Linearizable(default), Sequential, Eventual
