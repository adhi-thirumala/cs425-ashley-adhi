# MP4 - Drainstorm

## distributed streams of thinking

### adhi stream of thinking
#### changes we need to make
force 1 mib limit
refactor client into client struct - so making it makes the connections? or actually the config struct actually turned out to just be this lol - we could turn things onto impls of the config struct.


#### random musings
    - tokio io uring for file would be hype since we're effectively always reading  - but also rocksdb isnt io uring so who gaf

    - this is not fault tolerant at all if we keep most of the state in eye memory  - but it wont fail so who gaf

    - there has to be a better way to implement task fault tolerance than "on every tuple finish, ask the main guy who is alive and who to send to" - for autoscale off - this is potentially hardcodable - bc if we send to a dead thing - wal will take over - but also if we have standing connections to everyone, is this even an issue. network might as well be a `mkfifo` since its probably software loopback on the host. more thoughts on this below.

    - when tasks die - are we allowed to always respawn them on the same machine? if we can do this, a clean solution naturally falls out where on spawning a job - we give each stage and stage partition an id - and then just give that to every node that has the previous stages - and this is non changing because respawned jobs get an id which means that new ids never need to gain this list. 

    then you send tuples from stage to stage by consulting memory - and sending a message to that machine saying "send this tuple to this job id" - and those are constant across job restarts. - and then the machine determines the PID of the thing. and we keep the log in DKVS to make things work properly. 

    if we dont do this, stupid tech is to tell everyone "send this tuple to this ID" and if it doesnt have it, it just ignores it, but this probably nukes network bandwidth. other funny solution is gossip - in the same way we gossip the membership list - we can gossip the mapping of stage id to vm. this would be really crazy if we pulled it off - but we still have to deal with races - but also if we send it to an old one - the old one knows it has died before it gossips , so there technically isnt a race condition bc it can still write it into the log or send it to the right machine. this seems like an insane level of complexity tho. alternatively - we could invent a router node that just knows where everything is. oh nvm thats the eye. 

    the real solution for if we are not allowed to do this is to just ask the center node every time - easiest one is to literally say "where should this key go" and get back a VM number and a job ID. this is better than making the eye serve as a router bc only keys flow through and not values so relatively less data. but i really like the "only spawn killed tasks where they were before". but also as i write the rest of this i am beginning to think that this makes other things hard so we should probably just ask the eye every time what to do. nvm reading comprehension issue - we just cant do this. so we do indeed have to network hop for every finished tuple

    - wait wtf (noticed when i tried to determine how to tell the final stage what prefix to store the final value with) - we don't need to handle spawning multiple jobs on the same cluster??? i was imagining some nonsense. wtv we will implement it in a way that this works

#### things we need to do
first take in file - turn into linenumber, line tuple
```rust
struct Input {
    line_number: u64,
    line: String, //?? not sure abt this one - maybe Vec<u8>/Bytes::bytes
}
```


there is control node - and worker nodes - every node is a control node  - identified by IP.
u can spawn jobs on arbitrary nodes - u need to tell it where to listen from input - and then where to write output? or do we just start - and then like let nodes determine where to send to the next job. weird tech seems to encode metadata about the job (where to send what) into dkvs such that nodes can just read from that
perhaps like every time we spawn a job - we assign it some ID



```proto

```



so first - start all the nodes - we should do the thing where we make dkvs into a module i think - or we could just deploy dkvs on its own - and deploy the cells as their own thing - then the cells just have a set of active connections to dkvs - in this case - coordinator logic would be nice? but we dont have this so wtv - could slopfork to have but this would be annoying

then on each node - they should just like naturally all start - we have a repl that has all the old commands for mp3 - and then we can just like add more? so the tech might actually be to make mp4 the module here and then import it into mp3 lmfao - or figure out a way to also modularize the CLI - or we make the entire repl into one crate? - intuitively one big process seems the easiest to deal with - esp if some of the refactors end up being llm.

ok - so now that we have the repl - there is still a controller node - we could just make like --controller on startup be the file - but make it an `Option` - and if `None` - that means its you. - so the controller is still in the same process - we can just add another grpc service (good framework!). 

now we have the repl. the repl has all dkvs commands (which should theoretically just work). we should use eventual consistency mode for maximum number. this means N = 3, R = W = 2 (2 + 2 > 3 this time!!!!). health checking should also "just work".
now for the rainstorm repl (make sure to find a way to compose this nicely) - are clap structs composable?
```rust
enum RainstormArgs {
    RainStorm {
        stages: u64,
        tasks_per_stage: u64,
        stages: Vec<Stage>, //imagine we could force this size to be stages with dependent types, ArrayVec maybe? that would be a funny dep to add
        input_src: PathBuf,
        dkvs_dest_file: String // will come back to this,
        exactly_once: bool,
        autoscale_enabled: bool //we could make an enum that prevents the illegal combo of both of these being true
        input_rate: u64, //what even is this
        lw: u64, // only relevant if autoscale?
        hw: u64, // only relevant if autoscale? - more enums
    },
    ListTasks, //storable in dkvs or just in memory of the coordinator - second seems simpler
    KillTask {
        vm_id: u64,
     lg    pid: u64,
    }, //trivially implementable via grpc
    DumpLog {
        vm_id: u64,
        pid: u64,
        filename: PathBuf,
    }, //what is the point of this we have mp1 bro
    FinalStageOutput {
        filename: PathBuf,
    }, //trivial via grpc
    TerminateRun, //trivial via grpc
}

struct Stage {
    exe: PathBuf,
    args: Vec<String> //might be a more idiomatic way to do this - also like we dont want to fuck with clap - not sure where it would ever determine where this ends, so maybe just make this a String during clap parse and shlex it later? - so explicitly quote it
}
```

ok so imagine we start some run, what happens?
the eye needs to keep track of a few things.
information about a job entails effectively the entire rainstorm enum + which job is running on which vm - as well as some ID mapping that is generated for each task. - probably nice to maintain a mapping of task IDs to their stage - and then like change that stage somehow - can we get a graph with random access to nodes cleanly? that would be a clean way to store things nicely bc u can just do (get neighbors) - and then insert and remove things in the graph. we could also store all node metadata in this graph itself. then each job is only a graph bc like we can just tack on relevant info where we need.

then - for each task - pick tasks_per_stage different VMs - and send the following payload
exe 
argv
one of { // or we could just choose to maintain the graph all the time
all possible VM + ID mappings of the results or dkvs_file_prefix to determine where to send it out to (does it matter if everyone gets this in the same order? idts bc consistent hashing stil consistent but who gaf) ,
autoscale (the implication being that if this is the case - we have to ask the center node where to send everything every time)
}
exactly once yes no
your id (such that when someone sends something toa node you know where to send it ti)
and then return the PID of the process to be saved (this is purely for killing purposes) - although we could decide to not save ths a d then just let the cell manage this

also specifically spawn the source job on the machine that made the request (this could just be the return value of this job?)

now on each cell - we expose the following
start_job(the above things) -> pid or not
start_source_job(the above things) -> pid or not //but this one can't get killed
stop_job(id)
graceful stop(id) -> for autoscale purposes
ls_tasks()
clear_up() -> for terminal_run process //bc storms do that
process(id, tuple) -> ack one its processed? need to think more abt what actually determines success here

eye exposes the following 
start job (with cli opts for RainStorm)
things to support other cli commands
where_next (key, source stage) - hashes key - divides by number of neighbors in graph


within each task on a cell
the cell spawns a tokio task who owns this - it races receive on a oneshot sender vs some unix stream and rwites to an output unix stream - both of which are typed
TODO: SOLVE DEADLOCK MAYBE then - since we have the unix stream primitive - we can determine task death trivially when write returns 0 (deal with input case somewhere else, need to make sure this doesnt deadlock - no readers from a pipe means that writer waits forever) - and then when task dead -  - ask for eye to respawn
each cell should maintain a map of VM number to channel such that the return value of the hash function can just be a vm number





#### exactly once
no fucking clue - itx effectively a wal - ashley figure this one out please
what if this is off btw - do we just accept correctness issues?








#### resource manager
atomic float - and then have a tokio timer go off every second which reports it and resets it to 0 (should atomically xchg with 0 to make sure that we get an accurate number and dont not measure anything) and then tell it back to the eye so the eye can keep track of things - make RM a tokio task

#### autoscale
scale down without breaking things seems so crazy - i think the tech is to remove it from the graph so uture things never get it - and then wait for it to have 0 incoming network requests - but what if the network is slow?? (not going to happen irl but still) - actually jsut time ppl out anywyas so this is fine - and dont accept incoming connections. connection draining!!!!



#### the actual executables
it would be so funny if we invented a DSl or something for this - or even used roto/lua/something else embeddable to write the script - and then wrote a runtime in rust that handled input and output via this unix pipe thing.
if not - we just write normal rust programs. does this mean that jobs are single threaded? we could use rayon here. and then the output pipe is just mpsc

#### audit trail
this is nonsense







### ashley stream of thinking

#### Part 1 - Rainstorm
> RainStorm is a stream-processing framework where users specify a sequence of transformations on input data to produce one or more streams of output data [. . . that] can run on an arbitrary number of machines

- stream: sequence of <key, value> tuples
- supports <= 3 processing stages
- reads an input file from the VM on which the "Source Stream" task runs, produces a source stream of <line number, line> tuples for the first stage to consume
- each state must have parallel tasks
    - each task must process >= 1 input streams from the previous stage and produce >= 1 streams for tasks in the next stage
    - output stream from final stage continuously to the console, and store to the DVKS; and eventually write out to a file at the end of the run (`final_stage_output`)
        - final stage must store output stream as 1MiB chunks, "which can then be read and reconstituted into a single output file for test validation.  Data streaming into a stage is partitioned among the tasks of the stage uniformly"

#### Supported operations
- Transform: user-defined function on each tuple and send to the next stage
- Filter: filter out tuples that don't satisfy a condition, and send remaining to the next stage
- AggregateByKey: maintain a running aggregate statistic of all records seen so far and pass the aggregate to the next stage

#### Behaviour
- each stage must have multiple tasks
- "you must partition the incoming stream to a stage such that each task receives approximately the same number of tuples"
    - "You are not required to design load balancing guarantees.  A best-effort approach will suffice"
- cluster has up to N (10) server machines
    - worker tasks are scheduled on them; count not limited by M
- a leader task is responsible for all critical functionalities (receiving commands, scheduling tasks, determining hash partition functions, handling failures; any coordination activity)
- **assume the leader and source stage task will never fail**
    - will not crash or stop any of the VMs or DKVS tasks
    - failures triggered by killing worker tasks
    - ech task is a separate process 
        - wow IPC time!!!!
    - task failure must be detected within 3-4 seconds
        - on failure, leader must restart and add to appropriate stage
        - must not result in incorrect outputs
        - **must tolerate up to 2 concurrent task failures**
- **exactly-once semantics**: each input tuple is processed exactly once by each stage
    - DKVS is assumed to be always available
    - each stage must track which tuples it has processed and which tuples have been processed by the next stage
        - source stage only tracks the latter
    - each stage ACKs a tuple once it has processed it
    - sender resends if ACK times out
    - receiver must check for duplicates to avoid double processing--discard but ACK
    - "one method is for a sender task to associate a unique ID with each outgoing tuple and for the receiver task to use that ID for such detection"
    - "To support exactly-once semantics across task failures and restarts, each task must persist the aforementioned tracking; in other words, each task maintains this tracking as log entries in the DKVS.  Each task has an identity, and the leader must ensure that a restarted task inherits the corresponding failed task's identity, even when the task is restarted on a VM that is different from the failed task's VM.  The restarted task can use the identity to locate and read its log entries in DKVS.  A restarted task can look at (and replay) its log to figure out which input tuples it has processed (and ask'ed), and which output tuples have been ack'ed by the next stage.  If a task fails, the leader must restart the task to bring the total number of tasks back to the level it was before the failure."
        - i can't parse this right now
    - will not fail stateful operators that implement aggregation.
        - "You can also use `op_args` to pass in a boolean flag that indicates if this is a stateful operator."
- **autoscaling**: dynamic adjustment of task count in each stage based on processing load.  enablement is mutually exclusive with exactly-once semantics
    - expect at-least-once delivery, even during any autoscaled-triggered changes to task count (no drop)
    - do not require autoscaling a stateful stage
    - no failures will be triggered when autoscale is enabled
    - rah i don't wnt to copy it down

#### Functionality
```bash
RainStorm <Nstages> <Mtasks_per_stage> \ 
    <op1_exe> <op1_args> ... <opNstages_exe> <opNstages_args> \
    <input src_file> <DKVS_dest_file> \ 
    <exactly_once:true|false> <autoscale_enabled:true|false> \
    <INPUT_RATE> <LW> <HW>
```

- each `exe` takes as input a <key, value> tuple and produces one or more <key, value> tuples
- `input_src_file`: location/name of input file stored locally in the VM running the Source task
- `DKVS_dest_file`: "must be used as a prefix for the keys to the output steam getting stored in the DKVS, and is also the name of the output file that should be reconstituted using these DKVS entries"
- operators take input via stdin and produce output via stdout
    "their RainStorm task can feed the input to and receive the output from the operator"



## Part 2 - Performance comparison
