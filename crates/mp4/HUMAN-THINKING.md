# MP4 - Drainstorm

> (d)RainStorm is a stream-processing framework where users specify a sequence of transformations on input data to produce one or more streams of output data [. . . that] can run on an arbitrary number of machines

Good questions: https://piazza.com/class/mswcsieiaip5ju/post/492
Demo instructions: https://piazza.com/class/mswcsieiaip5ju/post/483

## random musings
- tokio io uring for file would be hype since we're effectively always reading  - but also rocksdb isnt io uring so who gaf

- this is not fault tolerant at all if we keep most of the state in eye memory  - but it wont fail so who gaf

- there has to be a better way to implement task fault tolerance than "on every tuple finish, ask the main guy who is alive and who to send to" - for autoscale off - this is potentially hardcodable - bc if we send to a dead thing - wal will take over - but also if we have standing connections to everyone, is this even an issue. network might as well be a `mkfifo` since its probably software loopback on the host. more thoughts on this below.
    - ashely: i wuold also like to avoid doubling RTT on everything.  can we hardcode the range partitioning mechanism/whatever (you describe this better than i can in the next bullet) and have the leader node send topology updates

        if a node is stale, it just sends tuples to the wrong place without acknowledgement until it gets unstale
        
        and what even is the probability of a topology update message failing because it's just loopback (again fake fault tolerance)

- when tasks die - are we allowed to always respawn them on the same machine? if we can do this, a clean solution naturally falls out where on spawning a job - we give each stage and stage partition an id - and then just give that to every node that has the previous stages - and this is non changing because respawned jobs get an id which means that new ids never need to gain this list. 

    then you send tuples from stage to stage by consulting memory - and sending a message to that machine saying "send this tuple to this job id" - and those are constant across job restarts. - and then the machine determines the PID of the thing. and we keep the log in DKVS to make things work properly. 

    if we dont do this, stupid tech is to tell everyone "send this tuple to this ID" and if it doesnt have it, it just ignores it, but this probably nukes network bandwidth. other funny solution is gossip - in the same way we gossip the membership list - we can gossip the mapping of stage id to vm. this would be really crazy if we pulled it off - but we still have to deal with races - but also if we send it to an old one - the old one knows it has died before it gossips , so there technically isnt a race condition bc it can still write it into the log or send it to the right machine. this seems like an insane level of complexity tho. alternatively - we could invent a router node that just knows where everything is. oh nvm thats the eye. 

    the real solution for if we are not allowed to do this is to just ask the center node every time - easiest one is to literally say "where should this key go" and get back a VM number and a job ID. this is better than making the eye serve as a router bc only keys flow through and not values so relatively less data. but i really like the "only spawn killed tasks where they were before". but also as i write the rest of this i am beginning to think that this makes other things hard so we should probably just ask the eye every time what to do. nvm reading comprehension issue - we just cant do this. so we do indeed have to network hop for every finished tuple

    ashley: i think they are trying to give us free will so we can do this.  it is nice for us because then we don't really have to maintain an evolving toplogy.

- wait wtf (noticed when i tried to determine how to tell the final stage what prefix to store the final value with) - we don't need to handle spawning multiple jobs on the same cluster??? i was imagining some nonsense. wtv we will implement it in a way that this works

## Necessary changes
- force 1 mib limit
- refactor client into client struct - so making it makes the connections? or actually the config struct actually turned out to just be this lol - we could turn things onto impls of the config struct.

## Running
```bash
RainStorm <Nstages> <Mtasks_per_stage> \ 
    <op1_exe> <op1_args> ... <opNstages_exe> <opNstages_args> \
    <input src_file> <DKVS_dest_file> \ 
    <exactly_once:true|false> <autoscale_enabled:true|false> \
    <INPUT_RATE> <LW> <HW>
```

- `Nstages`: N in [1 ,3], executes exactly one operator of type transform, filter, or aggregateByKey, performed via `opx_exe` and `opx_exe`
- `Mtasks_per_stage`: number of tasks per stage
- `opx_exe`: user-specified executables, input: `<key,value>` tuple, output: zore or more `<key,value> tuples
- `opx_args`: not really sure, "In our example application, `op1_args` can be the grep pattern used by`op1_exe` from stage1.
- `input_src_file`: location/name of input file stored locally in the VM running the Source task
- `DKVS_dest_file`: "must be used as a prefix for the keys to the output steam getting stored in the DKVS, and is also the name of the - output file that should be reconstituted using these DKVS entries"
- `exactly_once`: below
- `autoscale_enabled`, `LW`, `HW`: below
`INPUT_RATE`: may or may not be specified in exactly-once runs

### Supported operations
- Transform: user-defined function on each tuple and send to the next stage
- Filter: filter out tuples that don't satisfy a condition, and send remaining to the next stage
- AggregateByKey: maintain a running aggregate statistic of all records seen so far and pass the aggregate to the next stage

>Stage 2 (AggregateByKey): Group by the Nth column in the dataset (column count starts from 0) and count the number of lines in each group. 
>
>N will be provided during the demo 
>
>You should treat missing data as an empty string - a key of its own.  Treat the single space (' ') as a separate key.
>
>Note that the system should partition outputs from stage1 to stage2 so that stage2 can compute per-key counts correctly.  Your design should not use a separate stage to combine subcounts for a given key. You can avoid this situation by partitioning the keyspace between your AggregateByKey tasks."

really suspicioys
## Assumptions
- **assume the leader and source stage task will never fail**
- will not crash or stop any of the VMs or DKVS tasks
- failures triggered by killing worker tasks
- ech task is a separate process 
    - wow IPC time!!!!
- DKVS is assumed to be always available
- "Note that we will fail only tasks that implement filter or transform operators and not fail stateful ones that implement aggregation."
- only one of exactly-once or autoscaling is enabled at a time, never both
- no failures will be triggered when autoscale is enabled
- "You can make assumptions about where you will invoke the rainstorm executable (e.g., from the leader machine)"
    - "Yes, you can assume that the leader is fixed."
- "We will run one at a time, but RainStorm instances should not conflict with each other."

## Their expectations
- each stage must have multiple tasks
- send tuples evenly to next task, best-effort is sufficient
- must tolerate up to 2 concurrent task failures
    - task failure must be detected within 3-4 seconds
        - on failure, leader must restart and add to appropriate stage
        - must not result in incorrect outputs
- do not require autoscaling a stateful stage
- "Configure MP3 to store 3 copies of each key (i.e., N=3) with R=2 and W=2."

## Modes
### Exactly-once semantics
> Each input tuple is processed exactly once by each stage

no fucking clue - itx effectively a wal - ashley figure this one out please
what if this is off btw - do we just accept correctness issues?
    ashley: it should just process again? the operations that they will fail are idempotent ish so

i think the spec's description of ACKing tuples sounds fine enough

#### LOG REPLAY
"each stage must track which tuples it has processed and *which tuples have been processed by the next stage*"
- this is the buffer of tuples which have been processed but not ack'd by the next stage
- what is a good way to store this? ` <<TASK_ID>#PENDING#<increasing_integer>, CSV_OF_TUPLES>`, where `increasing_integer` is if the buffer is > 1 MiB - start at 0 and keep going until we get a not found error
- it is also possible that a restarted task, via some extremely delayed message, receives a tuple that has been processed by itself and the next stage.  thus, a drop must also maintain a `<<TASK_ID>#SEEN#<increasing_integer>, <line numbers>>`
- both of these must be continuously updated?
    - on each tuple processing, the task updates the kv with the new v?
    - optimization: batching
        - but this is bad for non-graceful failures, aka the only failure mode we're expected to accomodate
    - task must also maintain `increasing_integer`
- prefix these with something that distinguishes entries per job

#### ????

i don't immediately know why they say this: "You can also use `op_args` to pass in a boolean flag that indicates if this is a stateful operator."
- don't tell me they are implying "oh this is a stateful operator we know it won't fail in our demo so actually we don't need to persist it to the dkvs!!"
- surely we can write a rust exe that can handle aggregation all on its own, without the drop needing to do anything meaningful

### Autoscaling
> dynamic adjustment of task count in each stage based on processing load.

- `INPUT_RATE`: "controls only the first stage's input rate"
- `LW`: lower bound rate for any stage?
- `HW`: higher bound rate for any stage?

scale down without breaking things seems so crazy - i think the tech is to remove it from the graph so uture things never get it - and then wait for it to have 0 incoming network requests - but what if the network is slow?? (not going to happen irl but still) - actually jsut time ppl out anywyas so this is fine - and dont accept incoming connections. connection draining!!!!

i am tempted to do this

- expect at-least-once delivery, even during any autoscaled-triggered changes to task count (no drop)

## Components and behavior
| Role | Generic term | Themed name | Why it fits |
|---|---|---|---|
| Control plane (one node) | leader / master | **Eye** | The eye is the calm center the whole storm turns around. It coordinates but doesn't do the work. |
| Per-node agent (like kubelet) | worker / node manager | **Cell** | A thunderstorm is actually made of storm cells, so "a storm is many cells" matches your design. |
| Unit of work on a node | task | **Drop** | Small, many, short-lived. | 
| Pipeline stage / operator | stage | **Band** | Rainbands are the rings of a storm. Use this only if you want to go all-in. |
| Input source | source / spout | **Front** | Weather comes in along a front. Optional. |

### Eye
autoscaling and task membership

atomic float - and then have a tokio timer go off every second which reports it and resets it to 0 (should atomically xchg with 0 to make sure that we get an accurate number and dont not measure anything) and then tell it back to the eye so the eye can keep track of things - make RM a tokio task

expose
- start job (with cli opts for RainStorm)
- things to support other cli commands
- where_next (key, source stage) - hashes key - divides by number of neighbors in graph

"so the controller is still in the same process" - Eye exists within a cell?

### Cell
exactly one per node


cell is really stupid
<!-- 
- start task
- kill task
- receive tuple (and forward to drop)
- send tuple (to next cell-drop) 
-->

each Cell exposes
- start_job(the above things) -> pid or not
- start_source_job(the above things) -> pid or not //but this one can't get killed
- stop_job(id)
- graceful stop(id) -> for autoscale purposes
- ls_tasks()
- clear_up() -> for terminal_run process //bc storms do that
- process(id, tuple) -> ack one its processed? need to think more abt what actually determines success here

### Drop
arbitrary number per node/job

exactly-once handled at this level?  thin wrapper around exec op_exe?
impls some trait so we know exactly what it does - is only a grpc client

each Drop
- CHANGE: GRPC OVER UNIX DOMAIN SOCKET
- the cell spawns a tokio task who owns this - it races receive on a oneshot sender vs some unix stream and rwites to an output unix stream - both of which are typed
- TODO: SOLVE DEADLOCK MAYBE then - since we have the unix stream primitive - we can determine task death trivially when write returns 0 (deal with input case somewhere else, need to make sure this doesnt deadlock - no readers from a pipe means that writer waits forever) - and then when task dead -  - ask for eye to respawn
- each cell should maintain a map of VM number to channel such that the return value of the hash function can just be a vm number
    
### Band
what is there to elaborate on

### Front
exactly one per job, located on the VM with the input file

## Drainstorm start-up
Suppose that at this point all relevant VMs are up and each have a Cell runnning.  One VM has the Eye running.  The VM, WLOG VM#1, with the `input_src_file` runs the Rainstorm command above (ASSUMPTION: Rainstorm is always run from the VM containing the `input_src_file`).

Suppose the Eye is specified and known on start-up via cli args, `Option`

Suppose DKVS is running with N=3 and R=W=2 under eventual consistency

### Repl
```rust
#[derive(Parser, Debug)]
#[command(multicall = true, rename_all = "snake_case")]
enum Command {
    #[command(name = "RainStorm", rename_all = "snake_case")]
    RainStorm {
        #[arg(value_parser = clap::value_parser!(u8).range(1..=3))]
        n_stages: u8,
        #[arg(value_parser = clap::value_parser!(u32).range(1..))]
        tasks_per_stage: u32,
        #[arg(required = true, num_args = 2..=6, value_names = ["OP_EXE", "OP_ARGS"])]
        ops: Vec<String>,
        #[arg(long)] input_src_file: PathBuf,
        #[arg(long)] dkvs_dest_file: String,
        #[arg(long, conflicts_with = "autoscale_enabled")] exactly_once: bool,
        #[arg(long, requires_all = ["input_rate", "lw", "hw"])] autoscale_enabled: bool,
        #[arg(long)] input_rate: Option<u64>,
        #[arg(long, requires = "autoscale_enabled")] lw: Option<u64>,
        #[arg(long, requires = "autoscale_enabled")] hw: Option<u64>,
    },
    ListTasks, //storable in dkvs or just in memory of the coordinator - second seems simpler
    KillTask {
        vm_id: u64,
        pid: u32,
    }, //trivially implementable via grpc
    DumpLog {
        vm_id: u64,
        pid: u32,
        filename: PathBuf,
    }, //what is the point of this we have mp1 bro
    FinalStageOutput {
        dest_file: String,
    }, //trivial via grpc
    TerminateRun, //trivial via grpc
}

struct Stage {
    exe: PathBuf,
    args: Vec<String> //might be a more idiomatic way to do this - also like we dont want to fuck with clap - not sure where it would ever determine where this ends, so maybe just make this a String during clap parse and shlex it later? - so explicitly quote it
}

use clap::error::ErrorKind;
use std::path::PathBuf;

fn parse_stages(n_stages: u8, ops: Vec<String>) -> Result<Vec<Stage>, clap::Error> {
    if ops.len() != 2 * n_stages as usize {
        return Err(clap::Error::raw(
            ErrorKind::WrongNumberOfValues,
            format!(
                "expected {n_stages} <OP_EXE> <OP_ARGS> pairs ({} words), got {} words\n",
                2 * n_stages,
                ops.len()
            ),
        ));
    }
    let mut ops = ops.into_iter();
    let mut stages = Vec::with_capacity(n_stages as usize);
    while let (Some(exe), Some(args)) = (ops.next(), ops.next()) {
        let Some(args) = shlex::split(&args) else {
            return Err(clap::Error::raw(
                ErrorKind::InvalidValue,
                format!("unbalanced quotes in args for '{exe}': {args:?}\n"),
            ));
        };
        stages.push(Stage { exe: exe.into(), args });
    }
    Ok(stages)
}
```

### Operation
#### what is an ACK
- under exactly once, an ACK from a drop means a tuple has been **processed** at any point in time 
    - "associate a unique ID with each outgoing tuple"
- under autoscaling, an ACK from a drop means a tuple has been **received**
    - this is just to align with "at-least-once delivery semantic" per-the-spec (which doesn't necessarily enail at-least-once processing)

#### wahoo
1. run drainstorm command on leader that is running the eye and has the input source file
    - parse command and determine what drops are being run where
2. send commands to corresponding VMs/cells telling them to startup their drops
    ```proto
    exe
    argv
    graph topology of drops and bands
      - might need to send autoscale:true|false to correctly ACK
    exactly_once:true|false
    the drop's id
    ```
    - wait for them to respond with drop PID (for killing later)
    - if no response after timeout, tell them again to create drop?
        - if slow request, receiver should know not to create duplicate drops (idempotent via task id)
    - drops should heartbeat to... ~~the eye?~~ the cell (seems better), configure with detection within 3s
3. spawn front and send tuples
    - front has awareness of the network topology and knows where to send tuples to next (alternatively +1 network hop)
    - if INPUT_RATE defined, output at INPUT_RATE
    ```rust
    struct Input {
        line_number: u64,
        line: String, //?? not sure abt this one - maybe Vec<u8>/Bytes::bytes
    }
    ```
    - if exactly once: maybe sequentially number all tuples for duplicate detection
        - why can't i use line number?
        - i'm going to use line number
    - if autoscaling: it's part of the tuple anyway just send it
4. operation
    1.  cell/drop
        - cells recieve tuples and forward them to the corresponding drop
        - on cell receiving processed tuple:
            - recheck destination on each retry
            - if exactly-once: log and persist the processing of the tuple in DKVS (seen and pending), cell continuously sends to next cell until ACK
                - once subsequent task has processed and persisted the result of the outgoing tuple, the current task no longer has to persist the outgoing tuple in DKVS (update pending entry... i guess...)
                - this log persistance gets annoying across 1 MiB boundaries but whatever i think
            - if autoscaling: this one should also continuously send to the next cell until ACK, but with different a definition of ACK
            - normally: does nonautoscaling expect at-least-once delivery?  either way it's fine to just implement either way
        - continuously
            - if exactly once: listen for topology changes
            - if autoscaling: cells must monitor the output of their drops and report their rate to the eye for autoscaling
                - cannot aggregate to per-cell because each cell's drops are potentially responsible for multiple stages
            - normally: listen for topology changes
    2. drop
        - on drop reception
            - if exactly once: check if tuple is duplicate (logs).  if duplicate, drop and ACK.  otherwise, continue to process  
            - if autoscaling: process it; autoscaling and exactly-once are mutually exclusive
            - normally: process it
        - on drop processing
            - something something opx_exe stdin stdout something something boring
        - after drop processing: give back to cell
        - when a drop fails:
            - it stops heartbeating and the cell detects it within 3s
            - cell tells eye? and eye respawns it somewhere and communicates this to cells
                - if no ack on drop, resend
        - when a drop restarts:
            - a drop is born with its id, which should be the id of the drops it's replacing
            - there's nothing that stops us from respawning it on the same machine
            - if exactly once: a drop should log replay itself (read `increasing_integer` from DKVS until not found), and ack once it's finished log replaying to signify that it can handle tuples now
            - if autoscaling: tldr; dgaf. no log replay necessary since exactly-once is not enabled.  there is no worry of some task with id 4 has spawned and must know if any tasks of id 0, 1, 2, or 3 have handled some tuple T.  drops under autoscaling receive tuples, process them, make sure the next stage receives them, and move on.
    3. eye
        - monitor drop status and spawn necessary tasks
        - if exactly-once: it implicitly tells cells when drops fail?  since they only fail manually (kill command), rather than sporadically on their own
        - if autoscaling: monitor rates per stage and autoscale appropriately

### Unorganized comments
3. so first - start all the nodes - we should do the thing where we make dkvs into a module i think - or we could just deploy dkvs on its own - and deploy the cells as their own thing - then the cells just have a set of active connections to dkvs - in this case - coordinator logic would be nice? but we dont have this so wtv - could slopfork to have but this would be annoying

7. ok so imagine we start some run, what happens?

    the eye needs to keep track of a few things.

    information about a job entails effectively the entire rainstorm enum + which job is running on which vm - as well as some ID mapping that is generated for each task. - probably nice to maintain a mapping of task IDs to their stage - and then like change that stage somehow - can we get a graph with random access to nodes cleanly? that would be a clean way to store things nicely bc u can just do (get neighbors) - and then insert and remove things in the graph. we could also store all node metadata in this graph itself. then each job is only a graph bc like we can just tack on relevant info where we need.


9. also specifically spawn the source job on the machine that made the request (this could just be the return value of this job?)

- there are unanswered questions around batching (optimization)    

## Miscellaneous 
- audit trail

    this is nonsense

    ashley; probably something we can care about at the end (or llm!!!!!!)

## Part 2 - Performance comparison
