# MP4 - Distributed Stream Processing

## Part 1 - Rainstorm
> RainStorm is a stream-processing framework where users specify a sequence of transformations on input data to produce one or more streams of output data [. . . that] can run on an arbitrary number of machines

- stream: sequence of <key, value> tuples
- supports <= 3 processing stages
- reads an input file from the VM on which the "Source Stream" task runs, produces a source stream of <line number, line> tuples for the first stage to consume
- each state must have parallel tasks
    - each task must process >= 1 input streams from the previous stage and produce >= 1 streams for tasks in the next stage
    - output stream from final stage continuously to the console, and store to the DVKS; and eventually write out to a file at the end of the run (`final_stage_output`)
        - final stage must store output stream as 1MiB chunks, "which can then be read and reconstituted into a single output file for test validation.  Data streaming into a stage is partitioned among the tasks of the stage uniformly"

### Supported operations
- Transform: user-defined function on each tuple and send to the next stage
- Filter: filter out tuples that don't satisfy a condition, and send remaining to the next stage
- AggregateByKey: maintain a running aggregate statistic of all records seen so far and pass the aggregate to the next stage

### Behaviour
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

### Functionality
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