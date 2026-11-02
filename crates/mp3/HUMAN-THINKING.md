# distributed key-value store
due november 8th!!!!!!!!!!!!!!!!!!

- consisting hashing to map nodes and keys to points on a ring
- replicated on the first r successor nodes (r=5)
    - spec uses N as variable, that's stupid
- membership protocol from MP2 to maintain full membership list
- given key, route request to replica in O(1) time

## operations
PUT(key, value): if doesn't exist, insert.  otherwise, replace value

GET(key): if exists, return value.  otherwise, NOT_FOUND
    - we have to design NOT_FOUND?
    - if operation times out, return something distinct from NOT_FOUND

facts:
- values are opaque bytes
- support values up to 1 MiB
    - wow!!! mibibyte
- empty bytes are valid and must be distinguishable from NOT_FOUND
- all VMs can work as client and server
- "make your design as performant as possible"
- "allow for maximum concurrency of reads and writes"

failure:
- fail recover
    - must modify MP2 to spport this
- "make all data durable to disk before acknowledging" - two files - (<key>.value) (<key>.timestamp)
- mark down on failure detection
    - otherwise, up
- "the simplest way to deal with this for your MP2 without much change is to keep your suspicion timeout infinite and let the node be marked suspected on f_fail and have a node send refute messages upon restart after a crash"
- node is only deleted if it explicitly leaves
    - so do we have to support leaves now?
    - no:
        > In all three modes, however, your MP doesn't need to deal with nodes leaving (and fully exiting the membership list) and joining.  That is, after the initial cluster setup, the ring and each key's replicas remain fixed throughout the run.  **You only handle nodes crashing and restarting.**  Failed nodes retain their ring positions and are not replaced by other nodes.  Similarly, restarted nodes retain their ring IDs."

# configurations
- switching between strong and eventual clears all KV data and version metadata on every node
    - retain membership and ring IDs
- switching between eventual configurations: can choose to retain or clear


## strong: a linearizable key-value store
how is this implemented

- something something quorum
- "multi-writer atomic-register quorum protocol, such as the two-phase Attiya, Bar-Noy, and Dolev (ABD) algorithm"
- linearizability checkers
### the actual algorithm explained by adhi at 4:00 am 
stored as key, (value, (timestamp, id))
timestamp is just a number we can just do addition here. we just need something that has a well ordering
id is whatever the membership list gives us
#### write(k, v)
phase 1
 - for all alive nodes (since no point in dead) rpc call get(k) -> all pairs from everyone - if not present at node - rpc return None (option type!!!!, no reason to return ID since we know the ID since we must have made a call to them)
 - once initial node has received from majority total nodes (not alive) (figure out early return or can we make a bounded joinset/unordered future stream)
 - get the biggest timestamp seen.
 - in t', store biggest + 1
phase 2
 - for all alive nodes (since point in dead) - rpc call write(k, v, t')
    - in rpc -> if t' > existing t or if t is None, store (k, v, t') on disk
    - return ack regardless of above branch (implication is that on this machine, there is a k, v with a timestamp >= t' because if someone later has gotten here first, they override us)
- on home node - when majority of total node acks are received, return OK

#### read(k)
same phase 1 but select the biggest one (don't add)
run phase 2 with params of biggest k, v, t' that we have seen
if phase 2 says OK, return v from phase 1

#### various thoughts
abstract out phase 1 (get phase) and phase 2 (set phase) into functions where get phase just returns biggest timestamp seen and set returns a Result<E>

## eventual no read repair
- configurable R=2, W=2, r=5
- "replicas that miss writes while down may remain stale after restarting"

1. Send a put to all reachable replicas, 
2. acknowledge after W distinct qualifying durable acknowledgments, 
3. and continue asynchronous propagation after acknowledgment. 

1. A get returns the most recent version of the key among its R distinct qualifying responses; if R cannot be reached, it does not report success. As in Cassandra, use timestamps for versioning and use the latest timestamp wins policy for resolving conflicts when there is more than one version for a key.

## eventual with read repair
it makes sense in my mind

1. The response to the client is sent once the get operation has received R qualifying responses, 
2. but then the get must compare versions from all reachable replicas. This background comparison must discover the maximum version across these copies and repair stale or missing copies. 
3. You must log the returned version, all reachable replicas, received responses from the reachable replicas, and any subsequent repair 

do not implement:
- background synchronization - what is this
- hinted handoff

### comparing and contrasting the eventual consistency configurations for my pea brain
**on read**
- suppose there are 5 nodes with R=2 and some other magic.  we read from S1 and S2 and get a value v with time t.  since it meets R, we return v.
    - under eventual consistency without read repair, we do nothing more?
    - under eventual consistency with read repair, we continue waiting for all replicas until we have gotten responses or timeouts from all of them.  we take the newest response from them with value v' and t' where (v', t') is not necessarily equal to (v, t).  then, we write (v', t') to all replicas.

**on write**
- suppose there are 5 nodes with W=2, N=3 and some other magic.  we write to and get ACKs from S1, S2, and S3.  under both modes, we send the value written to the client and, in the background, continue asychronous acknowledgement.  somehow, after timeout or whatever, the client should print the list of nodes that ACK'd the write

# demo
for each command, print terminal level messages at the initiating client that show when the command has been completed

> Each replica that receives a get or put request must print messages to its terminal: when it received the request and when it responded to the request. The printed message format must be <local timestamp>: <received|responded><get|put> <key>.

create logs on each machine
- each time a key operation is processed
    - request receive
    - request complete

## put key localfilename
print { status, ID of the key in the ring, acknowledging nodes }

"also list the VMs to which the key was replicated"

## get key filename
write to a localfile

print { status, returned version }

if not found, return NOT_FOUND

## ls key
list all machine addresses (along with the VMs' IDs on the ring) where this key is currently stored

also print the ID of the key on the ring

how do we do this?

## getfromreplica VMaddress key localfilename
fetch only that replica's local value for the key and store it locally on localfilename

do not perform read repair or any other further actions

print { status, returned version }

return NOT_FOUND if not found

used to check eventual mode correctness

## list_mem_ids
"Augmsnt list_mem from MP2 to also print the ID on the ring that each node in the membership list maps to. You must sort this by nodeID"

## multiput(key, VM_i, ..., VM_j)
launches puts from given machines simultaneously to the same key

each vm can choose an arbitrary local file with random bytes as the value

what in the world is this for

## consistency_mode { strong, eventual-noRR, eventual-RR }
change the mode in all processes

# report
