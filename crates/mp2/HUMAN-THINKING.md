# Membership service
- At each machine in the system
- In a daemon process
- list of node IDs (<IP, port, timestamp/version_numver>)
    - timestamp/version_number != incarnation number
- full membership list
- updates on joins, voluntarily leaves, and crashes

# completeness
- machine failure reflected in at least one membership list in 3 seconds (wall-clock_
- reflected in all within 6 seconds
- <= 3 machines will fail
- minmum 15 seconds between failures

# implementation
implement two variants
1. gossip style heartbeating
2. gossip + suspicion
    1. requires incarnation implementation

do not use a leader

do not use ping-ack

# joining
use an introducer

when the introducer fails, no new members can join, but the rest should proceed as normal

# scalability
must scale to large machine

demos expect 7-10 BMS

"Your algorithm must use a small amount of bandwidth (defined as Bytes per second)"

# message drops
implement code to drop x% of imcoming application level messages *at the receiver*

# commands
- list_mem
- list_self
- join
- leave
- display_suspects (of P_i)
- switch ({suspect, nosuspect}); seamlesssly
- display_protocol
- set_drop_rate

# logging
create logs, include local time

logs will be grepped at demo time

minimum:
- each time a change is made to the local membership list
- each time a failure is detected or communicated
- each time a node suspects another node "at the VM terminal of the syspecting node"
- each time a message is dropped at the receiver

# abcdef
- fix VM1 as the introducer
- each node maintains their own membership list and heartbeats to another
- awareness of new nodes comes from