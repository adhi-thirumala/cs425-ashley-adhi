# Membership service
- At each machine in the system
- In a daemon process
- list of node IDs (<IP, port, timestamp/version_number>)
    - timestamp/version_number != incarnation number
- full membership list
- updates on joins, voluntarily leaves, and crashes

# completeness
- machine failure reflected in at least one membership list in 3 seconds (wall-clock)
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

demos expect 7-10 VMS

"Your algorithm must use a small amount of bandwidth (defined as Bytes per second)"

# message drops
implement code to drop x% of imcoming application level messages *at the receiver*

# commands
- list_mem
- list_self join
    - print the membership list
- list_self
    - print this process's id
- join
    - send join request to introducer
        - if dead, give up? not an explicitly expected case
    - introducer adds new node to own membership list
    - introducer provides their membership list to the new node?
    - gossip procedes
- leave
    - how is this distinguished from failure from the perspective of the other nodes?  can it come back?
- display_suspects (of P_i)
    - print
- switch ({suspect, nosuspect}); seamlessly
    - slightly involved
    - how is this disseminated?
- display_protocol
    - print SUSPICION_ENABLED=bool :-)
- set_drop_rate
    - set some variable somewhere for dropping on the receiver side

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
- new node:
    - introducer gossips their existance
    - new node gossips their membership list (including themselves) to the nodes in their membership list seeded by the introducer
- membership list is a mutable vec of node ids

- membership service at each node operates as a loop
- once the gossip period has elapsed
    - iterate through each node in membership list
    - gossip your membership list
- otherwise, continually listen for gossip and update list as necesary