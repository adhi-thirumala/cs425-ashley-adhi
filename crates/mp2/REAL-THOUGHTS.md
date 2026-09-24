# State-ish (imprecise terminology)
`t_gossip`
`t_fail`

`t_cleanup`: gossip only

`t_suspicion`: gossip+S

`current_list`: membership list, rename this variable, HashMap
- how to prevent race conditions on this?  adhi dinkDonk
    - doesn't matter. order of operations is irrelevant so as long as there aren't data races (not possible in safe rust), we're fine

# LOGGING
- Each time a change is made to the local membership list (leave, join, failure) (Node x has left/failed OR Node x has joined)
- Each time a failure is detected or communicated from one machine to another
    - What does this mean


# General node behavior
`current_list`: Membership list containing entries comprised of:
- ip
- port
- heartbeat 
- last_seen - to tell the last time we've heard a heartbeat
- timestamp (not version number)
- status?  to keep track of t_fail/t_cleanup, and also suspicion?
- (SUSPICION ONLY) incarnation number

minimum information transferred for gossip: <ip, port, heartbeat, last_seen>

minimum information transferred for gossip+S: <ip, port, incarnation number, status>

NodeID is { ip, port, timestamp }, must be maintained as per MP spec

Status is one of [ ALIVE, SUS, FAILED ] :-) (suspicious only for gossip+S) 

## Continuously
Listen for gossips from other nodes, handle when nodes timeout

### Non-suspicion variant
On reception: 
- Compare matching entries `r_entry` of `received_list` with `c_entry` of `mut current_list`
    - If `r_entry` not in `current_list`: Add to `current_list`, update version number/timestamp, put a timer for t_fail
    - If `r_entry` is in current list AND `r_entry` heartbeat > `c_entry`: update `c_entry` heartbeat and local time on entry (DISTINCT FROM VERSION AND INCARNATION NUMBER), put a timer for t_fail
    - If `r_entry` is in current list AND `r_entry` heartbeat leq `c_entry`: do nothing
    - If `c_entry` not in `received_list`: do nothing

Timers:
- If an entry's `t_fail` has elapsed: 
    - somehow mark it as in cleanup (reuse SUS status?)
    - set a timer for `t_cleanup`
- If an entry's `t_cleanup` has elapsed: 
    - It has truly failed -- remove from list

### Suspicion variant
On reception: 
- Compare matching entries `r_entry` of `received_list` with `c_entry` of `mut current_list`
    - If `r_entry` is FAILED: override `c_entry`, always
    - If `r_entry` is SUS AND `r_entry` is for self: refute by incrementing incarnation number and gossiping aliveness (on next gossip period?)
    - If `r_entry` is SUS and `r_entry` incarnation number = `c_entry` incarnation number: update `c_entry` as SUS, set timer for t_suspicion
    - If `r_entry` incarnation number > `c_entry` incarnation number: update `c_entry` with `r_entry`, set timer for t_fail
        - i think there's nuances i need to elaborate on here like for suspicion being resolved

Timers: 
- If an entry's `t_fail` has elapsed: 
    - mark as suspicious
    - set a timer for `t_suspicion`
- If an entry's `t_suspicion` has elapsed: 
    - It has truly failed -- remove from list

## Per gossip-period
Gossip!!!

### Non-suspicion variant
For each `node` in membership list:
- For each `entry` of { ip, port, heartbeat } from `current_list`
    - We need heartbeat to determine whether information is newer (to update with) or stale
    - We don't need timestamp because they are local clocks so what are they even worth
    - Accumulate all `entry`s into `entries`
- Send `entries`

### Suspicion variant
Define `entry` as { ip, port, incarnation number, status }

Send same as above

# Introducer specific node behavior
## Join
Is this not regular gossip, except that when a node first joins, it gossips to one specific person?  And the rest is completely normal behavior?  Like the introducer node doesn't even really need any special behavior?
    - i think this is very trivial. on join, u gossip a membership with just urself to the introducer. and then slowly things will happen as that propagates and someone gossips a list to you

1. Node contacts fixed introducer with join request
    1. Is this some special thing?  Or will it gossip a membership list of just itself?
    2. must there be some particular indicator of joins?
2. Introducer node receives message and adds new node to its membership list
3. (?) Introducer node gossips its membership list back to the new node
    1. I keep double checking the behavior on this and i'm still not sure
4. Introducer gossips its updated membership list to the other nodes in its membership list
5. Nodes follow normal behavior


## Does it have any other behaviors
TODO!

# Expected behaviors
all the commands, to cover bases

the crash stuff or whatever

# Misc
- we will treat leaves as failures--they will crash themselves or whatever
- running the program spawns the gossip service as a background and also a repl for running commands

# Open
- how to tell if `t_cleanup` and `t_fail` and `t_suspicion` (whatever) have passed without busy waiting
- on node failure/leave: remove from list, or mark status as failed?
    - remove: if a machine fails, how to properly increment version number on rejoin
    - mark status: dead entry that should not be gossiped
- in gossip+S: how do nodes come back alive after failing?  do they?
- how do you cancel a timer (do you need to?)

## Membership list operations
Merge in new list
    - iterate through each value in new one, if old list has the IP/port pair and has a bigger incarnation/hearbeat/timestamp, ignore it.
    - each entry has a 
