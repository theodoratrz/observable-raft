# Known limitations

## A node that steps down keeps its old election timer

When a leader or candidate sees a higher term and steps down to follower,
it does not restart its election timer: the timer keeps running from when
it was last restarted (for a leader, when it won). So a node that steps
down can stand for election again almost at once. This matches a strict
reading of the Raft paper's Figure 2, which restarts a follower's timer
only on AppendEntries from the current leader or on granting a vote.
etcd raft and HashiCorp raft both start a fresh randomized timer on every
step-down (`becomeFollower` → `reset` in etcd; `runFollower` in HashiCorp).

It is not the cause of the election storms after a follower restart
(`docs/results.md`): those come from the restarted node raising the term
while its peers cannot resolve it. A fresh timer would make each gap in a
storm longer, not remove the storm. Behaviour is not changed; the timer
left at each step-down is logged ("Stepping down to follower",
`timer_remaining_ms`).
