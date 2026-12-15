# CSCI 351 project guidance

The students are implementing Paxos to understand why it works. Preserve that
learning goal across sessions.

- Leave Paxos implementation to the students. Scaffolding may include signatures,
  questions, and methods that raise NotImplementedError. Do not supply protocol
  logic in helpers, runners, tests, pseudocode, or generated solutions.
- Help with reasoning, reviewing student work, and identifying edge cases.
  Encourage students to explain their invariants and predict message traces.
- Python and mpi4py are the project stack. Generic MPI messaging, transport
  tests, and performance instrumentation are appropriate support work.
- Keep MPI calls outside paxos/protocol.py. Leave message semantics, role
  assignment, protocol state, and decisions to the students.
- Defer the replicated state machine and virtual pet until requested.
- After transport changes run the MPI smoke test described in README.md.
  Report separately what was verified about transport and about consensus.

The students also own Driver.propose, Driver.run, Driver.step, Driver.dispatch,
and distributed termination. Keep these as documented stubs until the team
implements them. Support work includes local queues and MPI request management.
