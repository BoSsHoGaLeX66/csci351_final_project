# CSCI 351 · Paxos with Python and MPI

Our first goal is to implement consensus on one value and explain why it
works. The MPI transport runs today. The Paxos class is a scaffold for the
team. Performance experiments come later, followed by a possible replicated
virtual pet.

## Run the transport check

Use Python 3.10 or newer and an MPI installation such as MPICH or Open MPI.
Use the launcher from the same MPI installation as mpi4py. From the repository
root, run

```sh
python3 -m pip install -r requirements.txt
mpiexec -n 3 python3 -m tests.mpi_smoke
```

Expect `MPI transport passed on 3 ranks.` Each process sends a Python object
to its right-hand neighbor and sends a reply in the opposite direction.
The check covers payloads, sender identity, and tags. It exercises no Paxos code.

## Where code belongs

| File | Responsibility |
| --- | --- |
| [paxos/transport.py](paxos/transport.py) | Send and receive Python objects and expose MPI metadata. |
| [paxos/protocol.py](paxos/protocol.py) | Student-owned Paxos state and decisions for one participant. |
| [tests/mpi_smoke.py](tests/mpi_smoke.py) | Runnable example of the messaging helpers. |

The proposed starting point is one local Paxos object per MPI rank.
A rank identifies a process. The team decides which roles each process plays.
The class accepts a local proposal or an incoming message and returns a list
of outgoing `(destination, payload)` pairs. An empty list means no sends.
The payload format and how to expose a learned value are open design questions.

This interface lets you test the same participant with a hand-written sequence
of inputs or with a future MPI driver. In a test, you control the delivery order
and can inspect the outgoing messages after each event.

## Messaging

- `isend(destination, payload, tag=0)` starts a send. Keep the returned request
  until completion. When peers send to each other, give them a chance to
  receive before calling `request.wait()`. Waiting immediately on every send
  can deadlock. Completion alone does not tell you the peer processed the message.
- `receive()` blocks until a message arrives and returns an object with
  `source`, `tag`, and `payload`. Use `receive(source=2, tag=7)` to wait for
  a specific sender and tag. Both helpers accept an optional `comm=` argument.

## First design discussion

Sketch a three-process trace on paper. What information does each participant
know locally? Which events could arrive in a different order? What must remain
true if two participants propose different values? Use your answers to design
the message types and write the first protocol tests.

For later profiling, keep timing in the driver and count messages at the
transport boundary. Define the start and end of a decision before comparing
latency and message counts across process counts. Record the MPI version and
whether ranks share a host so the measurements are reproducible.
