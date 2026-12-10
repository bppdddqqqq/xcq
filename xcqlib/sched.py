"""Who goes next.

A pure function, deliberately: writer preference and the nesting rule are the
two parts of the queue most likely to be subtly wrong, and a scheduler that
needs a daemon, a clock and a temp directory to test is a scheduler whose
tests are mostly about the harness.

The rules, in order:

  1. A running or granted exclusive job stops everything.
  2. Nested jobs jump the queue.
  3. Writer preference: a waiting exclusive job stops NEW shared grants.
  4. FIFO within a class, by id.
  5. One derived-data tree admits one job.

Rule 2 is not a nicety, it is a deadlock fix, and it comes before rule 1
because the ancestor holding the lock may be the exclusive job itself. A
nested job already holds machine capacity through its ancestor, so granting
it consumes nothing new. Refusing it deadlocks: parent holds the machine
lock; child waits for a derived-data lock; an exclusive job waits; rule 3
refuses the child; the parent therefore never finishes; the exclusive job
waits forever.

That "already holds machine capacity" is a precondition this function
cannot check, not a fact it can derive: `held` must be true only while the
row's ancestor is still `granted` or `running`. This module has no database
to confirm that against; the daemon enforces it (`daemon._promise_is_good`).
A caller that sets `held` on an orphaned row (its ancestor gone terminal)
gets a grant with no lock behind it, because that row's inherited XCQ_HELD tells
the lock layer to skip taking the lock at all.
"""


def grants(waiting, running):
    taken_dd = set(job["dd"] for job in running if job.get("dd"))
    out = []

    def dd_is_free(job):
        return not job.get("dd") or job["dd"] not in taken_dd

    def take(job):
        out.append(job["id"])
        if job.get("dd"):
            taken_dd.add(job["dd"])

    # Rule 2 — nested jobs first, whatever else is running.
    plain = []
    for job in waiting:
        if not job.get("held"):
            plain.append(job)
        elif dd_is_free(job):
            take(job)

    # Rule 1.
    if any(job["mode"] == "exclusive" for job in running):
        return out

    # Rule 3, with rule 4 inside it.
    if any(job["mode"] == "exclusive" for job in plain):
        if running or out:
            # let the shared set drain first — "the shared set" includes
            # anything already running AND anything rule 2 granted earlier
            # in this same call, not just what was running on entry
            return out
        head = next(job for job in plain if job["mode"] == "exclusive")
        if dd_is_free(head):
            take(head)
        return out

    # Everything waiting is shared: grant it, subject to rule 5.
    for job in plain:
        if dd_is_free(job):
            take(job)
    return out
