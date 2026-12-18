# OS-Project-Team-3
Dear Professor Yusupov, finally we present our work which we were doing for the last couple of weeks. That wasn't easy, but we've made it!

A small job runner: `client` submits shell commands, `server` queues them and picks the next
one with its scheduling policy, `worker` (on another machine) runs them and reports back.

**Team number:** 3  
**Team leader:** Elbek Yo'ldoshev

| Component | Owner | Files |
|---|---|---|
| Protocol and client | Hasanboy Allanazarov | `src/proto.h`, `src/proto.c`, `src/client.c` |
| Scheduler and policy | Elbek Yo'ldoshev | `src/server.c`, `src/policy.h`, `src/policy.c` |
| Worker and limits | Muydinjon Ashurov | `src/worker.c` |
| Durability and recovery | Jamila Amanbayeva | `src/jobs.h`, `src/jobs.c` (uses the given `src/journal.h`) |
| Operations and report | Beqiyos Axunova | `Makefile`, `README.md`, `.gitignore`, `report.pdf` |
| Testing and load | Jasurbek Abdirasulov | `tests/rows.sh`, `tests/policy_trace.sh` |
