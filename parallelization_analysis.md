# Parallelization Analysis: Gas Town Multi-Agent Architecture

This document analyzes the implementation of parallel execution of coding agents in the Gas Town codebase, covering spawning, synchronization, communication, git worktree management, task assignment, merging strategies, cleanup mechanisms, and state management across execution levels.

---

## Table of Contents

1. [Parallel Execution of Coding Agents](#1-parallel-execution-of-coding-agents)
2. [Synchronized Data Locking](#2-synchronized-data-locking)
3. [Communication of Parallel Agents](#3-communication-of-parallel-agents)
4. [Agent Spawning and Cleaning](#4-agent-spawning-and-cleaning)
5. [Working with Git Worktrees](#5-working-with-git-worktrees)
6. [Task Assignment and Locking](#6-task-assignment-and-locking)
7. [Pushing, Pulling, and Conflict Resolution](#7-pushing-pulling-and-conflict-resolution)
8. [Merging Changes from Worktrees](#8-merging-changes-from-worktrees)
9. [Cleanup of Agents and Worktrees](#9-cleanup-of-agents-and-worktrees)
10. [State Management per Execution Level](#10-state-management-per-execution-level)

---

## 1. Parallel Execution of Coding Agents

### 1.1 Architecture Overview

Gas Town implements a **multi-level agent hierarchy** with different parallelization strategies at each level:

| Level | Agents | Parallelism Model | Max Concurrency |
|-------|--------|-------------------|-----------------|
| **Town** | Mayor, Deacon, Dogs | Singleton + Pool | 1 Mayor, 1 Deacon, configurable Dogs |
| **Rig** | Witness, Refinery | Singleton per rig | 1 each per rig |
| **Worker** | Polecats, Crew | Pool per rig | Configurable (default 50 name slots) |

### 1.2 Core Parallelization Mechanisms

#### Worker Pool Pattern (`internal/cmd/up.go:293-400`)

Agent startup uses a bounded worker pool pattern to prevent resource exhaustion:

```go
const maxConcurrentAgentStarts = 10  // Hard limit

// Worker pool implementation
tasks := make(chan agentTask, numTasks)
results := make(chan agentResultMsg, numTasks)

// Spawn N workers (limited by maxConcurrentAgentStarts)
for i := 0; i < min(numTasks, maxConcurrentAgentStarts); i++ {
    go func() {
        for task := range tasks {
            result := startAgent(task)
            results <- result
        }
    }()
}
```

#### Polecat Name Pool (`internal/polecat/namepool.go`)

The name pool manages **name slots**, not instances. Key characteristics:
- **Default pool size**: 50 themed names (configurable via `NamepoolConfig`)
- **Thread-safe**: Uses `sync.RWMutex` for concurrent access
- **Themes**: `mad-max`, `minerals`, `wasteland`
- **Overflow handling**: Names become `<rigname>-N` after pool exhaustion

```go
type NamePool struct {
    mu        sync.RWMutex
    available []string       // Available name slots
    inUse     map[string]bool // Currently allocated names
    theme     string
    maxSize   int
}
```

#### Parallel Status Gathering (`internal/cmd/status.go`)

Status discovery runs in parallel across all rigs:

```go
var wg sync.WaitGroup
var mu sync.Mutex
results := make([]rigStatus, len(rigs))

// Global agents (1 goroutine)
wg.Add(1)
go discoverGlobalAgents(&results, &mu, &wg)

// Per-rig agents (1 goroutine per rig)
for i, rig := range rigs {
    wg.Add(1)
    go discoverRigAgents(i, rig, &results, &mu, &wg)
}
wg.Wait()
```

### 1.3 Dog Worker Pool (`internal/dog/manager.go`)

Dogs are **reusable cross-rig workers** with a different lifecycle than polecats:

| Property | Polecats | Dogs |
|----------|----------|------|
| **Scope** | Single rig | All rigs |
| **Lifecycle** | Ephemeral (spawn → work → nuke) | Reusable (idle → work → idle) |
| **Worktrees** | One per polecat | One per rig per dog |
| **Purpose** | Issue implementation | Infrastructure tasks |

```go
type Dog struct {
    Name       string
    State      State             // idle or working
    Worktrees  map[string]string // Rig name → worktree path
    Work       string            // Current work assignment
}
```

---

## 2. Synchronized Data Locking

### 2.1 File-Based Locking

#### Worker Identity Locks (`internal/lock/lock.go`)

Prevents multiple agents from claiming the same worker identity:

```go
type LockInfo struct {
    PID         int       `json:"pid"`
    AcquiredAt  time.Time `json:"acquired_at"`
    SessionID   string    `json:"session_id,omitempty"`
    Hostname    string    `json:"hostname,omitempty"`
}
```

**Lock file location**: `<worker>/.runtime/agent.lock`

**Features**:
- PID-based ownership tracking
- Automatic stale lock detection (process dead check)
- Tmux session validation for determining true staleness
- Collision detection between locks and active sessions

#### Daemon Exclusive Lock (`internal/daemon/daemon.go:114-125`)

Uses `gofrs/flock` for cross-platform exclusive locking:

```go
lockFile := filepath.Join(townRoot, "daemon", "daemon.lock")
fileLock := flock.New(lockFile)
locked, err := fileLock.TryLock()  // Non-blocking
```

### 2.2 In-Memory Synchronization

#### Event Logging Mutex (`internal/events/events.go:77`)

Single mutex protecting concurrent event log writes:

```go
var mutex sync.Mutex  // Protects .events.jsonl writes

func LogEvent(event Event) error {
    mutex.Lock()
    defer mutex.Unlock()
    return appendToFile(eventsFile, event)
}
```

#### Registry RWMutex (`internal/connection/registry.go`)

Read-write lock for machine configuration registry:

```go
type MachineRegistry struct {
    mu      sync.RWMutex
    configs map[string]MachineConfig
}
```

### 2.3 Atomic File Operations (`internal/util/atomic.go`)

Write-to-temp-then-rename for crash-safe file updates:

```go
func AtomicWriteJSON(path string, data interface{}) error {
    tmpFile := path + ".tmp"
    // Write to temp file
    if err := writeJSON(tmpFile, data); err != nil {
        return err
    }
    // Atomic rename
    return os.Rename(tmpFile, path)
}
```

### 2.4 Merge Slot Serialization (`internal/beads/beads_merge_slot.go`)

Gate mechanism for serializing conflict resolution (prevents "Monkey Knife Fight"):

```go
type MergeSlotStatus struct {
    Holder   string   `json:"holder,omitempty"`
    Waiters  []string `json:"waiters,omitempty"`
    HeldAt   string   `json:"held_at,omitempty"`
}

// Acquires exclusive access to merge slot
func MergeSlotAcquire(beadsDir, holder string, addWaiter bool) error
func MergeSlotRelease(beadsDir, holder string) error
```

---

## 3. Communication of Parallel Agents

### 3.1 Mail System (Primary IPC)

**Files**: `internal/mail/mailbox.go`, `internal/mail/router.go`

The mail system is the primary inter-agent communication mechanism, backed by the beads database.

#### Addressable Targets

| Address Format | Description | Example |
|---------------|-------------|---------|
| `<rig>/<agent>` | Individual agent | `gastown/witness` |
| `mayor/` | Mayor agent | `mayor/` |
| `deacon/` | Deacon agent | `deacon/` |
| `@town` | All town agents | `@town` |
| `@rig/<name>` | All agents in rig | `@rig/gastown` |
| `@witnesses` | All witnesses | `@witnesses` |
| `queue:<name>` | Work queue (single-copy claiming) | `queue:work` |
| `announce:<name>` | Bulletin board | `announce:alerts` |
| `channel:<name>` | Pub/sub channel | `channel:merges` |

#### Message Labels

```go
type MessageLabels struct {
    From      string   // Sender address
    Thread    string   // Thread identifier for conversations
    ReplyTo   string   // Address for replies
    CC        []string // Carbon copy recipients
    Queue     string   // Queue name if queue message
    Channel   string   // Channel name if channel message
    ClaimedBy string   // Worker who claimed queue message
    ClaimedAt string   // Claim timestamp
}
```

### 3.2 Protocol Messages (`internal/protocol/messages.go`)

Standardized message types for agent coordination:

| Message | Direction | Purpose |
|---------|-----------|---------|
| `MERGE_READY` | Witness → Refinery | Branch verified and ready |
| `MERGED` | Refinery → Witness | Branch successfully merged |
| `MERGE_FAILED` | Refinery → Witness | Merge failed (tests, build, etc.) |
| `REWORK_REQUEST` | Refinery → Witness | Conflicts need resolution |
| `POLECAT_DONE` | Polecat → Witness | Work completed |
| `POLECAT_STARTED` | Deacon → pending | Spawn acknowledged |

### 3.3 Tmux Session Communication

Direct session messaging for real-time nudges:

```go
// internal/tmux/tmux.go
func (t *Tmux) NudgeSession(session, message string) error
func (t *Tmux) SendKeys(session, keys string) error
func (t *Tmux) CapturePane(session string) (string, error)
```

### 3.4 Beads-Native Channels (`internal/beads/beads_channel.go`)

Pub/sub messaging with subscriber fan-out:

```go
// Channel beads store subscriber lists
// Messages broadcast to all subscribers with retention policies
func ChannelPublish(beadsDir, channel, message string) error
func ChannelSubscribe(beadsDir, channel, subscriber string) error
```

---

## 4. Agent Spawning and Cleaning

### 4.1 Polecat Spawning (`internal/polecat/manager.go`)

#### Spawn Flow

1. **Name allocation** from pool (`namepool.go`)
2. **Worktree creation** from `origin/main`
3. **Branch creation** with format: `polecat/<worker>/<issue>@<timestamp>`
4. **Beads redirect setup** for shared database access
5. **Git author configuration** for identity tracking
6. **Tmux session creation** with themed colors
7. **Agent bead creation** in rig beads database

```go
func (m *Manager) Add(name, rig string, opts AddOptions) (*Polecat, error) {
    // 1. Fetch latest
    git.FetchBranch("origin", defaultBranch)

    // 2. Create worktree
    branchName := fmt.Sprintf("polecat/%s/%s@%d", name, issue, timestamp)
    git.WorktreeAddFromRef(worktreePath, branchName, "origin/"+defaultBranch)

    // 3. Setup beads redirect
    setupBeadsRedirect(worktreePath, rigBeadsPath)

    // 4. Configure git author
    git.SetConfig("user.name", authorName)
    git.SetConfig("user.email", authorEmail)
}
```

### 4.2 Dog Spawning (`internal/dog/manager.go`)

Dogs create worktrees into **each rig**:

```go
func (m *Manager) Add(name string) (*Dog, error) {
    dog := &Dog{
        Name:      name,
        Path:      filepath.Join(kennelPath, name),
        Worktrees: make(map[string]string),
    }

    // Create worktree for each rig
    for _, rig := range rigs {
        worktreePath := filepath.Join(dog.Path, rig.Name)
        branch := fmt.Sprintf("dog/%s-%s-%d", name, rig.Name, timestamp)
        git.WorktreeAddFromRef(worktreePath, branch, "origin/"+defaultBranch)
        dog.Worktrees[rig.Name] = worktreePath
    }
}
```

### 4.3 Batch Spawning (`internal/cmd/sling_batch.go`)

Dispatches multiple beads to multiple polecats:

```go
func runBatchSling(beadIDs []string, rig string) error {
    for _, beadID := range beadIDs {
        // 1. Verify bead exists
        // 2. Spawn fresh polecat
        polecat := SpawnPolecatForSling(rig)
        // 3. Create auto-convoy if needed
        // 4. Hook the bead to polecat
        // 5. Nudge polecat with start prompt
    }
    // Wake rig agents once at end
    WakeRigAgents(rig)
}
```

### 4.4 Agent Startup Orchestration (`internal/cmd/up.go`)

Parallel startup with prefetching:

```go
// Phase 1: Prefetch configs (4 goroutines)
go prefetchDaemon()
go prefetchDeacon()
go prefetchMayor()
go prefetchRigs()

// Phase 2: Start agents via worker pool
startRigAgentsWithPrefetch(rigs, prefetchedConfigs)

// Phase 3: Optional restore (crew, pinned polecats)
if restore {
    startCrewMembers()
    startPinnedPolecats()
}
```

---

## 5. Working with Git Worktrees

### 5.1 Core Worktree Operations (`internal/git/git.go`)

| Function | Purpose |
|----------|---------|
| `WorktreeAdd(path, branch)` | Create worktree with new branch from HEAD |
| `WorktreeAddFromRef(path, branch, startPoint)` | Create from specific ref (e.g., origin/main) |
| `WorktreeAddDetached(path, ref)` | Create with detached HEAD |
| `WorktreeAddExisting(path, branch)` | Create for existing branch |
| `WorktreeAddExistingForce(path, branch)` | Force create (for cross-rig use) |
| `WorktreeRemove(path, force)` | Remove worktree |
| `WorktreePrune()` | Remove stale worktree entries |
| `WorktreeList()` | List all worktrees with metadata |

### 5.2 Bare Repository Architecture

All worktrees share a single bare repository for efficient storage:

```
~/gt/<rig>/
├── .repo.git          # Bare repository (source of truth)
├── mayor/rig/         # Worktree: canonical clone
├── refinery/rig/      # Worktree: merge processing
└── polecats/<name>/   # Worktree: ephemeral workers
```

**Benefits**:
- O(1) fast worktree spawning
- Shared git object database (disk efficient)
- All branches visible to all worktrees

### 5.3 Sparse Checkout Configuration (`internal/git/git.go`)

Excludes Claude context files to prevent source repo instructions from overriding Gas Town:

```go
func ConfigureSparseCheckout(repoPath string) error {
    excludedFiles := []string{
        ".claude/",
        "CLAUDE.md",
        "CLAUDE.local.md",
        ".mcp.json",
    }
    // Write sparse-checkout file
    // Enable core.sparseCheckout
}
```

### 5.4 Beads Redirect for Worktrees (`internal/beads/beads_redirect.go`)

Enables shared beads database across worktrees:

```go
// Polecat worktree: .beads/redirect → ../../mayor/rig/.beads
func ResolveBeadsDir(startPath string) (string, error) {
    redirectFile := filepath.Join(startPath, ".beads", "redirect")
    if exists(redirectFile) {
        target := readFile(redirectFile)
        return ResolveBeadsDir(target)  // Follow chain
    }
    return startPath, nil
}
```

### 5.5 Worktree Paths

| Component | Path Format | Example |
|-----------|-------------|---------|
| Polecat | `polecats/<name>/<rig>/` | `polecats/furiosa/gastown/` |
| Dog | `deacon/dogs/<name>/<rig>/` | `deacon/dogs/alpha/gastown/` |
| Crew | `crew/<name>/` | `crew/max/` |
| Refinery | `refinery/rig/` | `refinery/rig/` |

---

## 6. Task Assignment and Locking

### 6.1 Assignment Model

Tasks use an **assignee field** model:
- Empty assignee = ready for assignment
- Non-empty assignee = claimed by worker
- Status field tracks lifecycle (open → in_progress → closed)

```go
// internal/beads/beads.go
type Issue struct {
    ID       string `json:"id"`
    Status   string `json:"status"`
    Assignee string `json:"assignee,omitempty"`  // Empty = unassigned
    Labels   Labels `json:"labels"`
}
```

### 6.2 Queue-Based Claiming (`internal/cmd/mail_queue.go`)

For work queues, messages are claimed via labels:

```go
func claimQueueMessage(msgID, actor string) error {
    // Add claim labels
    labels := map[string]string{
        "claimed-by": actor,
        "claimed-at": time.Now().Format(time.RFC3339),
    }
    return beads.UpdateLabels(msgID, labels)
}

func releaseQueueMessage(msgID string) error {
    // Remove claim labels
    return beads.RemoveLabels(msgID, []string{"claimed-by", "claimed-at"})
}
```

### 6.3 Merge Request Queue (`internal/refinery/engineer.go`)

MRs are claimed by setting the assignee field:

```go
func (e *Engineer) ListReadyMRs() ([]*MergeRequest, error) {
    // Ready = no blockers AND assignee empty
    return e.beads.ListByFilter(Filter{
        Type:     "merge-request",
        Status:   "open",
        Assignee: "",  // Unassigned only
    })
}

func (e *Engineer) ClaimMR(mrID, assignee string) error {
    return e.beads.Update(mrID, map[string]string{
        "assignee": assignee,
    })
}
```

### 6.4 Sling: Universal Dispatcher (`internal/cmd/sling.go`)

The `sling` command is the unified work dispatch interface:

```go
// Target resolution
func resolveSlingTarget(target string) (TargetType, string) {
    switch {
    case target == "crew":
        return TargetCrew, ""
    case target == "deacon/dogs":
        return TargetDog, ""
    case isRigName(target):
        return TargetRig, target  // Auto-spawn polecat
    default:
        return TargetPolecat, target
    }
}

// Dispatch flow
func runSling(beadID, target string) error {
    targetType, name := resolveSlingTarget(target)

    switch targetType {
    case TargetRig:
        polecat := SpawnPolecatForSling(name)
        return hookAndNudge(polecat, beadID)
    case TargetDog:
        return DispatchToDog(beadID)
    // ...
    }
}
```

### 6.5 Swarm Task Distribution (`internal/swarm/manager.go`)

For epic-based work, tasks are distributed from a ready front:

```go
func (s *Swarm) GetReadyTasks() ([]Task, error) {
    // Query: assignee empty AND no blockers
    return s.beads.Query("bd swarm status --ready")
}

func runSwarmDispatch() error {
    tasks := swarm.GetReadyTasks()
    if len(tasks) == 0 {
        return nil
    }
    // Spawn polecat for first ready task
    task := tasks[0]
    polecat := SpawnPolecatForSling(rig)
    return hookAndNudge(polecat, task.ID)
}
```

---

## 7. Pushing, Pulling, and Conflict Resolution

### 7.1 Git Operations (`internal/git/git.go`)

| Operation | Function | Notes |
|-----------|----------|-------|
| Push | `Push(remote, branch, force)` | Force flag for rebased branches |
| Pull | `Pull(remote, branch)` | Merge-based pull |
| Fetch | `Fetch(remote)`, `FetchBranch(remote, branch)` | Branch-specific fetch preferred |
| Merge | `MergeNoFF(branch, message)` | No-fast-forward for history |
| Check conflicts | `CheckConflicts(source, target)` | Test merge without commit |
| Get conflicts | `GetConflictingFiles()` | Uses `git diff --diff-filter=U` |
| Abort merge | `AbortMerge()` | Cleanup failed merge |

### 7.2 Conflict Detection

Two-phase conflict detection:

```go
// Phase 1: Test merge (non-destructive)
func CheckConflicts(source, target string) (bool, error) {
    // git merge --no-commit --no-ff <source>
    err := git.Run("merge", "--no-commit", "--no-ff", source)
    git.Run("merge", "--abort")  // Always cleanup
    return err != nil, nil
}

// Phase 2: Identify conflicting files
func GetConflictingFiles() ([]string, error) {
    // git diff --diff-filter=U --name-only
    output := git.Run("diff", "--diff-filter=U", "--name-only")
    return strings.Split(output, "\n"), nil
}
```

### 7.3 Conflict Handling Strategies (`internal/config/types.go`)

```go
const (
    OnConflictAssignBack = "assign_back"  // Return to polecat (default)
    OnConflictAutoRebase = "auto_rebase"  // Automatic rebase
)

type MergeQueueConfig struct {
    OnConflict string `json:"on_conflict"`  // "assign_back" or "auto_rebase"
    // ...
}
```

### 7.4 Merge Request Flow

1. **Polecat pushes branch** before creating MR
2. **MR bead created** with metadata (branch, target, source_issue)
3. **Refinery claims MR** (sets assignee)
4. **Test merge** for conflict detection
5. **Actual merge** with `--no-ff`
6. **Push to target** or **rework request** on failure

```go
// internal/cmd/done.go
func runDone() error {
    // 1. Check for uncommitted work
    // 2. Push branch to remote
    git.Push("origin", branch, false)

    // 3. Create MR bead
    mr := &MergeRequest{
        Branch:      branch,
        Target:      defaultBranch,
        SourceIssue: issueID,
        RetryCount:  0,
    }
    beads.Create(mr)
}
```

### 7.5 Failure Types (`internal/refinery/types.go`)

```go
type FailureType string

const (
    FailureConflict  FailureType = "conflict"   // Merge conflicts
    FailureTestsFail FailureType = "tests_fail" // Tests failed
    FailureBuildFail FailureType = "build_fail" // Build failed
    FailureFlakyTest FailureType = "flaky_test" // Potentially flaky
    FailurePushFail  FailureType = "push_fail"  // Push to remote failed
    FailureFetch     FailureType = "fetch"      // Fetch failed
    FailureCheckout  FailureType = "checkout"   // Checkout failed
)

// Maps to beads labels for tracking
func (f FailureType) Label() string {
    switch f {
    case FailureConflict:
        return "needs-rebase"
    case FailureTestsFail, FailureBuildFail:
        return "needs-fix"
    // ...
    }
}
```

---

## 8. Merging Changes from Worktrees

### 8.1 Programmatic Merging (Refinery)

The Refinery agent processes the merge queue programmatically:

**File**: `internal/refinery/engineer.go`

```go
func (e *Engineer) ProcessMR(mr *MergeRequest) (*ProcessResult, error) {
    // 1. Fetch source branch
    if err := e.git.FetchBranch("origin", mr.Branch); err != nil {
        return &ProcessResult{Failure: FailureFetch}, nil
    }

    // 2. Checkout target branch
    if err := e.git.Checkout(mr.Target); err != nil {
        return &ProcessResult{Failure: FailureCheckout}, nil
    }

    // 3. Check for conflicts (test merge)
    hasConflicts, err := e.git.CheckConflicts(mr.Branch, mr.Target)
    if hasConflicts {
        return &ProcessResult{HasConflicts: true}, nil
    }

    // 4. Perform actual merge
    msg := fmt.Sprintf("Merge %s into %s", mr.Branch, mr.Target)
    if err := e.git.MergeNoFF(mr.Branch, msg); err != nil {
        return &ProcessResult{Failure: FailureConflict}, nil
    }

    // 5. Run tests (if configured)
    if e.config.RunTests {
        if err := e.runTests(); err != nil {
            return &ProcessResult{Failure: FailureTestsFail}, nil
        }
    }

    // 6. Push to remote
    if err := e.git.Push("origin", mr.Target, false); err != nil {
        return &ProcessResult{Failure: FailurePushFail}, nil
    }

    return &ProcessResult{Success: true}, nil
}
```

### 8.2 AI-Based Conflict Resolution (Polecat Workflow)

When conflicts are detected, a **conflict resolution task** is created and assigned to a polecat:

**File**: `internal/formula/formulas/mol-polecat-conflict-resolve.formula.toml`

The 7-step workflow:

1. **Load task** and extract metadata
2. **Acquire merge slot** (serialization gate)
3. **Checkout conflicting branch**
4. **Rebase onto main** and resolve conflicts
5. **Run tests** to verify resolution
6. **Push resolved changes** directly to main (bypasses queue)
7. **Close beads** and release merge slot

```toml
[[steps]]
name = "Acquire merge slot"
prompt = """
Acquire the merge-slot gate to ensure exclusive conflict resolution:
gt gate acquire merge-slot --holder ${POLECAT_NAME}

This prevents multiple polecats from racing to resolve the same conflicts.
"""

[[steps]]
name = "Resolve conflicts"
prompt = """
Rebase the branch onto main and resolve any conflicts:
git rebase origin/main

For each conflict:
1. Open the conflicting file
2. Understand both changes
3. Resolve keeping both intent where possible
4. Mark resolved: git add <file>
5. Continue: git rebase --continue

If conflicts are unclear, escalate to Witness.
"""
```

### 8.3 Merge Slot Gate (`internal/beads/beads_merge_slot.go`)

Prevents "Monkey Knife Fight" - multiple polecats racing to push conflicts:

```go
// Acquire exclusive access
func MergeSlotAcquire(beadsDir, holder string, addWaiter bool) error {
    status := loadMergeSlotStatus(beadsDir)

    if status.Holder != "" && status.Holder != holder {
        if addWaiter {
            status.Waiters = append(status.Waiters, holder)
            saveMergeSlotStatus(beadsDir, status)
        }
        return ErrSlotHeld
    }

    status.Holder = holder
    status.HeldAt = time.Now().Format(time.RFC3339)
    return saveMergeSlotStatus(beadsDir, status)
}

// Release and notify next waiter
func MergeSlotRelease(beadsDir, holder string) error {
    status := loadMergeSlotStatus(beadsDir)

    if status.Holder != holder {
        return ErrNotHolder
    }

    if len(status.Waiters) > 0 {
        // Notify next waiter
        nextHolder := status.Waiters[0]
        status.Waiters = status.Waiters[1:]
        status.Holder = nextHolder
        notifyWaiter(nextHolder)
    } else {
        status.Holder = ""
    }

    return saveMergeSlotStatus(beadsDir, status)
}
```

### 8.4 Integration Branches (Epic Workflow)

For epic-based work, integration branches collect polecat changes before main:

```go
type MergeQueueConfig struct {
    IntegrationBranches       bool   `json:"integration_branches"`
    IntegrationBranchTemplate string `json:"integration_branch_template"`
    // Default: "integration/{epic}"
}
```

Flow:
1. Polecats merge to `integration/<epic>`
2. Epic completion triggers merge to `main`
3. Refinery handles integration → main merge

---

## 9. Cleanup of Agents and Worktrees

### 9.1 Polecat Cleanup (`internal/polecat/manager.go`)

#### Cleanup Status Check

```go
type CleanupStatus string

const (
    CleanupClean       CleanupStatus = "clean"         // Safe to remove
    CleanupUncommitted CleanupStatus = "has_uncommitted"
    CleanupStash       CleanupStatus = "has_stash"
    CleanupUnpushed    CleanupStatus = "has_unpushed"
    CleanupUnknown     CleanupStatus = "unknown"
)

func (s CleanupStatus) IsSafe() bool {
    return s == CleanupClean
}
```

#### Removal Flow

```go
func (m *Manager) Remove(name string, opts RemoveOptions) error {
    polecat := m.Get(name)

    // 1. Check cleanup status
    status := m.getCleanupStatus(polecat)
    if !status.IsSafe() && !opts.Nuclear {
        return fmt.Errorf("worktree not clean: %s", status)
    }

    // 2. Remove worktree
    if err := m.git.WorktreeRemove(polecat.ClonePath, opts.Force); err != nil {
        return err
    }

    // 3. Prune stale entries
    m.git.WorktreePrune()

    // 4. Release name to pool
    m.namePool.ReleaseName(name)

    // 5. Close agent bead
    m.beads.Close(polecat.AgentBeadID)
}
```

### 9.2 Orphan Process Handling (`internal/util/orphan.go`)

Detects and cleans Claude processes without controlling terminal:

```go
func FindOrphanedClaudeProcesses() ([]Process, error) {
    // Find processes where:
    // - Command contains "claude" or "node"
    // - TTY == "?" (no controlling terminal)
    // - PPID == 1 (orphaned to init)
    // - NOT in a valid Gas Town tmux session
}

func CleanupOrphanedClaudeProcesses() error {
    orphans := FindOrphanedClaudeProcesses()

    for _, proc := range orphans {
        state := loadOrphanState(proc.PID)

        if state.SIGKILLSent {
            continue  // Already tried SIGKILL
        }

        if state.SIGTERMSent && time.Since(state.SIGTERMAt) > graceperiod {
            // Escalate to SIGKILL
            syscall.Kill(proc.PID, syscall.SIGKILL)
            state.SIGKILLSent = true
        } else if !state.SIGTERMSent {
            // Try graceful termination
            syscall.Kill(proc.PID, syscall.SIGTERM)
            state.SIGTERMSent = true
            state.SIGTERMAt = time.Now()
        }

        saveOrphanState(proc.PID, state)
    }
}
```

### 9.3 Zombie Session Detection (`internal/doctor/zombie_check.go`)

Finds Gas Town tmux sessions with dead Claude processes:

```go
func ZombieCheck() ([]Issue, error) {
    sessions := tmux.ListSessions()

    var zombies []Issue
    for _, session := range sessions {
        if !isGasTownSession(session) {
            continue
        }

        if !tmux.IsClaudeRunning(session) {
            // Session exists but Claude process dead
            zombies = append(zombies, Issue{
                Session:  session,
                Problem:  "zombie",
                Severity: "warning",
            })
        }
    }
    return zombies, nil
}
```

### 9.4 Shutdown Orchestration (`internal/cmd/down.go`)

Cascading shutdown with phases:

```go
func runDown(opts DownOptions) error {
    // Phase 1: Stop polecats
    for _, polecat := range listPolecats() {
        stopPolecat(polecat, opts.Force)
    }

    // Phase 2: Stop bd processes
    beads.StopAllBdProcesses()

    // Phase 3: Stop refineries
    for _, rig := range rigs {
        stopRefinery(rig)
    }

    // Phase 4: Stop witnesses
    for _, rig := range rigs {
        stopWitness(rig)
    }

    // Phase 5: Stop town agents
    stopMayor()
    stopDeacon()

    // Phase 6: Stop daemon
    stopDaemon()

    // Phase 7: Verify shutdown
    if remaining := verifyShutdown(); len(remaining) > 0 {
        if opts.Force {
            forceKillRemaining(remaining)
        }
    }
}
```

### 9.5 Automatic Cleanup Formulas

**Session GC** (`internal/formula/formulas/mol-session-gc.formula.toml`):
- Cleans dead tmux sessions
- Removes orphaned processes
- Cleans stale wisps
- Runs `gt doctor --fix`

**Convoy Cleanup** (`internal/formula/formulas/mol-convoy-cleanup.formula.toml`):
- Verifies convoy completion
- Generates summary
- Archives to cold storage

---

## 10. State Management per Execution Level

### 10.1 State Hierarchy

```
Town Level (Orchestration)
├── Daemon State       ~/gt/.runtime/daemon/state.json
├── Mayor Bead         ~/gt/.beads/ (hq-mayor)
├── Deacon Bead        ~/gt/.beads/ (hq-deacon)
├── Dog State Files    ~/gt/deacon/dogs/<name>/.dog.json
├── Convoy State       ~/gt/.beads/ (hq-convoy-*)
├── Messaging Config   ~/gt/config/messaging.json
└── Escalation Config  ~/gt/settings/escalation.json

Rig Level (Per-Project)
├── Rig Config         ~/gt/<rig>/config.json
├── Rig Settings       ~/gt/<rig>/settings/config.json
├── Witness Bead       ~/gt/<rig>/.beads/ (<prefix>-<rig>-witness)
├── Refinery Bead      ~/gt/<rig>/.beads/ (<prefix>-<rig>-refinery)
├── Merge Queue State  ~/gt/<rig>/.beads/ (merge-request beads)
└── Merge Slot         ~/gt/<rig>/.beads/ (merge-slot gate)

Worker Level (Per-Agent)
├── Polecat Bead       ~/gt/<rig>/.beads/ (<prefix>-<rig>-polecat-<name>)
├── Polecat Lock       ~/gt/<rig>/polecats/<name>/.runtime/agent.lock
├── Crew State         ~/gt/<rig>/crew/<name>/state.json
├── Dog State          ~/gt/deacon/dogs/<name>/.dog.json
└── Keepalive          <workspace>/.runtime/keepalive.json
```

### 10.2 Town-Level State (Orchestration)

**Daemon State** (`internal/daemon/daemon.go`):
```go
type State struct {
    Running   bool      `json:"running"`
    PID       int       `json:"pid"`
    StartedAt time.Time `json:"started_at"`
}
```

**Town Config** (`internal/config/types.go`):
```go
type TownConfig struct {
    Type       string    `json:"type"`       // "town"
    Version    int       `json:"version"`
    Name       string    `json:"name"`       // Town identifier
    Owner      string    `json:"owner"`      // Owner email
    CreatedAt  time.Time `json:"created_at"`
}
```

**Global State** (`internal/state/state.go`):
```go
// XDG-compliant: ~/.local/state/gastown/state.json
type GlobalState struct {
    MachineID        string    `json:"machine_id"`
    InstalledAt      time.Time `json:"installed_at"`
    UpdatedAt        time.Time `json:"updated_at"`
    ShellIntegration []string  `json:"shell_integration"`
    LastDoctorRun    time.Time `json:"last_doctor_run"`
}
```

### 10.3 Rig-Level State (Per-Project)

**Rig Settings** (`internal/config/types.go`):
```go
type RigSettings struct {
    Type       string            `json:"type"`
    Version    int               `json:"version"`
    MergeQueue *MergeQueueConfig `json:"merge_queue"`
    Theme      *ThemeConfig      `json:"theme"`
    Namepool   *NamepoolConfig   `json:"namepool"`
    Crew       *CrewConfig       `json:"crew"`
    Agent      string            `json:"agent"`
    RoleAgents map[string]string `json:"role_agents"`
}
```

**Agent Beads** (stored in rig's `.beads/`):
- Witness: `<prefix>-<rig>-witness`
- Refinery: `<prefix>-<rig>-refinery`
- Polecats: `<prefix>-<rig>-polecat-<name>`

### 10.4 Worker-Level State (Per-Agent)

**Polecat State** (`internal/polecat/types.go`):
```go
type Polecat struct {
    Name      string    `json:"name"`
    Rig       string    `json:"rig"`
    State     State     `json:"state"`      // working, done, stuck
    ClonePath string    `json:"clone_path"`
    Branch    string    `json:"branch"`
    Issue     string    `json:"issue"`
    CreatedAt time.Time `json:"created_at"`
    UpdatedAt time.Time `json:"updated_at"`
}
```

**Dog State** (`internal/dog/types.go`):
```go
type DogState struct {
    Name       string            `json:"name"`
    State      State             `json:"state"`      // idle, working
    LastActive time.Time         `json:"last_active"`
    Work       string            `json:"work"`       // Current assignment
    Worktrees  map[string]string `json:"worktrees"`  // Rig → path
    CreatedAt  time.Time         `json:"created_at"`
    UpdatedAt  time.Time         `json:"updated_at"`
}
```

### 10.5 Transient State (Runtime Only)

**Keepalive** (`internal/keepalive/keepalive.go`):
```go
// Per-workspace activity marker
type Keepalive struct {
    LastCommand string    `json:"last_command"`
    Timestamp   time.Time `json:"timestamp"`
}
```

**Lock Info** (`internal/lock/lock.go`):
```go
type LockInfo struct {
    PID        int       `json:"pid"`
    AcquiredAt time.Time `json:"acquired_at"`
    SessionID  string    `json:"session_id"`
    Hostname   string    `json:"hostname"`
}
```

### 10.6 State Access Patterns

| State Type | Read Pattern | Write Pattern | Concurrency |
|------------|--------------|---------------|-------------|
| Daemon | File read | Atomic write | Single writer |
| Agent beads | Beads query | Beads update | Optimistic |
| Worker locks | File check | Exclusive lock | Mutex via file |
| Keepalive | File read | Best-effort write | Last-writer-wins |
| Merge slot | Gate read | Gate acquire/release | Serialized |

### 10.7 State Isolation Principles

1. **Town state** is managed by Mayor/Deacon/Daemon only
2. **Rig state** is managed by Witness/Refinery per-rig
3. **Worker state** is owned by the individual worker
4. **Beads** provide the coordination layer between levels
5. **Mail** provides asynchronous communication across levels
6. **No shared mutable state** between parallel workers (each polecat has own worktree)

---

## Summary

Gas Town implements a sophisticated multi-agent parallel execution system with these key characteristics:

1. **Bounded parallelism** - Worker pools with hard limits prevent resource exhaustion
2. **File-based coordination** - Locks, atomic writes, and state files for process coordination
3. **Message-based communication** - Beads-backed mail system for loose coupling
4. **Worktree isolation** - Each worker gets independent worktree from shared bare repo
5. **Serialized conflict resolution** - Merge slot gate prevents racing
6. **Hierarchical state** - Clear separation between town/rig/worker state
7. **Recovery-focused daemon** - Background safety net for dead sessions and orphaned work
8. **Self-cleaning workers** - Polecats are ephemeral, spawn fresh, nuke on completion
