import Std

/-!
Reconciliation of a logical replication stream with a materialized inventory.

A commit number is the rank of an end LSN in one ordered publication. The
producer, SQL observer and the lossless ranking of the captured LSNs are trusted.
The checker replays before/after images, reconstructs the expected contents and
checks every observed sink cut, including redeliveries after a reconnect.
-/
namespace CDC

structure Row where
  tenant : Nat
  sku : Nat
  units : Nat
  deriving DecidableEq

structure Cell where
  id : Nat
  units : Nat
  deriving DecidableEq

def Row.key (r : Row) := r.tenant * 65536 + r.sku

def Row.pack (r : Row) : Cell := ⟨r.key, r.units⟩

theorem Row.pack_injective {x y : Row} (hx : x.sku < 65536) (hy : y.sku < 65536)
    (he : x.pack = y.pack) : x = y := by
  cases x
  cases y
  simp only [pack, key, Cell.mk.injEq, Row.mk.injEq] at *
  omega

structure Change where
  old : Option Row
  new : Option Row
  deriving DecidableEq

structure Commit where
  changes : List Change
  source : List Row
  deriving DecidableEq

structure Cut where
  cursor : Nat
  rows : List Cell
  deriving DecidableEq

structure Delivery where
  commit : Nat
  cut : Cut
  writes : Nat
  deriving DecidableEq

structure Session where
  start : Nat
  confirmed : Nat
  deliveries : List Delivery
  deriving DecidableEq

structure Trace where
  initial : List Row
  bootstrap : Cut
  commits : List Commit
  sessions : List Session
  deriving DecidableEq

/-! ## Source

Require a full old image, erase it before trying to reuse its key, and
reject duplicate primary keys even in the middle of a transaction. Only
the committed table must be in canonical SQL order.
-/
def insertFresh (s : List Row) (r : Row) : Option (List Row) :=
  if r.sku < 65536 ∧ r.key ∉ s.map Row.key then some (r :: s) else none

def applyChange (s : List Row) (c : Change) : Option (List Row) :=
  match c.old, c.new with
  | none, none => none
  | none, some r => insertFresh s r
  | some r, none => if r ∈ s then some (s.erase r) else none
  | some r, some n => if r ∈ s then insertFresh (s.erase r) n else none

inductive Applied : List Row → List Change → List Row → Prop
  | nil (s) : Applied s [] s
  | cons {s c mid cs fin} (first : applyChange s c = some mid) (rest : Applied mid cs fin) :
      Applied s (c :: cs) fin

def replay (s : List Row) : List Change → Option (List Row)
  | [] => some s
  | c :: cs => (applyChange s c).bind (fun mid => replay mid cs)

theorem replay_iff {s fin : List Row} {cs : List Change} :
    replay s cs = some fin ↔ Applied s cs fin := by
  constructor
  · induction cs generalizing s with
    | nil =>
      simp only [replay, Option.some.injEq]
      rintro rfl
      exact .nil _
    | cons c cs ih =>
      rw [replay]
      cases h : applyChange s c with
      | none => intro h'; contradiction
      | some mid => exact fun h' => .cons h (ih h')
  · intro h
    induction h with
    | nil => rfl
    | cons first _ ih => simp [replay, first, ih]

private theorem insert_unique {s fin : List Row} {r : Row}
    (h : insertFresh s r = some fin) (unique : (s.map Row.key).Nodup) :
    (fin.map Row.key).Nodup := by
  unfold insertFresh at h
  split at h
  · rename_i ok
    cases h
    exact List.nodup_cons.mpr ⟨ok.2, unique⟩
  · contradiction

theorem applyChange_unique {s fin : List Row} {c : Change}
    (h : applyChange s c = some fin) (unique : (s.map Row.key).Nodup) :
    (fin.map Row.key).Nodup := by
  have removed (x : Row) : ((s.erase x).map Row.key).Nodup :=
    (List.erase_sublist.map Row.key).nodup unique
  rcases c with ⟨_ | x, _ | y⟩ <;> simp only [applyChange] at h
  · contradiction
  · exact insert_unique h unique
  · split at h
    · cases h
      exact removed x
    · contradiction
  · split at h
    · exact insert_unique h (removed x)
    · contradiction

/-- Even a prefix *inside* a committed transaction has unique mapped keys.
    This property concerns source replay and assumes no access to uncommitted data. -/
theorem Applied.split {s fin : List Row} {cs p q : List Change}
    (h : Applied s cs fin) (unique : (s.map Row.key).Nodup) (part : cs = p ++ q) :
    ∃ mid, Applied s p mid ∧ (mid.map Row.key).Nodup ∧ Applied mid q fin := by
  subst cs
  induction p generalizing s with
  | nil => exact ⟨s, .nil s, unique, h⟩
  | cons c p ih =>
    cases h with
    | cons first rest =>
      obtain ⟨mid, left, ok, right⟩ := ih (applyChange_unique first unique) rest
      exact ⟨mid, .cons first left, ok, right⟩

def Table (s : List Row) :=
  s.Pairwise (fun x y => x.key < y.key) ∧ ∀ r ∈ s, r.sku < 65536

def tableOK (s : List Row) :=
  decide (s.Pairwise (fun x y => x.key < y.key)) && s.all (fun r => decide (r.sku < 65536))

theorem tableOK_iff {s : List Row} : tableOK s = true ↔ Table s := by
  simp [tableOK, Table]

def History (s : List Row) : List Commit → Prop
  | [] => Table s
  | c :: cs => Table s ∧ c.changes ≠ [] ∧
      (∃ out, Applied s c.changes out ∧ out.Perm c.source) ∧ History c.source cs

def auditSource (s : List Row) : List Commit → Bool
  | [] => tableOK s
  | c :: cs => tableOK s && !c.changes.isEmpty &&
      ((replay s c.changes).any (fun out => out.isPerm c.source)) && auditSource c.source cs

theorem auditSource_iff {s : List Row} {cs : List Commit} :
    auditSource s cs = true ↔ History s cs := by
  induction cs generalizing s with
  | nil => exact tableOK_iff
  | cons c cs ih =>
    simp only [auditSource, History, Bool.and_eq_true, tableOK_iff, ih, ← replay_iff]
    cases replay s c.changes <;> simp [List.isPerm_iff, and_assoc]

theorem History.tables {s : List Row} {cs : List Commit} (h : History s cs)
    {rows : List Row} (mem : rows ∈ s :: cs.map Commit.source) : Table rows := by
  induction cs generalizing s with
  | nil =>
    simp only [List.map_nil, List.mem_singleton] at mem
    exact mem.symm ▸ h
  | cons c cs ih =>
    rw [History] at h
    rcases List.mem_cons.mp mem with rfl | rest
    · exact h.1
    · exact ih h.2.2.2 rest

/-! ## Slot acknowledgements and delivery prefixes -/

def Schedule (total ack : Nat) : List Session → Prop
  | [] => ack = total
  | s :: ss =>
    s.start = ack ∧ s.deliveries ≠ [] ∧
    s.deliveries.map Delivery.commit = List.range' (ack + 1) s.deliveries.length ∧
    ack ≤ s.confirmed ∧ s.confirmed ≤ ack + s.deliveries.length ∧
    Schedule total s.confirmed ss

def auditSlots (total ack : Nat) : List Session → Bool
  | [] => ack == total
  | s :: ss =>
    s.start == ack && !s.deliveries.isEmpty &&
    s.deliveries.map Delivery.commit == List.range' (ack + 1) s.deliveries.length &&
    decide (ack ≤ s.confirmed) && decide (s.confirmed ≤ ack + s.deliveries.length) &&
    auditSlots total s.confirmed ss

theorem auditSlots_iff {total ack : Nat} {ss : List Session} :
    auditSlots total ack ss = true ↔ Schedule total ack ss := by
  induction ss generalizing ack with
  | nil => simp [auditSlots, Schedule]
  | cons s ss ih => simp [auditSlots, Schedule, ih, and_assoc]

def Trace.events (t : Trace) := t.sessions.flatMap Session.deliveries

def Trace.sourceAt (t : Trace) (n : Nat) : List Row :=
  ((t.initial :: t.commits.map Commit.source)[n]?).getD []

def Trace.expected (t : Trace) (n : Nat) : Cut := ⟨n, (t.sourceAt n).map Row.pack⟩

/-- A key move deletes the old key and upserts the new one. -/
def Change.cost (c : Change) : Nat :=
  match c.old, c.new with
  | some x, some y => if x.key = y.key then 1 else 2
  | _, _ => 1

/-- Row trigger count including one checkpoint update. -/
def Trace.cost (t : Trace) (n : Nat) : Nat :=
  1 + ((t.commits[n-1]?).map (fun c => (c.changes.map Change.cost).sum)).getD 0

def high (n : Nat) (ds : List Delivery) := ds.foldl (fun m d => max m d.commit) n

def observed (initial : Cut) (ds : List Delivery) : Cut := ds.foldl (fun _ d => d.cut) initial

def Matches (t : Trace) (n : Nat) (d : Delivery) :=
  0 < d.commit ∧ d.commit ≤ t.commits.length ∧ d.commit ≤ n + 1 ∧
  d.cut = t.expected (max n d.commit) ∧
  d.writes = (if d.commit ≤ n then 0 else t.cost d.commit)

/-- A condition on every split of the recording, independent of the recorded
    checkpoint. Compute the high-water mark from *delivered* commits only. -/
def Prefixes (t : Trace) (n : Nat) (ds : List Delivery) :=
  high n ds = t.commits.length ∧
  ∀ (p : List Delivery) d q, ds = p ++ d :: q → Matches t (high n p) d

structure Valid (t : Trace) : Prop where
  source : History t.initial t.commits
  initial : t.bootstrap = t.expected 0
  slots : Schedule t.commits.length 0 t.sessions
  cuts : Prefixes t 0 t.events

/-- A streaming implementation. On replay compare to the previous physical
    cut. A fresh delivery must advance by exactly one source transaction. -/
def checkStep (t : Trace) (prev : Cut) (d : Delivery) : Bool :=
  decide (0 < d.commit) && decide (d.commit ≤ t.commits.length) &&
  decide (d.commit ≤ prev.cursor + 1) &&
    if d.commit ≤ prev.cursor then d.cut == prev && d.writes == 0
    else d.cut == t.expected d.commit && d.writes == t.cost d.commit

def auditCuts (t : Trace) (prev : Cut) : List Delivery → Bool
  | [] => prev.cursor == t.commits.length
  | d :: ds => checkStep t prev d && auditCuts t d.cut ds

def check (t : Trace) : Bool :=
  auditSource t.initial t.commits && t.bootstrap == t.expected 0 &&
  auditSlots t.commits.length 0 t.sessions && auditCuts t t.bootstrap t.events

theorem checkStep_iff {t : Trace} {n : Nat} {d : Delivery} :
    checkStep t (t.expected n) d = true ↔ Matches t n d := by
  by_cases h : d.commit ≤ n
  · simp [checkStep, Matches, Trace.expected, h, Nat.max_eq_left h, and_assoc] <;> intros <;> exact decide_eq_true_iff
  · simp [checkStep, Matches, Trace.expected, h, Nat.max_eq_right (Nat.le_of_not_ge h), and_assoc] <;> intros <;> exact decide_eq_true_iff

theorem Prefixes.cons_iff {t : Trace} {n : Nat} {d : Delivery} {ds : List Delivery} :
    Prefixes t n (d :: ds) ↔ Matches t n d ∧ Prefixes t (max n d.commit) ds := by
  constructor
  · rintro ⟨last, splits⟩
    exact ⟨splits [] d ds rfl, last,
      fun p x q he => splits (d :: p) x q (congrArg (List.cons d) he)⟩
  · rintro ⟨first, last, splits⟩
    refine ⟨last, ?_⟩
    rintro (_ | ⟨y, p⟩) x q he
    · cases he
      exact first
    · obtain ⟨rfl, hq⟩ := List.cons.inj he
      exact splits p x q hq

theorem auditCuts_iff {t : Trace} {n : Nat} {ds : List Delivery} :
    auditCuts t (t.expected n) ds = true ↔ Prefixes t n ds := by
  induction ds generalizing n with
  | nil => simp [auditCuts, Trace.expected, Prefixes, high]
  | cons d ds ih =>
    rw [auditCuts, Bool.and_eq_true, checkStep_iff, Prefixes.cons_iff]
    exact and_congr_right fun h => by rw [h.2.2.2.1, ih]

theorem sound {t : Trace} (h : check t = true) : Valid t := by
  simp only [check, Bool.and_eq_true, beq_iff_eq, auditSource_iff, auditSlots_iff] at h
  obtain ⟨⟨⟨hs, hi⟩, ha⟩, hc⟩ := h
  rw [hi, auditCuts_iff] at hc
  exact ⟨hs, hi, ha, hc⟩

theorem complete {t : Trace} (h : Valid t) : check t = true := by
  simp only [check, Bool.and_eq_true, beq_iff_eq, auditSource_iff, auditSlots_iff, h.initial,
    auditCuts_iff]
  exact ⟨⟨⟨h.source, trivial⟩, h.slots⟩, h.cuts⟩

/-! ## Consequences for arbitrary prefixes, tenants and retries -/

private theorem Prefixes.observe {t : Trace} {n : Nat} {ds p q : List Delivery}
    (h : Prefixes t n ds) (part : ds = p ++ q) :
    observed (t.expected n) p = t.expected (high n p) := by
  induction p generalizing n ds with
  | nil => rfl
  | cons d p ih =>
    subst ds
    obtain ⟨hd, rest⟩ := Prefixes.cons_iff.mp h
    change observed d.cut p = t.expected (high (max n d.commit) p)
    rw [hd.2.2.2.1]
    exact ih rest rfl

theorem Valid.prefix {t : Trace} (h : Valid t) {p q : List Delivery}
    (part : t.events = p ++ q) :
    observed t.bootstrap p = t.expected (high 0 p) := by
  rw [h.initial]
  exact h.cuts.observe part

theorem Valid.duplicate {t : Trace} (h : Valid t) {p q : List Delivery} {d : Delivery}
    (part : t.events = p ++ d :: q) (stale : d.commit ≤ high 0 p) :
    d.cut = observed t.bootstrap p ∧ d.writes = 0 := by
  obtain ⟨_, _, _, cut, cost⟩ := h.cuts.2 p d q part
  rw [Nat.max_eq_left stale] at cut
  rw [ite_eq_left stale] at cost
  exact ⟨cut.trans (h.prefix part).symm, cost⟩

theorem Valid.table {t : Trace} (h : Valid t) (n : Nat) : Table (t.sourceAt n) := by
  unfold Trace.sourceAt
  cases he : (t.initial :: t.commits.map Commit.source)[n]? with
  | none => simp [Table]
  | some s => exact h.source.tables (List.mem_of_getElem? he)

/-- Recover the tenant, local SKU and value from any observed prefix. -/
theorem Valid.identify {t : Trace} (h : Valid t) {p q : List Delivery}
    (part : t.events = p ++ q) {r : Row} (bound : r.sku < 65536) :
    r.pack ∈ (observed t.bootstrap p).rows ↔ r ∈ t.sourceAt (high 0 p) := by
  rw [h.prefix part]
  change r.pack ∈ (t.sourceAt (high 0 p)).map Row.pack ↔ _
  rw [List.mem_map]
  constructor
  · rintro ⟨x, mem, he⟩
    exact Row.pack_injective ((h.table _).2 _ mem) bound he ▸ mem
  · intro mem
    exact ⟨r, mem, rfl⟩

theorem Valid.unique_keys {t : Trace} (h : Valid t) {p q : List Delivery}
    (part : t.events = p ++ q) :
    ((observed t.bootstrap p).rows.map Cell.id).Nodup := by
  rw [h.prefix part]
  simp only [Trace.expected, List.map_map, List.nodup_iff_pairwise_ne, List.pairwise_map]
  exact (h.table _).1.imp fun lt => Nat.ne_of_lt lt

def effects : List Delivery → List Nat
  | [] => []
  | d :: ds => if d.writes = 0 then effects ds else d.commit :: effects ds

private theorem Prefixes.effects_eq {t : Trace} {n : Nat} {ds : List Delivery}
    (h : Prefixes t n ds) (le : n ≤ t.commits.length) :
    effects ds = List.range' (n + 1) (t.commits.length - n) := by
  induction ds generalizing n with
  | nil =>
    have he : n = t.commits.length := h.1
    simp [effects, he]
  | cons d ds ih =>
    obtain ⟨⟨_, limit, next, _, cost⟩, rest⟩ := Prefixes.cons_iff.mp h
    by_cases stale : d.commit ≤ n
    · rw [Nat.max_eq_left stale] at rest
      rw [effects, cost, ite_eq_left stale, ite_eq_left rfl]
      exact ih rest le
    · have fresh : d.commit = n + 1 := by omega
      have pos : t.cost d.commit ≠ 0 := by unfold Trace.cost; omega
      rw [Nat.max_eq_right (Nat.le_of_not_ge stale)] at rest
      rw [effects, cost, ite_eq_right stale, ite_eq_right pos, ih rest limit]
      have length : t.commits.length - n = (t.commits.length - (n + 1)) + 1 := by omega
      rw [fresh, length, List.range'_succ]

/-- Project to the commits that actually wrote rows or a checkpoint. Each
    source commit appears exactly once in order, regardless of retries. -/
theorem Valid.once {t : Trace} (h : Valid t) :
    effects t.events = List.range' 1 t.commits.length := by
  simpa using h.cuts.effects_eq (Nat.zero_le _)

theorem Valid.finish {t : Trace} (h : Valid t) :
    observed t.bootstrap t.events = t.expected t.commits.length := by
  rw [h.prefix (p := t.events) (q := []) (by simp), h.cuts.1]

def Trace.cutAt (t : Trace) (i : Nat) := observed t.bootstrap (t.events.take i)
def Trace.rankAt (t : Trace) (i : Nat) := high 0 (t.events.take i)

theorem Valid.atIndex {t : Trace} (h : Valid t) (i : Nat) :
    t.cutAt i = t.expected (t.rankAt i) :=
  h.prefix (List.take_append_drop i t.events).symm

/-- Different restart plans agree as soon as their delivered prefixes
    cover the same source commits. -/
theorem Valid.compare {x y : Trace} (hx : Valid x) (hy : Valid y) {i j : Nat}
    (initial : x.initial = y.initial) (commits : x.commits = y.commits)
    (rank : x.rankAt i = y.rankAt j) : x.cutAt i = y.cutAt j := by
  rw [hx.atIndex, hy.atIndex, rank]
  simp only [Trace.expected, Trace.sourceAt, initial, commits]

/-! ## Counterexample localization

Prefix lengths count completed deliveries. Cut zero is the bulk copy.
These extra diagnostics are independently reduced in the replay certificate.
-/

def auditRanks (total n : Nat) : List Delivery → Bool
  | [] => n == total
  | d :: ds => decide (0 < d.commit ∧ d.commit ≤ total ∧ d.commit ≤ n + 1) &&
      auditRanks total (max n d.commit) ds

def Trace.badCuts (t : Trace) : List Nat :=
  (List.range (t.events.length + 1)).filter fun i =>
    t.cutAt i != t.expected (t.rankAt i)

def Trace.badWrites (t : Trace) : List Nat :=
  t.events.zipIdx.filterMap fun (d, i) =>
    let due := if d.commit ≤ t.rankAt i then 0 else t.cost d.commit
    if d.writes = due then none else some (i + 1)

def Cut.total (s : Cut) := (s.rows.map Cell.units).sum

end CDC
