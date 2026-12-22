/-
Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
SPDX-License-Identifier: MIT
-/
import Std

/- A sort includes the scope in which an expression can be used. A port
can therefore bind names, change schema or require a different effect. -/
namespace Plans

structure Signature (Kind : Type) where
  Op : Kind → Type
  inputs : {s : Kind} → Op s → List Kind

variable {K : Type} {L P : Signature K} {s : K}

abbrev Ports (ks : List K) (F : K → Type) := (i : Fin ks.length) → F ks[i]

inductive Term (S : Signature K) : K → Type where
  | node {s : K} (op : S.Op s) (args : Ports (S.inputs op) (Term S)) : Term S s

abbrev Algebra (S : Signature K) (D : K → Type) :=
  {s : K} → (op : S.Op s) → Ports (S.inputs op) D → D s

variable {D : K → Type}

def fold (alg : Algebra L D) : {i : K} → Term L i → D i
  | _, .node op args => alg op fun i => fold alg (args i)

-- Each interpretation is forced by its operator meanings on typed children.
theorem unique (alg : Algebra L D) (f : {i : K} → Term L i → D i)
    (step : ∀ {j} (op : L.Op j) args,
      f (.node op args) = alg op (fun i => f (args i))) (q : Term L s) :
    f q = fold alg q := by
  induction q with
  | node op args ih =>
    rw [step, fold]
    exact congrArg (alg op) (funext ih)

-- A dialect translation preserves every finite program if its local
-- constructors commute with interpretation, including binder ports.
theorem lower {V : K → Type} (source : Algebra L D) (target : Algebra P V)
    (emit : Algebra L (Term P)) (observe : ∀ {i}, V i → D i)
    (localLaw : ∀ {j} (op : L.Op j) (ys : Ports (L.inputs op) (Term P)),
      observe (fold target (emit op ys)) =
        source op (fun i => observe (fold target (ys i)))) (q : Term L s) :
    observe (fold target (fold emit q)) = fold source q := by
  apply unique source (fun t => observe (fold target (fold emit t)))
  intro j op args
  exact localLaw op (fun i => fold emit (args i))

-- Represent all permitted observations, including failures and infinite runs.
-- An empty behavior cannot refine every query by vacuous implication.
structure Outcomes (O : Type) where
  permits : O → Prop
  possible : ∃ o, permits o

def Outcomes.exact {O : Type} (x : O) : Outcomes O :=
  ⟨fun y => y = x, x, rfl⟩

def refines {I O : Type} (p q : I → Outcomes O) : Prop :=
  ∀ i o, (p i).permits o → (q i).permits o

theorem deterministic {I O : Type} (p : I → Outcomes O) (q : I → O)
    (h : refines p (fun i => .exact (q i))) (i : I) (o : O) (run : (p i).permits o) :
    o = q i := h i o run

structure Model (L P : Signature K) where
  Input : K → Type
  Output : K → Type
  Need : K → Type
  logical : Algebra L (fun i => Input i → Outcomes (Output i))
  physical : Algebra P (fun i => Input i → Outcomes (Output i))
  provides : {i : K} → Term P i → Need i → Prop

variable (m : Model L P)

structure Candidate (q : Term L s) (need : m.Need s) where
  code : Term P s
  correct : refines (fold m.physical code) (fold m.logical q)
  delivers : m.provides code need

-- A constructor knows only its own ports. It may use different physical
-- operators, locations and orders as long as it discharges both obligations.
structure Build (op : L.Op s) (need : m.Need s) where
  needs : Ports (L.inputs op) m.Need
  emit : Ports (L.inputs op) (Term P) → Term P s
  sound : ∀ (xs : Ports (L.inputs op) (Term L)) (ys : Ports (L.inputs op) (Term P)),
    (∀ i, refines (fold m.physical (ys i)) (fold m.logical (xs i))) →
    (∀ i, m.provides (ys i) (needs i)) →
    refines (fold m.physical (emit ys)) (fold m.logical (.node op xs)) ∧
      m.provides (emit ys) need

variable {m}

def assemble {op : L.Op s} {need : m.Need s} (b : Build m op need)
    {xs : Ports (L.inputs op) (Term L)}
    (children : ∀ i, Candidate m (xs i) (b.needs i)) :
    Candidate m (.node op xs) need :=
  let h := b.sound xs (fun i => (children i).code)
    (fun i => (children i).correct) (fun i => (children i).delivers)
  ⟨_, h.1, h.2⟩

-- The premise is a coverage obligation for the admitted dialect.
def compile (cover : ∀ {i} (op : L.Op i) (need : m.Need i), Build m op need) :
    {i : K} → (q : Term L i) → (need : m.Need i) → Candidate m q need
  | _, .node op xs, need =>
    let b := cover op need
    assemble b (fun i => compile cover (xs i) (b.needs i))

-- Reuse requires a proof about meanings and a proof about delivery.
-- No hash, fingerprint or table set alone is a certificate.
def reuse {q r : Term L s} {a b : m.Need s} (c : Candidate m q a)
    (sem : refines (fold m.logical q) (fold m.logical r))
    (delivery : ∀ p : Term P s, m.provides p a → m.provides p b) :
    Candidate m r b :=
  ⟨c.code, fun i o h => sem i o (c.correct i o h), delivery c.code c.delivers⟩

section Search
variable {A : Type} (cost : A → Nat)

-- A nonempty incumbent makes any finite interruption a valid stopping point.
def choose (a : A) : List A → A
  | [] => a
  | x :: xs => choose (if cost x < cost a then x else a) xs

theorem minimum (a : A) (xs : List A) :
    cost (choose cost a xs) ≤ cost a ∧
      ∀ x ∈ xs, cost (choose cost a xs) ≤ cost x := by
  induction xs generalizing a with
  | nil => simp [choose]
  | cons x xs ih =>
    rw [choose]
    split
    · have h := ih x
      exact ⟨by omega, by simpa using h⟩
    · have h := ih a
      exact ⟨h.1, by simp only [List.forall_mem_cons]; exact ⟨by omega, h.2⟩⟩

theorem resume (a : A) (xs ys : List A) :
    choose cost a (xs ++ ys) = choose cost (choose cost a xs) ys := by
  induction xs generalizing a with
  | nil => rfl
  | cons _ _ ih => simp only [List.cons_append, choose, ih]

theorem more (a : A) (xs ys : List A) :
    cost (choose cost a (xs ++ ys)) ≤ cost (choose cost a xs) := by
  rw [resume]
  exact (minimum cost _ _).1

end Search

-- No search parameter appears in a constructor's correctness obligation.
theorem stop {q : Term L s} {need : m.Need s}
    (cost : Term P s → Nat) (seed : Candidate m q need)
    (xs : List (Candidate m q need)) (budget : Nat) :
    let best := choose (fun x => cost x.code) seed (xs.take budget)
    refines (fold m.physical best.code) (fold m.logical q) ∧
    m.provides best.code need ∧ cost best.code ≤ cost seed.code := by
  exact ⟨Candidate.correct _, Candidate.delivers _,
    (minimum (fun x => cost x.code) seed (xs.take budget)).1⟩

end Plans
