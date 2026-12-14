/-
Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
SPDX-License-Identifier: MIT
-/
import Plans.Core

/- Executable operators for finite inputs. An already ordered list models a
stream in a specified order. An unordered consumer observes multiplicities.
Polymorphic arguments below are interpretations of typed child programs. -/
namespace Plans.Relations

variable {A B C K E S D : Type}

abbrev Truth := Option Bool

def equal [DecidableEq A] (x y : Option A) : Truth := do
  return decide ((← x) = (← y))

def anyTruth : List Truth → Truth
  | [] => some false
  | some true :: _ => some true
  | some false :: xs => anyTruth xs
  | none :: xs => if anyTruth xs = some true then some true else none

def keep (p : A → Truth) (xs : List A) : List A :=
  xs.filter fun x => p x == some true

-- The inner program sees the outer row. Ordinary joins are the independent case.
def applyRows (xs : List A) (inner : A → List B) : List (A × B) :=
  xs.flatMap fun x => (inner x).map (x, ·)

def leftApply (xs : List A) (inner : A → List B) : List (A × Option B) :=
  applyRows xs fun x =>
    match inner x with
    | [] => [none]
    | rows => rows.map some

def full (xs : List A) (ys : List B) (on : A → B → Truth) :
    List (Option A × Option B) :=
  let left := leftApply xs fun x => keep (on x) ys
  let right := ys.filter fun y => !(xs.any fun x => on x y == some true)
  left.map (fun (x,y) => (some x,y)) ++ right.map (none, some ·)

def scalar : List A → Except String (Option A)
  | [] => .ok none
  | [x] => .ok (some x)
  | _ :: _ :: _ => .error "21000"

-- The bound equality on grouping keys treats nulls as peers.
def groups [DecidableEq K] (key : A → K) (xs : List A) : List (K × List A) :=
  (xs.map key).eraseDups.map fun k => (k, xs.filter fun x => decide (key x = k))

-- Consume one matching occurrence at a time for INTERSECT ALL and EXCEPT ALL.
def partition [DecidableEq A] : List A → List A → List A × List A
  | [], _ => ([], [])
  | x :: xs, ys =>
    let (matched, rest) := partition xs (ys.erase x)
    if x ∈ ys then (x :: matched, rest) else (matched, x :: rest)

def window (xs : List A) (frame : Nat → List A → List A)
    (aggregate : List A → B) : List (A × B) :=
  xs.mapIdx fun i x => (x, aggregate (frame i xs))

-- The next step consumes only the preceding frontier. Exhaustion is observable.
inductive Progress (A : Type) where
  | complete (rows : List A)
  | pending (rows frontier : List A)
  deriving Repr, DecidableEq

def iterate (step : List A → List A) : Nat → List A → List A → Progress A
  | _, acc, [] => .complete acc
  | 0, acc, x :: xs => .pending acc (x :: xs)
  | n+1, acc, x :: xs =>
    let frontier := x :: xs
    iterate step n (acc ++ frontier) (step frontier)

-- Equality in every outer environment permits sharing a pure dependent input.
theorem independent (xs : List A) (ys : List B) (inner : A → List B)
    (h : ∀ x ∈ xs, inner x = ys) :
    applyRows xs inner = applyRows xs (fun _ => ys) := by
  unfold applyRows
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    simp only [List.forall_mem_cons] at h
    simp only [List.flatMap_cons, h.1, ih h.2]

-- A filter can move through a total projection with its input substituted.
theorem push (xs : List A) (f : A → B) (p : B → Truth) :
    keep p (xs.map f) = (keep (fun x => p (f x)) xs).map f := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    unfold keep at *
    simp only [List.map_cons, List.filter_cons]
    split <;> simp_all

-- The state after an error remains visible to the enclosing scope.
abbrev Action (S E A : Type) := S → Except E A × S

def bind (first : Action S E A) (next : A → Action S E B) : Action S E B :=
  fun s => match first s with
    | (.ok x, t) => next x t
    | (.error e, t) => (.error e, t)

theorem associate (a : Action S E A) (b : A → Action S E B) (c : B → Action S E C) :
    bind (bind a b) c = bind a (fun x => bind (b x) c) := by
  funext s
  cases h : a s with
  | mk result t => cases result <;> simp [bind, h]

-- S contains staged edits. D holds dependencies and non-transactional effects.
def atomic (body : Action (S × D) E A) : Action (S × D) E A :=
  fun initial => match body initial with
    | (.error e, (_, d)) => (.error e, (initial.1, d))
    | success => success

theorem restore (body : Action (S × D) E A) (s t : S) (d d' : D) (e : E)
    (h : body (s,d) = (.error e,(t,d'))) :
    atomic body (s,d) = (.error e,(s,d')) := by simp [atomic, h]

end Plans.Relations
