module
prelude
public import Trusted.MirSemantics
public import Init.Data.List.Pairwise

/-! The decision at one boundary of a start-ordered union. -/

@[expose] public section
namespace Spec
open Trusted.MirAst Trusted.MirSemantics

inductive Action where
  | separate
  | contained
  | extend

def tag : Action → Nat
  | .separate => 0
  | .contained => 1
  | .extend => 2

abbrev Policy := OrderingVal → OrderingVal → Action

/-- A strict gap requires a new span. Otherwise only a farther end
can change the union. Equal boundaries leave no gap. -/
def classifies (f : Policy) : Prop :=
  ∀ a b,
    (f a b = .separate ↔ a = .greater) ∧
    (f a b = .contained ↔ a ≠ .greater ∧ b ≠ .greater) ∧
    (f a b = .extend ↔ a ≠ .greater ∧ b = .greater)

def covers (body : Body) : Prop :=
  ∀ a b : OrderingVal, ValidEntryArgsV2 body {args := [.ordering a, .ordering b]}

def correct (p : Program) (ty : EnumTy) (f : Policy) (q : Query) : Prop :=
  ∃ a b : OrderingVal, q.args = [.ordering a, .ordering b] ∧
    let entry := entryProgForBody p 0
    let ret := TerminalOut.returned ⟨.enumVal ty (tag (f a b)), q.callerMem⟩
    SatisfiesPostV2 entry q (fun out => out = ret) ∧
      (¬ DivergesV2 entry q) ∧ BehaviorV2 entry q ret

def implements (p : Program) (f : Policy) : Prop :=
  ∃ body ty, p.bodies = [body] ∧ body.locals.head? = some (.enum ty) ∧
    covers body ∧ ∀ q, ValidEntryArgsV2 body q → correct p ty f q

/-- A total order on cut positions. The union only observes its comparisons. -/
structure Axis (C : Type) where
  cmp : C → C → OrderingVal
  total : ∀ x y, cmp x y ≠ .greater ∨ cmp y x ≠ .greater
  trans : ∀ x y z, cmp x y ≠ .greater → cmp y z ≠ .greater → cmp x z ≠ .greater

def Axis.le {C : Type} (o : Axis C) (x y : C) : Prop := o.cmp x y ≠ .greater

/-- The ordering obligations of the byte-key adapter. An after-cut is
past the key itself, yet precedes every proper extension. -/
structure Keys (K C : Type) (o : Axis C) where
  le : K → K → Prop
  first : C
  last : C
  before : K → C
  after : K → C
  lower : ∀ k, o.le first (before k)
  upper : ∀ k, ¬o.le last (before k)
  atKey : ∀ x y, o.le (before x) (before y) ↔ le x y
  pastKey : ∀ x y, o.le (after x) (before y) ↔ ¬le y x

inductive Bound (K : Type) where
  | unbounded
  | included (key : K)
  | excluded (key : K)

structure Span (C : Type) where
  lo : C
  hi : C

variable {K C : Type}

/-- Membership by the original lower and upper bounds, without an index. -/
def matchesKey {o : Axis C} (d : Keys K C o) (s : Span (Bound K)) (x : K) : Prop :=
  (match s.lo with
   | .unbounded => True
   | .included a => d.le a x
   | .excluded a => ¬d.le x a) ∧
  (match s.hi with
   | .unbounded => True
   | .included b => d.le x b
   | .excluded b => ¬d.le b x)

def normalize {o : Axis C} (d : Keys K C o) (s : Span (Bound K)) : Span C :=
  ⟨match s.lo with
    | .unbounded => d.first
    | .included a => d.before a
    | .excluded a => d.after a,
   match s.hi with
    | .unbounded => d.last
    | .included b => d.after b
    | .excluded b => d.before b⟩

/-- The retained span is the only possible neighbor of the next sorted span. -/
def sweep (o : Axis C) (f : Policy) (a : Span C) : List (Span C) → List (Span C)
  | [] => [a]
  | b :: bs =>
    match f (o.cmp b.lo a.hi) (o.cmp b.hi a.hi) with
    | .separate => a :: sweep o f b bs
    | .contained => sweep o f a bs
    | .extend => sweep o f ⟨a.lo, b.hi⟩ bs

def union (o : Axis C) (f : Policy) : List (Span C) → List (Span C)
  | [] => []
  | a :: rest => sweep o f a rest

def ahead (o : Axis C) (p : C) : List (Span C) → Prop
  | [] => False
  | a :: _ => o.le a.lo p

/-- Any result of sorting the nonempty spans is admissible, in any
tie order. A valid partition separates ends at or before the probe from
later ends. Only the first span on the right is inspected. -/
def indexCorrect (f : Policy) : Prop :=
  ∀ (K C : Type) (o : Axis C) (d : Keys K C o)
    (raw : List (Span (Bound K))) (sorted : List (Span C)),
    (∀ s, s ∈ sorted ↔ o.cmp s.hi s.lo = .greater ∧ ∃ r ∈ raw, normalize d r = s) →
    sorted.Pairwise (fun a b => o.le a.lo b.lo) →
    let spans := union o f sorted
    spans.Pairwise (fun a b => o.cmp b.lo a.hi = .greater) ∧
    spans.Pairwise (fun a b => o.le a.hi b.hi) ∧
    ∀ (k : K) (left right : List (Span C)), spans = left ++ right →
      (∀ s ∈ left, o.le s.hi (d.before k)) →
      (∀ s ∈ right, o.cmp s.hi (d.before k) = .greater) →
      (ahead o (d.before k) right ↔ ∃ r ∈ raw, matchesKey d r k)

def specs : SpecsV2 :=
  { safety := fun _ _ => True
    property := fun p => ∃ f, implements p f ∧ classifies f ∧ indexCorrect f }

end Spec
end
