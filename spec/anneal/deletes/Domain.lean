module
prelude
public import Spec
import Init.RCases

/-! The merge scan and the contract of slice::partition_point. -/
namespace Proof
open Spec

variable {K C : Type} {o : Axis C} {f : Policy}

private def hit (o : Axis C) (p : C) (a : Span C) : Prop :=
  o.le a.lo p ∧ ¬ o.le a.hi p

private def covered (o : Axis C) (p : C) (xs : List (Span C)) : Prop :=
  ∃ a ∈ xs, hit o p a

private theorem cons {a : Span C} {xs : List (Span C)} {p : C} :
    covered o p (a :: xs) ↔ hit o p a ∨ covered o p xs := by
  simp [covered]

private theorem refl (o : Axis C) (p : C) : o.le p p :=
  (o.total p p).elim id id

private theorem flip {a b : C} (h : o.cmp a b = .greater) : o.le b a :=
  (o.total a b).resolve_left (fun bad => bad h)

private theorem strict {a b : C} (h : ¬ o.le a b) : o.cmp a b = .greater := by
  cases e : o.cmp a b with
  | greater => rfl
  | less | equal => exact False.elim (h (by unfold Axis.le; rw [e]; intro bad; cases bad))

/-- The four endpoint cases express inclusive and exclusive membership
without computing a successor byte string. -/
private theorem normalized (d : Keys K C o) (s : Span (Bound K)) (k : K) :
    hit o (d.before k) (normalize d s) ↔ matchesKey d s k := by
  rcases s with ⟨a,b⟩
  cases a <;> cases b <;>
    simp [hit, normalize, matchesKey, d.lower, d.upper, d.atKey, d.pastKey]

private theorem original (d : Keys K C o) (raw : List (Span (Bound K))) (xs : List (Span C))
    (hs : ∀ a, a ∈ xs ↔ o.cmp a.hi a.lo = .greater ∧ ∃ r ∈ raw, normalize d r = a)
    (k : K) : covered o (d.before k) xs ↔ ∃ r ∈ raw, matchesKey d r k := by
  constructor
  · rintro ⟨a, ha, hp⟩
    obtain ⟨_, r, hr, rfl⟩ := (hs a).mp ha
    exact ⟨r, hr, (normalized d r k).mp hp⟩
  · rintro ⟨r, hr, h⟩
    have h' := (normalized d r k).mpr h
    exact ⟨normalize d r, (hs _).mpr ⟨strict (fun le => h'.2 (o.trans _ _ _ le h'.1)),
      r, hr, rfl⟩, h'⟩

/-- Every point of the later span is already covered. -/
private theorem contained {a b : Span C} (lo : o.le a.lo b.lo) (hi : o.le b.hi a.hi)
    (p : C) : hit o p b → hit o p a :=
  fun h => ⟨o.trans _ _ _ lo h.1, fun e => h.2 (o.trans _ _ _ hi e)⟩

/-- No gap: the union runs from the earlier start to the later end. -/
private theorem extend {a b : Span C} (lo : o.le a.lo b.lo) (touch : o.le b.lo a.hi)
    (hi : o.le a.hi b.hi) (p : C) :
    hit o p ⟨a.lo, b.hi⟩ ↔ hit o p a ∨ hit o p b := by
  constructor
  · intro h
    cases e : o.cmp a.hi p with
    | greater => exact .inl ⟨h.1, fun le => le e⟩
    | less | equal =>
      have le : o.le a.hi p := by unfold Axis.le; rw [e]; intro bad; cases bad
      exact .inr ⟨o.trans _ _ _ touch le, h.2⟩
  · rintro (ha | hb)
    · exact ⟨ha.1, fun e => ha.2 (o.trans _ _ _ hi e)⟩
    · exact ⟨o.trans _ _ _ lo hb.1, hb.2⟩

private def follows (o : Axis C) (lo : C) (xs : List (Span C)) : Prop :=
  ∀ s ∈ xs, o.le lo s.lo ∧ o.le s.lo s.hi

private def separated (o : Axis C) (xs : List (Span C)) : Prop :=
  xs.Pairwise (fun a b => o.cmp b.lo a.hi = .greater)

/-- The pending span starts first. A gap emits it permanently. Otherwise
the two cases above replace both inputs by one span with the same start. -/
private theorem scan (hf : classifies f) (bs : List (Span C)) (a : Span C)
    (ha : o.le a.lo a.hi) (later : follows o a.lo bs)
    (sorted : bs.Pairwise (fun x y => o.le x.lo y.lo)) :
    follows o a.lo (sweep o f a bs) ∧ separated o (sweep o f a bs) ∧
    ∀ p, covered o p (sweep o f a bs) ↔ covered o p (a :: bs) := by
  induction bs generalizing a with
  | nil =>
    refine ⟨?_, List.pairwise_cons.mpr ⟨?_, .nil⟩, fun _ => Iff.rfl⟩
    · intro s hs
      have e : s = a := List.mem_singleton.mp hs
      subst s
      exact ⟨refl o _, ha⟩
    · intro s hs; cases hs
  | cons b bs ih =>
    obtain ⟨lo, hb⟩ := later b List.mem_cons_self
    obtain ⟨order, tail⟩ := List.pairwise_cons.mp sorted
    have rest : follows o a.lo bs := fun s h => later s (List.mem_cons_of_mem b h)
    obtain ⟨gap, keep, grow⟩ := hf (o.cmp b.lo a.hi) (o.cmp b.hi a.hi)
    rw [sweep]
    cases choice : f (o.cmp b.lo a.hi) (o.cmp b.hi a.hi) with
    | separate =>
      have apart := gap.mp choice
      obtain ⟨start, disjoint, same⟩ := ih b hb
        (fun s h => ⟨order s h, (rest s h).2⟩) tail
      refine ⟨?_, List.pairwise_cons.mpr ⟨?_, disjoint⟩, ?_⟩
      · intro s hs
        rcases List.mem_cons.mp hs with rfl | h
        · exact ⟨refl o _, ha⟩
        · exact ⟨o.trans _ _ _ lo (start s h).1, (start s h).2⟩
      · intro s hs
        exact strict (fun h => o.trans _ _ _ (start s hs).1 h apart)
      · intro p; rw [cons, same, ← cons]
    | contained =>
      obtain ⟨_, hi⟩ := keep.mp choice
      obtain ⟨start, disjoint, same⟩ := ih a ha rest tail
      refine ⟨start, disjoint, fun p => ?_⟩
      rw [same, cons, cons (xs := b :: bs), cons (a := b)]
      exact ⟨fun h => h.imp_right Or.inr,
        fun h => h.elim Or.inl (fun rest => rest.imp_left (contained lo hi p))⟩
    | extend =>
      obtain ⟨touch, beyond⟩ := grow.mp choice
      obtain ⟨start, disjoint, same⟩ := ih ⟨a.lo, b.hi⟩ (o.trans _ _ _ lo hb) rest tail
      refine ⟨start, disjoint, fun p => ?_⟩
      rw [same, cons, extend lo touch (flip beyond), cons (xs := b :: bs),
        cons (a := b), or_assoc]

/-- Ends increase, so the binary search predicate is partitioned. -/
private theorem orderedEnds (xs : List (Span C)) (sep : separated o xs)
    (proper : ∀ s ∈ xs, o.le s.lo s.hi) :
    xs.Pairwise (fun a b => o.le a.hi b.hi) := by
  induction xs with
  | nil => exact .nil
  | cons a xs ih =>
    obtain ⟨apart, tail⟩ := List.pairwise_cons.mp sep
    have more := fun s h => proper s (List.mem_cons_of_mem a h)
    exact List.pairwise_cons.mpr
      ⟨fun s h => o.trans _ _ _ (flip (apart s h)) (more s h), ih tail more⟩

/-- Entries to the left end too early. A hit after the first entry on the
right would contradict the strict gap following that entry. -/
private theorem search (p : C) (left right : List (Span C))
    (sep : separated o (left ++ right))
    (past : ∀ s ∈ left, o.le s.hi p)
    (future : ∀ s ∈ right, o.cmp s.hi p = .greater) :
    ahead o p right ↔ covered o p (left ++ right) := by
  constructor
  · cases right with
    | nil => intro h; cases h
    | cons a xs =>
      intro lo
      exact ⟨a, List.mem_append.mpr (.inr List.mem_cons_self), lo,
        fun hi => hi (future a List.mem_cons_self)⟩
  · rintro ⟨s, hs, lo, hi⟩
    rcases List.mem_append.mp hs with before | after
    · exact False.elim (hi (past s before))
    cases right with
    | nil => cases after
    | cons a xs =>
      rcases List.mem_cons.mp after with rfl | later
      · exact lo
      · have gap := (List.pairwise_cons.mp (List.pairwise_append.mp sep).2.1).1 s later
        exact False.elim (o.trans _ _ _ (flip gap) lo (future a List.mem_cons_self))

public theorem domain (f : Policy) (hf : classifies f) : indexCorrect f := by
  intro K C o d raw xs sorted order
  have valid : ∀ s ∈ xs, o.le s.lo s.hi := fun s hs => flip ((sorted s).mp hs).1
  have merged : separated o (union o f xs) ∧
      (∀ s ∈ union o f xs, o.le s.lo s.hi) ∧
      ∀ p, covered o p (union o f xs) ↔ covered o p xs := by
    cases xs with
    | nil => exact ⟨.nil, (fun _ h => nomatch h), fun _ => Iff.rfl⟩
    | cons a bs =>
      obtain ⟨start, tail⟩ := List.pairwise_cons.mp order
      obtain ⟨lower, sep, same⟩ := scan hf bs a (valid _ List.mem_cons_self)
        (fun s h => ⟨start s h, valid s (List.mem_cons_of_mem a h)⟩) tail
      exact ⟨sep, fun s h => (lower s h).2, same⟩
  obtain ⟨sep, proper, same⟩ := merged
  refine ⟨sep, orderedEnds _ sep proper, ?_⟩
  intro k left right split past future
  have cut : union o f xs = left ++ right := split
  rw [← original d raw xs sorted, ← same, cut]
  rw [cut] at sep
  exact search _ _ _ sep past future

end Proof
