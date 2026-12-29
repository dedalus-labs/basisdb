/-
Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
SPDX-License-Identifier: MIT
-/
import Plans.Core

/- A partial index at a fixed snapshot. Rows can have any type, including
nullable values. The predicates here are pure, total WHERE decisions. -/
namespace Plans.Access

variable {Row Site : Type}

structure Snapshot (guard : Row → Bool) (Site : Type) where
  rows : List Row
  entries : Site → List Row
  fresh : ∀ site, entries site = rows.filter guard

inductive Query (Row : Type) where
  | read
  | keep (test : Row → Bool)

inductive Access (Row Site : Type) where
  | scan (site : Site)
  | seek (site : Site) (test : Row → Bool)
  | keep (test : Row → Bool)

def source (Row : Type) : Signature Unit where
  Op := fun _ => Query Row
  inputs := fun op => match op with
    | .read => []
    | .keep _ => [()]

def target (Row Site : Type) : Signature Unit where
  Op := fun _ => Access Row Site
  inputs := fun op => match op with
    | .keep _ => [()]
    | _ => []

def keep (p : Row → Bool) (xs : Outcomes (List Row)) : Outcomes (List Row) where
  permits ys := ∃ rows, xs.permits rows ∧ rows.filter p = ys
  possible := by
    obtain ⟨rows,h⟩ := xs.possible
    exact ⟨_,rows,h,rfl⟩

def location : Algebra (target Row Site) (fun _ => Site) := fun op =>
  match (op : Access Row Site) with
  | .scan s | .seek s _ => fun _ => s
  | .keep _ => fun a => a ⟨0, by simp [target]⟩

def model (guard : Row → Bool) (Site : Type) : Model (source Row) (target Row Site) where
  Input := fun _ => Snapshot guard Site
  Output := fun _ => List Row
  Need := fun _ => Site
  provides p site := fold location p = site
  logical := fun op => match (op : Query Row) with
    | .read => fun _ db => .exact db.rows
    | .keep f => fun a db => keep f (a ⟨0, by simp [source]⟩ db)
  physical := fun op => match (op : Access Row Site) with
    | .scan _ => fun _ db => .exact db.rows
    | .seek site f => fun _ db => .exact ((db.entries site).filter f)
    | .keep f => fun a db => keep f (a ⟨0, by simp [target]⟩ db)

variable (guard : Row → Bool)

def cover {i : Unit} (op : (source Row).Op i) (site : Site) :
    Build (model guard Site) op site := by
  cases i
  change Query Row at op
  cases op with
  | read =>
    exact ⟨(fun i => Fin.elim0 i), (fun _ => .node (Access.scan site) (fun i => Fin.elim0 i)),
      fun _ _ _ _ => ⟨fun _ _ h => h, rfl⟩⟩
  | keep f =>
    refine ⟨(fun _ => site), (fun a => .node (Access.keep f) a), ?_⟩
    intro xs ys agree placed
    refine ⟨?_, placed ⟨0, by simp [source]⟩⟩
    intro db out h
    obtain ⟨rows,ok,eq⟩ := h
    exact ⟨rows, agree ⟨0, by simp [source]⟩ db rows ok, eq⟩

def filterRead (f : Row → Bool) : Term (source Row) () :=
  .node (Query.keep f) (fun _ => .node Query.read (fun i => Fin.elim0 i))

theorem residual (f : Row → Bool) (covers : ∀ r, f r = true → guard r = true)
    (rows : List Row) : (rows.filter guard).filter f = rows.filter f := by
  induction rows with
  | nil => rfl
  | cons r rs ih =>
    cases hf : f r with
    | true => simp [hf, covers r hf, ih]
    | false => cases hg : guard r <;> simp [hg, hf, ih]

def index (f : Row → Bool) (site : Site) (covers : ∀ r, f r = true → guard r = true) :
    Candidate (model guard Site) (filterRead f) site := by
  refine ⟨.node (Access.seek site f) (fun i => Fin.elim0 i), ?_, rfl⟩
  intro db out h
  change out = (db.entries site).filter f at h
  exact ⟨db.rows, rfl, by rw [h, db.fresh, residual guard f covers]⟩

-- The same scan construction works under an arbitrary stack of filters.
def baseline (q : Term (source Row) ()) (site : Site) :
    Candidate (model guard Site) q site :=
  compile (m := model guard Site) (cover guard) q site

end Plans.Access
