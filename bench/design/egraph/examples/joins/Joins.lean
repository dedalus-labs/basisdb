/-
Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
SPDX-License-Identifier: MIT

Fix one complete output assignment. Each input contributes its multiplicity
on the slots it binds. Two aliases are compatible if their shared slots
are non-null on the assignment. Independent inputs are always compatible.
-/
import Std
namespace Joins

inductive Plan (α : Type) where
  | read (alias : α)
  | join (left right : Plan α)

variable {α : Type}

def leaves : Plan α → List α
  | .read a => [a]
  | .join l r => leaves l ++ leaves r

variable (weight : α → Nat) (compatible : α → α → Prop)

open Classical in
noncomputable def count : Plan α → Nat
  | .read a => weight a
  | .join l r =>
    if ∀ a ∈ leaves l, ∀ b ∈ leaves r, compatible a b
    then count l * count r else 0

-- Every pair of aliases meets at exactly one split.
open Classical in
theorem factor (p : Plan α) :
    count weight compatible p =
      if (leaves p).Pairwise compatible then ((leaves p).map weight).prod else 0 := by
  induction p with
  | read => simp [leaves, count]
  | join l r hl hr =>
    simp only [count, hl, hr, leaves, List.pairwise_append, List.map_append, List.prod_append]
    by_cases hl' : (leaves l).Pairwise compatible <;>
      by_cases hr' : (leaves r).Pairwise compatible <;> simp [hl', hr']

theorem product {xs ys : List Nat} (h : xs.Perm ys) : xs.prod = ys.prod := by
  induction h with
  | nil => rfl
  | cons _ _ ih => simp [ih]
  | swap => simp [Nat.mul_left_comm]
  | trans _ _ ih₁ ih₂ => exact ih₁.trans ih₂

-- Neither the choice of splits nor the estimates enter the statement.
theorem preserve (sym : ∀ {a b}, compatible a b → compatible b a)
    (p q : Plan α) (same : (leaves p).Perm (leaves q)) :
    count weight compatible p = count weight compatible q := by
  have equiv : (leaves p).Pairwise compatible ↔ (leaves q).Pairwise compatible :=
    same.pairwise_iff sym
  rw [factor, factor]
  by_cases h : (leaves p).Pairwise compatible
  · rw [if_pos h, if_pos (equiv.mp h)]
    exact product (same.map weight)
  · rw [if_neg h, if_neg (mt equiv.mpr h)]

#print axioms preserve
end Joins
