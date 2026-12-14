/-
Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
SPDX-License-Identifier: MIT
-/
import Plans.Core

/- A constructive expressiveness test. The source language is CM2. The
target has a recursive working row, a lookup by program counter, and
three projections over that row. All projections are finite Core terms. -/
namespace Plans.Recursion

structure Row where
  pc : Nat
  x : Nat
  y : Nat
  deriving Repr, DecidableEq

inductive Instruction where
  | inc (second : Bool)
  | dec (second : Bool) (jump : Nat)

def step (program : List Instruction) (r : Row) : Option Row :=
  match program[r.pc]? with
  | none => none
  | some (.inc false) => some {r with pc := r.pc + 1, x := r.x + 1}
  | some (.inc true) => some {r with pc := r.pc + 1, y := r.y + 1}
  | some (.dec false j) =>
    if r.x = 0 then some {r with pc := r.pc + 1} else some {r with pc := j, x := r.x - 1}
  | some (.dec true j) =>
    if r.y = 0 then some {r with pc := r.pc + 1} else some {r with pc := j, y := r.y - 1}

inductive Op where
  | pc | x | y | lit (n : Nat) | succ | pred | ifZero

def scalar : Signature Unit where
  Op := fun _ => Op
  inputs := fun op => match op with
    | .succ | .pred => [()]
    | .ifZero => [(), (), ()]
    | _ => []

abbrev Expr := Term scalar ()

def eval : Algebra scalar (fun _ => Row → Nat) := fun op =>
  match (op : Op) with
  | .pc => fun _ r => r.pc
  | .x => fun _ r => r.x
  | .y => fun _ r => r.y
  | .lit n => fun _ _ => n
  | .succ => fun a r => a ⟨0, by simp [scalar]⟩ r + 1
  | .pred => fun a r => a ⟨0, by simp [scalar]⟩ r - 1
  | .ifZero => fun a r =>
    if a ⟨0, by simp [scalar]⟩ r = 0 then a ⟨1, by simp [scalar]⟩ r
    else a ⟨2, by simp [scalar]⟩ r

def pc : Expr := .node Op.pc (fun i => Fin.elim0 i)
def x : Expr := .node Op.x (fun i => Fin.elim0 i)
def y : Expr := .node Op.y (fun i => Fin.elim0 i)
def lit (n : Nat) : Expr := .node (Op.lit n) (fun i => Fin.elim0 i)
def inc (a : Expr) : Expr := .node Op.succ (fun _ => a)
def pred (a : Expr) : Expr := .node Op.pred (fun _ => a)
def branch (a b c : Expr) : Expr :=
  .node Op.ifZero (fun i => match i.val with | 0 => a | 1 => b | _ => c)

abbrev Projection := Expr × Expr × Expr

def project (p : Projection) (r : Row) : Row :=
  ⟨fold eval p.1 r, fold eval p.2.1 r, fold eval p.2.2 r⟩

def encode : Instruction → Projection
  | .inc false => (inc pc, inc x, y)
  | .inc true => (inc pc, x, inc y)
  | .dec false j => (branch x (inc pc) (lit j), pred x, y)
  | .dec true j => (branch y (inc pc) (lit j), x, pred y)

def lookup (blocks : List Projection) (r : Row) : Option Row :=
  blocks[r.pc]?.map (fun b => project b r)

theorem simulate (p : List Instruction) (r : Row) :
    lookup (p.map encode) r = step p r := by
  simp only [lookup, List.getElem?_map, step]
  cases h : p[r.pc]? with
  | none => rfl
  | some op =>
    cases op with
    | inc second => cases second <;> rfl
    | dec second j =>
      cases second <;>
        simp [encode, project, fold, eval, branch, inc, pc, x, y, lit, pred, scalar] <;>
        split <;> simp_all

-- Observe a finite prefix without assuming termination or silently truncating a result.
inductive Progress where
  | running (r : Row)
  | halted (r : Row)
  deriving Repr, DecidableEq

def observe (next : Row → Option Row) : Nat → Row → Progress
  | 0, r => .running r
  | n + 1, r =>
    match next r with
    | none => .halted r
    | some s => observe next n s

theorem everyPrefix (p : List Instruction) (r : Row) (n : Nat) :
    observe (lookup (p.map encode)) n r = observe (step p) n r := by
  rw [show lookup (p.map encode) = step p from funext (simulate p)]

end Plans.Recursion
