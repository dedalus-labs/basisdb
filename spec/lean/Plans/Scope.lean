/-
Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
SPDX-License-Identifier: MIT
-/
import Plans.Relations

/- Explicit scope and row shape. A slot may itself be a product or a
collection. The right port of a dependent join receives one extra slot. -/
namespace Plans.Scope
open Relations

inductive Shape where
  | unit | number | truth
  | optional (a : Shape)
  | pair (a b : Shape)
  | rows (a : Shape)
  deriving DecidableEq

def Value : Shape → Type
  | .unit => Unit
  | .number => Nat
  | .truth => Truth
  | .optional a => Option (Value a)
  | .pair a b => Value a × Value b
  | .rows a => List (Value a)

-- The first component describes the environment, the second the output.
abbrev Port := Shape × Shape

inductive Op : Port → Type where
  | input (g : Shape) : Op (g, g)
  | literal (g a : Shape) (value : Value a) : Op (g, a)
  | first (g a b : Shape) : Op (g, a)
  | second (g a b : Shape) : Op (g, b)
  | add (g : Shape) : Op (g, .number)
  | single (g a : Shape) : Op (g, .rows a)
  | project (g a b : Shape) : Op (g, .rows b)
  | select (g a : Shape) : Op (g, .rows a)
  | apply (g a b : Shape) : Op (g, .rows (.pair a b))
  | outer (g a b : Shape) : Op (g, .rows (.pair a (.optional b)))

def ports : {p : Port} → Op p → List Port
  | _, .input _ | _, .literal .. => []
  | _, .first g a b | _, .second g a b => [(g,.pair a b)]
  | _, .add g => [(g,.number),(g,.number)]
  | _, .single g a => [(g,a)]
  | _, .project g a b => [(g,.rows a),(.pair g a,b)]
  | _, .select g a => [(g,.rows a),(.pair g a,.truth)]
  | _, .apply g a b | _, .outer g a b => [(g,.rows a),(.pair g a,.rows b)]

def lang : Signature Port := ⟨Op, ports⟩
abbrev Meaning (p : Port) := Value p.1 → Value p.2
abbrev Code (g a : Shape) := Term lang (g, a)

def interpret : {p : Port} → (op : Op p) → Ports (ports op) Meaning → Meaning p
  | _, .input _, _ => id
  | _, .literal _ _ x, _ => fun _ => x
  | _, .first .., k => fun e => (k ⟨0, by simp [ports]⟩ e).1
  | _, .second .., k => fun e => (k ⟨0, by simp [ports]⟩ e).2
  | _, .add _, k => fun e => Nat.add (k ⟨0, by simp [ports]⟩ e) (k ⟨1, by simp [ports]⟩ e)
  | _, .single .., k => fun e => [k ⟨0, by simp [ports]⟩ e]
  | _, .project .., k => fun e =>
    (k ⟨0, by simp [ports]⟩ e).map fun x => k ⟨1, by simp [ports]⟩ (e,x)
  | _, .select .., k => fun e =>
    keep (fun x => k ⟨1, by simp [ports]⟩ (e,x)) (k ⟨0, by simp [ports]⟩ e)
  | _, .apply .., k => fun e =>
    applyRows (k ⟨0, by simp [ports]⟩ e) fun x => k ⟨1, by simp [ports]⟩ (e,x)
  | _, .outer .., k => fun e =>
    leftApply (k ⟨0, by simp [ports]⟩ e) fun x => k ⟨1, by simp [ports]⟩ (e,x)

def run {g a} (q : Code g a) : Value g → Value a := fold (L := lang) (D := Meaning) interpret q

def one {s : Port} (x : Term lang s) : Ports [s] (Term lang) := by
  intro i
  match i with
  | ⟨0,_⟩ => exact x

def both {s t : Port} (x : Term lang s) (y : Term lang t) :
    Ports [s,t] (Term lang) := by
  intro i
  match i with
  | ⟨0,_⟩ => exact x
  | ⟨1,_⟩ => exact y

-- SELECT i, j FROM input(i) CROSS JOIN LATERAL (SELECT i+1 AS j) t
def lateral (xs : List Nat) : Code .unit (.rows (.pair .number .number)) :=
  let g := Shape.pair .unit .number
  let src : Code .unit (.rows .number) :=
    .node (Op.literal .unit (.rows .number) xs) (fun i => Fin.elim0 i)
  let e : Code g g := .node (Op.input g) (fun i => Fin.elim0 i)
  let i : Code g .number := .node (Op.second g .unit .number) (one e)
  let unitValue : Code g .number := .node (Op.literal g .number (1 : Nat)) (fun i => Fin.elim0 i)
  let add : Code g .number := .node (Op.add g) (both i unitValue)
  let sub : Code g (.rows .number) := .node (Op.single g .number) (one add)
  .node (Op.apply .unit .number .number) (both src sub)

theorem correlated (xs : List Nat) :
    run (lateral xs) () = applyRows xs (fun x => [x+1]) := by rfl

end Plans.Scope
