/-
Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
SPDX-License-Identifier: MIT
-/
import Plans
import Plans.Witness

open Plans Plans.Relations

-- Indices and scans must implement the same query at the requested site.
section
open Plans.Access
def positive (x : Nat) := decide (x > 0)
def large (x : Nat) := decide (x > 10)
def query := filterRead large
def seed := baseline positive query true
def seek : Candidate (model positive Bool) query true :=
  index positive large true (by intro r h; simp [positive, large] at *; omega)

def price (p : Term (target Nat Bool) ()) : Nat :=
  match p with
  | .node op _ => match (op : Access Nat Bool) with
    | .seek _ _ => 1
    | _ => 2

#guard price (choose (fun x => price x.code) seed []).code == 2
#guard price (choose (fun x => price x.code) seed [seek]).code == 1

-- A query accepting zero cannot depend on this partial index.
example : ¬ (∀ x, true = true → positive x = true) := by
  intro h
  have := h 0 rfl
  contradiction
-- An independent scope and a different placement are distinct types.
#check_failure (seed : Candidate (model positive Bool) query false)
#check_failure (Scope.lateral [] :
  Scope.Code (.pair .unit .number) (.rows (.pair .number .number)))
end

-- An ON predicate and a filter after null extension are distinguishable.
def onRows := leftApply [1,2] fun x => keep (fun y => some (x == y && y > 1)) [1]
def whereRows := keep (fun p : Nat × Option Nat => p.2.map (· > 1))
  (leftApply [1,2] fun x => keep (fun y => some (x == y)) [1])
#guard onRows.length == 2 && whereRows.isEmpty
#guard (anyTruth [none, some false]) == none
#guard (anyTruth [none, some true]) == some true
#guard (anyTruth []) == some false
#guard (full [1,1] [1,2] (fun x y => some (x == y))).length == 3

-- A failed command discards its writes but retains an allocated sequence value.
def failAfterWrite : Action (Nat × Nat) String Nat :=
  fun (s,n) => (.error "23505", (s+1,n+1))
#guard (atomic failAfterWrite (10,2)).2 == (10,3)
#guard (iterate (fun xs => xs) 1 [] [1]) == .pending [1] [1]
#guard Recursion.observe (Recursion.lookup ([.inc false, .dec false 0].map Recursion.encode))
  10 ⟨0,0,0⟩ == .running ⟨0,0,0⟩

def numbers (xs : List Nat) := String.intercalate "\n" (xs.map toString)

def marks (v : Option Nat) (xs : List (Option Nat)) : String :=
  match (anyTruth (xs.map (equal v))).map Bool.not with
  | some true => "t"
  | some false => "f"
  | none => "NULL"

def recursiveRows : String :=
  match iterate (fun xs => (xs.filter (· < 5)).map (· + 1)) 5 [] [1] with
  | .complete rows => numbers rows
  | .pending _ _ => "incomplete"

def casesToRun : List (String × String) :=
  let pre := "WITH a(i) AS (VALUES (1),(2)), b(i) AS (VALUES (1)) "
  let operands := "(VALUES (1),(1),(2)) "
  let rhs := " (VALUES (1),(3)) ORDER BY 1"
  let (common, rest) := partition [1,1,2] [1,3]
  [ (pre ++ "SELECT count(*) FROM a LEFT JOIN b ON a.i=b.i AND b.i>1", toString onRows.length),
    (pre ++ "SELECT count(*) FROM a LEFT JOIN b ON a.i=b.i WHERE b.i>1", toString whereRows.length),
    ("SELECT count(*) FROM (VALUES(1),(1)) a(i) FULL JOIN (VALUES(1),(2)) b(i) USING(i)",
      toString (full [1,1] [1,2] (fun x y => some (x == y))).length),
    ("SELECT 2 NOT IN (1,NULL)", marks (some 2) [some 1,none]),
    ("SELECT 1 NOT IN (1,NULL)", marks (some 1) [some 1,none]),
    ("SELECT NULL::int NOT IN (SELECT 1 WHERE false)", marks none []),
    ("SELECT x.j FROM generate_series(1,3) a(i) CROSS JOIN LATERAL (SELECT i+1) x(j) ORDER BY i",
      numbers ((Scope.run (Scope.lateral [1,2,3]) () : List (Nat × Nat)).map Prod.snd)),
    (operands ++ "INTERSECT ALL" ++ rhs, numbers common),
    (operands ++ "EXCEPT ALL" ++ rhs, numbers rest),
    (operands ++ "UNION ALL" ++ rhs, numbers (([1,1,2] ++ [1,3]).mergeSort)),
    (operands ++ "UNION" ++ rhs, numbers (([1,1,2] ++ [1,3]).eraseDups.mergeSort)),
    ("SELECT count(*) FROM (VALUES(NULL),(NULL),(1)) a(i) GROUP BY i ORDER BY i NULLS FIRST",
      numbers ((groups id [none,none,some 1]).map (fun g => g.2.length))),
    ("SELECT sum(i) OVER (ORDER BY i ROWS 1 PRECEDING) FROM generate_series(1,4) a(i) ORDER BY i",
      numbers ((window [1,2,3,4] (fun i xs => (xs.take (i+1)).drop (i-1)) List.sum).map Prod.snd)),
    ("WITH RECURSIVE t(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM t WHERE i<5)
      SELECT i FROM t ORDER BY i", recursiveRows),
    ("SELECT i FROM (VALUES(4),(1),(3),(2)) t(i) ORDER BY i DESC LIMIT 2 OFFSET 1",
      numbers ((([4,1,3,2].mergeSort).reverse.drop 1).take 2)) ]

def check (sql : String) (result : Except String String) : IO Unit := do
  let p ← IO.Process.output {
    cmd := "psql"
    args := #["-XqAtw", "-P", "null=NULL", "-v", "ON_ERROR_STOP=off",
      "-c", sql, "-c", "\\echo :SQLSTATE"] }
  let expected := match result with
    | .ok rows => rows ++ "\n00000\n"
    | .error code => code ++ "\n"
  unless p.exitCode == 0 && p.stdout == expected do
    throw <| IO.userError s!"{sql}\nexpected {expected.quote}, got {p.stdout.quote}\n{p.stderr}"

def main (args : List String) : IO Unit := do
  if args == ["--pairs"] then
    let expected := Witness.expected.splitOn "\n"
    unless expected.length == Witness.pairs.length do
      throw <| IO.userError "Incomplete witness"
    for sql in Witness.pairs, row in expected do
      check sql (.ok row)
    IO.println s!"Matched {expected.length} pairs across eight counts."
    return
  unless args.isEmpty do throw <| IO.userError "Usage: checkPlans [--pairs]"
  for (sql, rows) in casesToRun do
    check sql (.ok rows)
  check "SELECT (VALUES (1),(2))" ((scalar [1,2]).map (fun v => toString v))
  check Witness.query (.ok Witness.expected)
  IO.println <| s!"PostgreSQL matched {casesToRun.length + 1} cases and " ++
    s!"{Witness.lists.length ^ 2} input pairs across eight counts."

#print axioms Plans.deterministic
#print axioms Plans.unique
#print axioms Plans.lower
#print axioms Plans.compile
#print axioms Plans.reuse
#print axioms Plans.minimum
#print axioms Plans.resume
#print axioms Plans.more
#print axioms Plans.stop
#print axioms Plans.Access.index
#print axioms Plans.Recursion.everyPrefix
#print axioms Plans.Scope.correlated
#print axioms Plans.Relations.independent
#print axioms Plans.Relations.push
#print axioms Plans.Relations.associate
#print axioms Plans.Relations.restore
