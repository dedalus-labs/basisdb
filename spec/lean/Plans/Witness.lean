/-
Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
SPDX-License-Identifier: MIT
-/
import Plans.Relations

/- An independent server evaluates one statement covering every ordered
pair of lists of length zero through two over a nullable three-value domain. -/
namespace Witness
open Plans.Relations
abbrev Row := Option Nat

def lists : List (List Row) :=
  let domain : List Row := [none, some 0, some 1]
  [[]] ++ domain.map (fun x => [x]) ++ domain.flatMap fun x => domain.map fun y => [x,y]

def literal (x : Row) := x.elim "NULL" toString

def data := String.intercalate "," (lists.mapIdx fun i xs =>
  s!"({i},ARRAY[{String.intercalate "," (xs.map literal)}]::integer[])")

def query :=
  "WITH inputs(id, v) AS (VALUES " ++ data ++ ")
   SELECT a.id,b.id,
     (SELECT count(*) FROM unnest(a.v) t(x) LEFT JOIN unnest(b.v) u(y) ON x=y),
     (SELECT count(*) FROM unnest(a.v) t(x) FULL JOIN unnest(b.v) u(y) ON x=y),
     (SELECT count(*) FROM unnest(a.v) t(x) WHERE x IN (SELECT unnest(b.v))),
     (SELECT count(*) FROM unnest(a.v) t(x) WHERE x NOT IN (SELECT unnest(b.v))),
     (SELECT count(*) FROM unnest(a.v) t(x) WHERE NOT EXISTS
       (SELECT 1 FROM unnest(b.v) u(y) WHERE x=y)),
     (SELECT count(*) FROM (SELECT unnest(a.v) EXCEPT ALL SELECT unnest(b.v)) z),
     (SELECT count(*) FROM (SELECT unnest(a.v) INTERSECT ALL SELECT unnest(b.v)) z),
     (SELECT count(*) FROM (SELECT unnest(a.v) UNION SELECT unnest(b.v)) z)
   FROM inputs a CROSS JOIN inputs b ORDER BY a.id,b.id"

def expected :=
  let lines := lists.mapIdx fun i a => lists.mapIdx fun j b =>
    let matching := fun (x : Row) => keep (equal x) b
    let mark := fun (x : Row) => anyTruth (b.map (equal x))
    let (common, rest) := partition a b
    let counts := [i,j,(leftApply a matching).length,(full a b equal).length,
      (keep mark a).length,(keep (fun x => (mark x).map Bool.not) a).length,
      (a.filter fun x => (matching x).isEmpty).length,rest.length,common.length,
      (a ++ b).eraseDups.length]
    String.intercalate "|" (counts.map toString)
  String.intercalate "\n" lines.flatten

#guard lists.length == 13
end Witness
