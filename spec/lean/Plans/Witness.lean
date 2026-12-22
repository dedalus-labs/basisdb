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

-- The same inputs through VALUES expose the witness to a row engine
-- without requiring array support. A typed empty seed fixes the column type.
def relation (xs : List Row) :=
  let cells := "(0,false)" :: xs.map (fun x => s!"({literal x},true)")
  s!"SELECT v FROM (VALUES {String.intercalate "," cells}) t(v,present) WHERE present"

def pairs := (lists.mapIdx fun i xs => lists.mapIdx fun j ys =>
  let a := relation xs
  let b := relation ys
  s!"SELECT {i},{j},
    (SELECT count(*) FROM ({a}) l LEFT JOIN ({b}) r ON l.v=r.v),
    (SELECT count(*) FROM ({a}) l FULL JOIN ({b}) r ON l.v=r.v),
    (SELECT count(*) FROM ({a}) l WHERE l.v IN ({b})),
    (SELECT count(*) FROM ({a}) l WHERE l.v NOT IN ({b})),
    (SELECT count(*) FROM ({a}) l WHERE NOT EXISTS (SELECT 1 FROM ({b}) r WHERE l.v=r.v)),
    (SELECT count(*) FROM ({a} EXCEPT ALL {b}) z),
    (SELECT count(*) FROM ({a} INTERSECT ALL {b}) z),
    (SELECT count(*) FROM ({a} UNION {b}) z)").flatten

#guard lists.length == 13
end Witness
