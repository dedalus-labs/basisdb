/-
Composite primary keys with text components in one fixed table.
Model the UTF-8 bytes after the row prefix in basisdb-sql/src/kv/keys.rs.
The input includes arbitrary bytes, including NUL. An explicit left
inverse would be equivalent to the cancellation lemma below.

This is a specification proof. It assumes atomic, ordered application of
committed writes, and assumes the Rust encoder implements this encoding.
-/
import Std
namespace SqlKeys

abbrev Bytes := List UInt8
abbrev Key := List Bytes

def part : Bytes → Bytes
  | [] => [0,1]
  | b :: bs => if b = 0 then 0 :: 255 :: part bs else b :: part bs

def encode : Key → Bytes
  | [] => []
  | b :: bs => 2 :: (part b ++ encode bs)

-- Equal prefixes have exactly the same payload and leave the same suffix.
theorem cancel (a b x y : Bytes) (h : part a ++ x = part b ++ y) :
    a = b ∧ x = y := by
  induction a generalizing b with
  | nil =>
    cases b with
    | nil => simpa [part] using h
    | cons b bs =>
      by_cases hb : b = 0
      · simp [part, hb] at h
      · simp [part, hb, Ne.symm hb] at h
  | cons a as ih =>
    cases b with
    | nil =>
      by_cases ha : a = 0 <;> simp [part, ha] at h
    | cons b bs =>
      by_cases ha : a = 0 <;> by_cases hb : b = 0 <;>
        simp [part, ha, hb] at h
      · obtain ⟨rfl,rfl⟩ := ih bs h
        simp [ha,hb]
      · exact (hb h.1.symm).elim
      · obtain ⟨rfl,rfl⟩ := ih bs h.2
        simp [h.1]

theorem injective (a b : Key) (h : encode a = encode b) : a = b := by
  induction a generalizing b with
  | nil => cases b <;> simp_all [encode]
  | cons a as ih =>
    cases b with
    | nil => simp [encode] at h
    | cons b bs =>
      simp only [encode, List.cons.injEq, true_and] at h
      obtain ⟨rfl, rest⟩ := cancel _ _ _ _ h
      rw [ih bs rest]

-- A seek on the first n text columns reads exactly the keys whose first
-- n components match. An arbitrary suffix of bytes cannot split a column.
theorem encodedPrefix (p k : Key) :
    (∃ tail : Bytes, encode k = encode p ++ tail) ↔
    (∃ rest : Key, k = p ++ rest) := by
  induction p generalizing k with
  | nil =>
    simp [encode]
  | cons a ps ih =>
    cases k with
    | nil => simp [encode]
    | cons b ks =>
      constructor
      · rintro ⟨tail, h⟩
        simp only [encode, List.cons_append, List.append_assoc,
          List.cons.injEq, true_and] at h
        obtain ⟨rfl, rest⟩ := cancel _ _ _ _ h
        obtain ⟨suffix, eq⟩ := (ih ks).mp ⟨tail, rest⟩
        exact ⟨suffix, by simp [eq]⟩
      · rintro ⟨suffix, h⟩
        simp only [List.cons_append, List.cons.injEq] at h
        obtain ⟨rfl, eq⟩ := h
        obtain ⟨tail, rest⟩ := (ih ks).mpr ⟨suffix, eq⟩
        exact ⟨tail, by simp [encode,rest]⟩

#print axioms encodedPrefix

/- A successful insert or delete sets membership. A rejected batch or a
rollback publishes no edits. The SQL oracle uses structural equality of
the ordered columns. KV compares bytes. -/
structure Edit where
  key : Key
  present : Bool

abbrev Relation := Key → Bool
abbrev Store := Bytes → Bool

def sql (r : Relation) (w : Edit) : Relation :=
  fun k => if k = w.key then w.present else r k

def kv (s : Store) (w : Edit) : Store :=
  fun bytes => if bytes = encode w.key then w.present else s bytes

def Refines (r : Relation) (s : Store) : Prop :=
  ∀ k, s (encode k) = r k

theorem preserves (r : Relation) (s : Store) (h : Refines r s) (w : Edit) :
    Refines (sql r w) (kv s w) := by
  intro k
  by_cases same : k = w.key
  · simp [sql, kv, same]
  · have diff : encode k ≠ encode w.key := fun eq => same (injective _ _ eq)
    simp [sql, kv, same, diff, h k]

theorem history (r : Relation) (s : Store) (h : Refines r s) (writes : List Edit) :
    Refines (writes.foldl sql r) (writes.foldl kv s) := by
  induction writes generalizing r s with
  | nil => exact h
  | cons w ws ih => exact ih _ _ (preserves r s h w)

theorem from_empty (writes : List Edit) :
    Refines (writes.foldl sql (fun _ => false)) (writes.foldl kv (fun _ => false)) :=
  history _ _ (fun _ => rfl) writes

#print axioms from_empty
end SqlKeys
