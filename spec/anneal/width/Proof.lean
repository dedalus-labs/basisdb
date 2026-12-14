module
prelude
public import Expected
import Anneal.MirWp.Execution
import Init.RCases

namespace Proof
open Trusted.MirAst Trusted.MirSemantics Anneal.MirWp

private noncomputable abbrev p := entryProgForBody Captured.program 0

/-- A checked assignment to an immediate local advances one MIR statement. -/
private theorem assign {b i : Nat} {ls ls' ll : List LocalSlot} {block : BasicBlock}
    {dst : Nat} {rv : Rvalue} {t : MirTy} {x : Val} {slot : Option Val}
    (hb : Trusted.MirSemantics.getElem? Captured.body_0.basicBlocks b = some block)
    (hs : Trusted.MirSemantics.getElem? block.statements i = some (.assign ⟨dst, []⟩ rv))
    (ht : Trusted.MirSemantics.getElem? Captured.body_0.locals dst = some t)
    (hr : evalRvalue Captured.body_0.locals ls entryMemory t rv = .ok (x, ll, entryMemory))
    (hx : checkVal x t = true)
    (hl : Trusted.MirSemantics.getElem? ll dst = some (.immediate slot))
    (hw : setElem? ll dst (.immediate (some x)) = some ls') :
    evalStep p 0 (mkState b i ls) = .step (mkState b (i + 1) ls') := by
  unfold evalStep mkState
  dsimp only
  rw [show activeFrameBody p
      { defId := 0, blockIdx := b, stmtIdx := i, locals := ls } =
      some Captured.body_0 from rfl]
  dsimp only
  rw [hb]
  dsimp only
  rw [hs]
  dsimp only
  unfold evalStatement
  dsimp only
  rw [ht]
  dsimp only
  rw [hr]
  dsimp only
  unfold writePlace
  rw [hx]
  rw [ite_bool_false (rfl : (!true) = false)]
  rw [hl]
  dsimp only
  rw [hw]
  rfl

/-- Relate the interpreter to the signed integer in the independent specification. -/
private theorem signed_eq (v : BitVec 128) (hv : truncateBits .i64 v = v) :
    decodeScalar ⟨.i64, true, v⟩ = Spec.signed v := by
  have bound : v.toNat < intWidthModulus .i64 := by
    have eq := toNat_truncateBits .i64 v
    rw [hv] at eq
    exact eq.symm ▸ Nat.mod_lt v.toNat (intWidth_modulus_pos .i64)
  unfold Spec.signed
  split
  · exact decodeScalar_signed_of_lt_half (by assumption)
  · exact decodeScalar_signed_of_ge_half (by exact Nat.le_of_not_gt (by assumption)) bound

/-- Signed ≤ on MIR scalars agrees with ≤ on mathematical integers. -/
private theorem le {ls l' ll : List LocalSlot} {left right : Operand}
    {x y : BitVec 128}
    (vx : truncateBits .i64 x = x) (vy : truncateBits .i64 y = y)
    (hx : evalPrimitiveOperand Captured.body_0.locals ls entryMemory left =
      .ok (Spec.word x, l', entryMemory))
    (hy : evalPrimitiveOperand Captured.body_0.locals l' entryMemory right =
      .ok (Spec.word y, ll, entryMemory)) :
    evalRvalue Captured.body_0.locals ls entryMemory .bool (.binaryOp .le left right) =
      .ok (.bool (decide (Spec.signed x ≤ Spec.signed y)), ll, entryMemory) := by
  unfold evalRvalue
  dsimp only
  rw [hx]
  dsimp only
  rw [hy]
  dsimp only
  unfold Spec.word
  rw [(evalBinOp_cmp_eq .i64 true x y).2.2.2.1]
  dsimp only
  rw [signed_eq x vx, signed_eq y vy]

/-- No 64-bit input triple is excluded by the entry predicate. -/
private theorem covers : Spec.covers Captured.body_0 := by
  intro a b c
  have ok (n : BitVec 64) : checkVal (Spec.word (BitVec.ofNat 128 n.toNat)) (.int .i64 true) = true :=
    checkVal_int_iff.mpr ⟨_, rfl, truncateBits_i64_ofNat_lt n.isLt⟩
  change (checkVal _ (.int .i64 true) && (checkVal _ (.int .i64 true) &&
    (checkVal _ (.int .i64 true) && true))) = true
  rw [ok, ok, ok]
  rfl

/-- First comparison, before the short circuit. -/
private theorem cmp1 (v lo hi : BitVec 128)
    (hv : truncateBits .i64 v = v) (hlo : truncateBits .i64 lo = lo) :
  let a := LocalSlot.immediate (some (Spec.word v))
  let b := LocalSlot.immediate (some (Spec.word lo))
  let c := LocalSlot.immediate (some (Spec.word hi))
  let u := LocalSlot.immediate none
  let d := LocalSlot.dead
  let loOk := decide (Spec.signed lo ≤ Spec.signed v)
  ∀ k : Bool, loOk = k → evalStep p 0 (mkState 0 5 [u, a, b, c, u, b, a, d, d]) =
      .step (mkState 0 6 [u, a, b, c, .immediate (some (.bool k)), u, u, d, d]) := by
  intro a b c u d loOk k hk
  have ev : evalRvalue Captured.body_0.locals [u, a, b, c, u, b, a, d, d] entryMemory .bool
        (.binaryOp .le (.move ⟨5, []⟩) (.move ⟨6, []⟩)) =
        .ok (.bool loOk, [u, a, b, c, u, u, u, d, d], entryMemory) :=
      le (x := lo) (y := v) (l' := [u, a, b, c, u, u, a, d, d]) hlo hv rfl rfl
  rw [hk] at ev
  exact assign (b := 0) (i := 5) (dst := 4) (t := .bool) (x := .bool k)
      (rv := .binaryOp .le (.move ⟨5, []⟩) (.move ⟨6, []⟩))
      rfl rfl rfl ev (checkVal_bool_iff.mpr ⟨k, rfl⟩) rfl rfl

/-- Second comparison, reached only if the first succeeded. -/
private theorem cmp2 (v lo hi : BitVec 128)
    (hv : truncateBits .i64 v = v) (hhi : truncateBits .i64 hi = hi) :
  let a := LocalSlot.immediate (some (Spec.word v))
  let b := LocalSlot.immediate (some (Spec.word lo))
  let c := LocalSlot.immediate (some (Spec.word hi))
  let u := LocalSlot.immediate none
  let d := LocalSlot.dead
  let hiOk := decide (Spec.signed v ≤ Spec.signed hi)
  ∀ k : Bool, hiOk = k → evalStep p 0 (mkState 1 6 [u, a, b, c, u, d, d, a, c]) =
      .step (mkState 1 7 [.immediate (some (.bool k)), a, b, c, u, d, d, u, u]) := by
  intro a b c u d hiOk k hk
  have ev : evalRvalue Captured.body_0.locals [u, a, b, c, u, d, d, a, c] entryMemory .bool
        (.binaryOp .le (.move ⟨7, []⟩) (.move ⟨8, []⟩)) =
        .ok (.bool hiOk, [u, a, b, c, u, d, d, u, u], entryMemory) :=
      le (x := v) (y := hi) (l' := [u, a, b, c, u, d, d, u, c]) hv hhi rfl rfl
  rw [hk] at ev
  exact assign (b := 1) (i := 6) (dst := 0) (t := .bool) (x := .bool k)
      (rv := .binaryOp .le (.move ⟨7, []⟩) (.move ⟨8, []⟩))
      rfl rfl rfl ev (checkVal_bool_iff.mpr ⟨k, rfl⟩) rfl rfl

-- Keep execution symbolic. Unfolding it during unification would try
-- to normalize 64-bit arithmetic before the branch facts are available.
attribute [local irreducible] execOutcomeState

/-- Follow both control-flow paths, retaining the exact returned boolean. -/
private theorem finish (v lo hi : BitVec 128) (l upper : Bool)
    (xOk : checkVal (Spec.word v) (.int .i64 true) = true)
    (zOk : checkVal (Spec.word hi) (.int .i64 true) = true) :
  let a := LocalSlot.immediate (some (Spec.word v))
  let b := LocalSlot.immediate (some (Spec.word lo))
  let c := LocalSlot.immediate (some (Spec.word hi))
  let u := LocalSlot.immediate none
  let d := LocalSlot.dead
  evalStep p 0 (mkState 0 5 [u, a, b, c, u, b, a, d, d]) =
    .step (mkState 0 6 [u, a, b, c, .immediate (some (.bool l)), u, u, d, d]) →
  evalStep p 0 (mkState 1 6 [u, a, b, c, u, d, d, a, c]) =
    .step (mkState 1 7 [.immediate (some (.bool upper)), a, b, c, u, d, d, u, u]) →
  execOutcomeState p (fun out => out = TerminalOut.returned ⟨.bool (l && upper), ⟨[]⟩⟩)
    (fun _ => False) 19 (mkState 0 5 [u, a, b, c, u, b, a, d, d]) := by
  intro a b c u d lowerStep upperStep
  refine stepV1_exec_step lowerStep ?_
  cases l with
  | false =>
    repeat' refine stepV1_exec_step rfl ?_
    refine stepV1_exec_done rfl rfl
  | true =>
    refine stepV1_exec_step (s' := mkState 1 0 [u, a, b, c, u, u, u, d, d]) rfl ?_
    refine stepV1_exec_step (s' := mkState 1 1 [u, a, b, c, u, u, d, d, d]) rfl ?_
    refine stepV1_exec_step (s' := mkState 1 2 [u, a, b, c, u, d, d, d, d]) rfl ?_
    refine stepV1_exec_step (s' := mkState 1 3 [u, a, b, c, u, d, d, u, d]) rfl ?_
    refine stepV1_exec_step (s' := mkState 1 4 [u, a, b, c, u, d, d, a, d])
      (assign (b := 1) (i := 3) rfl rfl rfl rfl xOk rfl rfl) ?_
    refine stepV1_exec_step (s' := mkState 1 5 [u, a, b, c, u, d, d, a, u]) rfl ?_
    refine stepV1_exec_step (s' := mkState 1 6 [u, a, b, c, u, d, d, a, c])
      (assign (b := 1) (i := 5) rfl rfl rfl rfl zOk rfl rfl) ?_
    refine stepV1_exec_step upperStep ?_
    repeat' refine stepV1_exec_step rfl ?_
    refine stepV1_exec_done rfl rfl

/-- All valid executions terminate with the specified return value. -/
private theorem run (args : List Val) (h : ValidEntryArgs Captured.body_0 args) :
    Spec.correct Captured.program args := by
  have matched : checkArgsMatch args [.int .i64 true, .int .i64 true, .int .i64 true] = true := h
  obtain ⟨x, rest, rfl, xOk, restOk⟩ := checkArgsMatch_cons_iff.mp matched
  obtain ⟨y, rest, rfl, yOk, restOk⟩ := checkArgsMatch_cons_iff.mp restOk
  obtain ⟨z, rest, rfl, zOk, restOk⟩ := checkArgsMatch_cons_iff.mp restOk
  obtain rfl := checkArgsMatch_nil_iff.mp restOk
  obtain ⟨v, rfl, hv⟩ := checkVal_int_iff.mp xOk
  obtain ⟨lo, rfl, hlo⟩ := checkVal_int_iff.mp yOk
  obtain ⟨hi, rfl, hhi⟩ := checkVal_int_iff.mp zOk
  refine ⟨v, lo, hi, rfl, ?_⟩
  let prog := entryProgForBody Captured.program 0
  let q : Query := { args := [Spec.word v, Spec.word lo, Spec.word hi] }
  let ret := TerminalOut.returned ⟨Spec.output v lo hi, ⟨[]⟩⟩
  suffices execution : execProg prog 24 q (fun o => o = ret) by
    obtain ⟨_, beh, term, post⟩ := spec_and_behavior_of_wp_eq (wpProg_of_execProg execution)
    exact ⟨post _ rfl, term, beh⟩
  have init := initState_eq_ok (p := prog) (body := Captured.body_0) (args := q.args) rfl rfl h
  unfold execProg
  rw [show initState prog q = _ from init]
  let a := LocalSlot.immediate (some (Spec.word v))
  let b := LocalSlot.immediate (some (Spec.word lo))
  let c := LocalSlot.immediate (some (Spec.word hi))
  let u := LocalSlot.immediate none
  let d := LocalSlot.dead
  let loOk := decide (Spec.signed lo ≤ Spec.signed v)
  let hiOk := decide (Spec.signed v ≤ Spec.signed hi)

  change execState p 24 (mkState 0 0 [u, a, b, c, d, d, d, d, d]) (fun o => o = ret)
  refine stepV1_exec_step (s' := mkState 0 1 [u, a, b, c, u, d, d, d, d]) rfl ?_
  refine stepV1_exec_step (s' := mkState 0 2 [u, a, b, c, u, u, d, d, d]) rfl ?_
  refine stepV1_exec_step (s' := mkState 0 3 [u, a, b, c, u, b, d, d, d])
    (assign (b := 0) (i := 2) rfl rfl rfl rfl yOk rfl rfl) ?_
  refine stepV1_exec_step (s' := mkState 0 4 [u, a, b, c, u, b, u, d, d]) rfl ?_
  refine stepV1_exec_step (s' := mkState 0 5 [u, a, b, c, u, b, a, d, d])
    (assign (b := 0) (i := 4) rfl rfl rfl rfl xOk rfl rfl) ?_
  exact finish v lo hi loOk hiOk xOk zOk
    (cmp1 v lo hi hv hlo loOk (Eq.refl loOk))
    (cmp2 v lo hi hv hhi hiOk (Eq.refl hiOk))

public theorem verify : Expected.claim := by
  refine ⟨rfl, rfl, rfl, rfl, rfl, rfl, ?_, Captured.body_0, rfl, covers, run⟩
  intro id body found
  cases id with
  | zero =>
    have same : Captured.body_0 = body := Option.some.inj found
    subst body
    refine ⟨found, rfl, fun args valid _ => ?_⟩
    obtain ⟨_, _, _, _, result⟩ := run args valid
    exact result.1.1
  | succ _ => cases found
end Proof
