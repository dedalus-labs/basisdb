module
prelude
public import Expected
import Anneal.MirWp.ProofErgonomics
import Init.RCases
import Anneal.InitLemmas

/-! Prove the exact result and termination on every path through check_watermark. -/

namespace Proof
open Trusted.MirAst Trusted.MirSemantics Anneal.MirWp
private abbrev ctx : BodyCtx := ⟨Captured.program, 0, Captured.body_0⟩

private theorem result_of_run {p : Program} {q : Query} {st : State} {ret : TerminalOut}
    (init : initStateV2 p q = .ok st) (steps : RunsV2 p (fun o => o = ret) st) :
    SatisfiesPostV2 p q (fun o => o = ret) ∧ (¬ DivergesV2 p q) ∧ BehaviorV2 p q ret := by
  obtain ⟨_, exec⟩ := execProgV2_of_runsV2 init steps
  obtain ⟨_, beh, term, post⟩ := spec_and_behaviorV2_of_exec_eq exec
  exact ⟨post _ rfl, term, beh⟩

private theorem lt (x y : BitVec 128)
    (hx : truncateBits .i64 x = x) (hy : truncateBits .i64 y = y) :
    decide (decodeScalar ⟨.i64, false, x⟩ < decodeScalar ⟨.i64, false, y⟩) =
      decide (x.toNat < y.toNat) := by
  rw [decodeScalar_unsigned, decodeScalar_unsigned, ← toNat_truncateBits, ← toNat_truncateBits, hx, hy]
  simp only [Anneal.InitLemmas.int_ofNat_lt_iff]

private def bad (a b : BitVec 128) := Val.adtVal 0 (.tuple [Spec.word a, Spec.word b])
private def err (a b : BitVec 128) := Val.adtVal 1 (.tuple [bad a b])

private theorem mkBad {a b : BitVec 128} {ls ls' : List LocalSlot} {m : MemoryState}
    (x : checkValV2 (Spec.word a) (.int .i64 false) = true)
    (y : checkValV2 (Spec.word b) (.int .i64 false) = true)
    (args : evalArgOperandsV2 Captured.body_0.locals ls m [.move ⟨9, []⟩, .move ⟨10, []⟩] =
      .ok ([(.int .i64 false, Spec.word a),(.int .i64 false, Spec.word b)], ls', m)) :
    evalRvalueV2 Captured.body_0.locals ls m Captured.ty_2
      (.aggregateAdtEnum Captured.ty_2 0 [.move ⟨9, []⟩, .move ⟨10, []⟩]) = .ok (bad a b, ls', m) := by
  change (match evalArgOperandsV2 Captured.body_0.locals ls m [.move ⟨9, []⟩, .move ⟨10, []⟩] with
    | .error e => Except.error e
    | .ok (vs, locals, mem) =>
      if !typedArgsMatchV2 vs [.int .i64 false,.int .i64 false] ||
          !checkValV2List (argValues vs) [.int .i64 false,.int .i64 false] then
        .error .unsupported
      else .ok (Val.adtVal 0 (.tuple (argValues vs)), locals, mem)) = _
  rw [args]
  change (if (!true || !(checkValV2 (Spec.word a) (.int .i64 false) && (checkValV2 (Spec.word b) (.int .i64 false) && true))) then
    Except.error FaultKind.unsupported else .ok (bad a b, ls', m)) = _
  rw [x,y]
  rfl

private theorem mkErr {a b : BitVec 128} {ls ls' : List LocalSlot} {m : MemoryState}
    (valid : checkValV2 (bad a b) Captured.ty_2 = true)
    (args : evalArgOperandsV2 Captured.body_0.locals ls m [.move ⟨8, []⟩] =
      .ok ([(Captured.ty_2, bad a b)], ls', m)) :
    evalRvalueV2 Captured.body_0.locals ls m Captured.ty_5
      (.aggregateAdtEnum Captured.ty_5 1 [.move ⟨8, []⟩]) = .ok (err a b, ls', m) := by
  change (match evalArgOperandsV2 Captured.body_0.locals ls m [.move ⟨8, []⟩] with
    | .error e => Except.error e
    | .ok (vs, locals, mem) =>
      if !typedArgsMatchV2 vs [Captured.ty_2] ||
          !checkValV2List (argValues vs) [Captured.ty_2] then
        .error .unsupported
      else .ok (Val.adtVal 1 (.tuple (argValues vs)), locals, mem)) = _
  rw [args]
  change (if (!true || !(checkValV2 (bad a b) Captured.ty_2 && true)) then
    Except.error FaultKind.unsupported else .ok (err a b, ls', m)) = _
  rw [valid]
  rfl

set_option maxHeartbeats 4500000 in
set_option maxRecDepth 4096 in
private theorem run (q : Query) (h : ValidEntryArgsV2 Captured.body_0 q) :
    Spec.correct Captured.program q := by
  have matched : checkArgsMatchV2 q.args [.int .i64 false, .int .i64 false] = true := h.2.1
  let ⟨x, y, eq0, xOk, yOk⟩ := checkArgsMatchV2_pair_inv matched
  let ⟨a, eq1, ha⟩ := checkValV2_int_iff.mp xOk
  let ⟨b, eq2, hb⟩ := checkValV2_int_iff.mp yOk
  rw [eq1, eq2] at eq0
  rcases q with ⟨args, cm⟩
  dsimp only at eq0
  subst args
  have init := ctx.initStateV2_ok_frameV2 rfl rfl h
  refine ⟨a, b, rfl, ?_⟩
  apply result_of_run init
  have xok : checkValV2 (Spec.word a) (.int .i64 false) = true := checkValV2_int_iff.mpr ⟨a, rfl, ha⟩
  have yok : checkValV2 (Spec.word b) (.int .i64 false) = true := checkValV2_int_iff.mpr ⟨b, rfl, hb⟩
  have good : checkValV2 (bad a b) Captured.ty_2 = true := by
    change (checkValV2 (Spec.word a) (.int .i64 false) && (checkValV2 (Spec.word b) (.int .i64 false) && true)) = true
    rw [xok, yok]
    rfl
  have good2 : checkValV2 (err a b) Captured.ty_5 = true := by
    change (checkValV2 (bad a b) Captured.ty_2 && true) = true
    rw [good]
    rfl
  repeat' first
    | refine runsV2_step rfl ?_
    | refine runsV2_step (evalStepV2_assign_local rfl rfl rfl rfl rfl
        (writePlaceDestV2_immediate_ok (checkValV2_int_iff.mpr ⟨_, rfl, by assumption⟩)
          rfl rfl)) ?_
    | refine runsV2_step (evalStepV2_assign_local rfl rfl rfl rfl (mkBad xok yok rfl) (writePlaceDestV2_immediate_ok good rfl rfl)) ?_
    | refine runsV2_step (evalStepV2_assign_local rfl rfl rfl rfl (mkErr good rfl) (writePlaceDestV2_immediate_ok good2 rfl rfl)) ?_
    | refine runsV2_switchInt_bool rfl rfl rfl rfl rfl rfl ?_ ?_ <;> intro
  all_goals
    refine runsV2_done (evalStepV2_return_entry_ok h.1 rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl) ?_
    simp_all only [Spec.output, lt _ _ ha hb, decide_eq_true_eq, decide_eq_false_iff_not] <;> rfl

private theorem covers : Spec.covers Captured.body_0 := by
  intro a b
  refine ⟨rfl, ?_, rfl, rfl, rfl⟩
  have ok (n : BitVec 64) : checkValV2 (Spec.word (BitVec.ofNat 128 n.toNat)) (.int .i64 false) = true :=
    checkValV2_int_iff.mpr ⟨_, rfl, truncateBits_i64_ofNat_lt n.isLt⟩
  change (checkValV2 (Spec.word (BitVec.ofNat 128 a.toNat)) (.int .i64 false) &&
    (checkValV2 (Spec.word (BitVec.ofNat 128 b.toNat)) (.int .i64 false) && true)) = true
  rw [ok, ok]
  rfl

/-- The capture has exactly one selected body. Its execution also discharges safety. -/
public theorem verify : Expected.claim := by
  refine ⟨rfl, rfl, rfl, rfl, rfl, rfl, ?_, Captured.body_0, rfl, covers, run⟩
  intro id body found
  -- The only body in this unit is the ordering predicate.
  cases id with
  | zero =>
    have same : Captured.body_0 = body := Option.some.inj found
    subst body
    refine ⟨found, rfl, fun q valid _ => ?_⟩
    obtain ⟨_, _, result⟩ := run q valid
    exact result.2.1.1
  | succ _ => cases found
end Proof
