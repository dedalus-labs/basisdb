module
prelude
public import Expected
import Anneal.MirWp.ProofErgonomics
import Init.RCases

/-! Relate the captured Rust enum to the three mathematical cases. -/
namespace Proof
open Trusted.MirAst Trusted.MirSemantics Anneal.MirWp

private def choose : Spec.Policy
  | .greater, _ => .separate
  | _, .greater => .extend
  | _, _ => .contained

private theorem classifies : Spec.classifies choose := by
  intro a b
  cases a <;> cases b <;> simp [choose]

private theorem order_arg {v : Val} (h : checkValV2 v .ordering = true) :
    ∃ a, v = .ordering a := by
  cases v with
  | ordering a => exact ⟨a, rfl⟩
  | boxPtr _ n | optionVal n => cases n <;> cases h
  | _ => cases h

private theorem covers : Spec.covers Captured.body_0 := by
  intro a b
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

private theorem result_of_run {p : Program} {q : Query} {st : State} {ret : TerminalOut}
    (init : initStateV2 p q = .ok st) (steps : RunsV2 p (fun o => o = ret) st) :
    SatisfiesPostV2 p q (fun o => o = ret) ∧ (¬ DivergesV2 p q) ∧ BehaviorV2 p q ret := by
  obtain ⟨_, exec⟩ := execProgV2_of_runsV2 init steps
  obtain ⟨_, beh, term, post⟩ := spec_and_behaviorV2_of_exec_eq exec
  exact ⟨post _ rfl, term, beh⟩

private abbrev ctx : BodyCtx := ⟨Captured.program, 0, Captured.body_0⟩

private theorem run {ty : EnumTy} (tag : Captured.ty_0 = .enum ty)
    (q : Query) (h : ValidEntryArgsV2 Captured.body_0 q) :
    Spec.correct Captured.program ty choose q := by
  have matched : checkArgsMatchV2 q.args [.ordering, .ordering] = true := h.2.1
  obtain ⟨x, y, args, hx, hy⟩ := checkArgsMatchV2_pair_inv matched
  obtain ⟨a, rfl⟩ := order_arg hx
  obtain ⟨b, rfl⟩ := order_arg hy
  unfold Captured.ty_0 at tag
  injection tag with tag
  subst ty
  rcases q with ⟨vs, cm⟩
  dsimp only at args
  subst vs
  have init := ctx.initStateV2_ok_frameV2 rfl rfl h
  refine ⟨a, b, rfl, ?_⟩
  apply result_of_run init
  cases a <;> cases b
  all_goals
    repeat' refine runsV2_step rfl ?_
    refine runsV2_done (evalStepV2_return_entry_ok h.1 rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl rfl) rfl

public theorem mir : ∃ f, Spec.implements Captured.program f ∧ Spec.classifies f :=
  ⟨choose, ⟨Captured.body_0, _, rfl, rfl, covers, run rfl⟩, classifies⟩

public theorem safe (f : Spec.Policy) (h : Spec.implements Captured.program f)
    (specs : SpecsV2) (id : DefId) (body : Body)
    (found : Trusted.MirSemantics.getElem? Captured.program.bodies id = some body) :
    BodyVerifiedWithCallSafetyV2 Captured.program id body specs := by
  obtain ⟨captured, _, bodies, _, _, total⟩ := h
  rw [bodies] at found
  cases id with
  | zero =>
    have same : captured = body := Option.some.inj found
    subst body
    have head : Captured.body_0 = captured := (List.cons.inj bodies).1
    subst captured
    refine ⟨rfl, rfl, fun q valid _ => ?_⟩
    obtain ⟨_, _, _, result⟩ := total q valid
    exact result.1.1
  | succ _ => cases found

end Proof
