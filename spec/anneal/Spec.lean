module
prelude
public import Trusted.MirSemantics

/-! Compaction watermark eligibility for all u64 inputs. -/

@[expose] public section
namespace Spec
open Trusted.MirAst Trusted.MirSemantics

/-- Anneal stores an unsigned word in a 128-bit slot. -/
def word (bits : BitVec 128) : Val := .scalar ⟨.i64, false, bits⟩

def output (a b : BitVec 128) : Val :=
  if a.toNat < b.toNat then .adtVal 1 (.tuple [.adtVal 0 (.tuple [word a, word b])])
  else .adtVal 0 (.tuple [.unit])

def correct (p : Program) (q : Query) : Prop :=
  ∃ a b : BitVec 128, q.args = [word a, word b] ∧
    let entry := entryProgForBody p 0
    let ret := TerminalOut.returned ⟨output a b, q.callerMem⟩
    SatisfiesPostV2 entry q (fun out => out = ret) ∧
      (¬ DivergesV2 entry q) ∧ BehaviorV2 entry q ret

def covers (body : Body) : Prop :=
  ∀ a b : BitVec 64, ValidEntryArgsV2 body
    { args := [word (BitVec.ofNat 128 a.toNat), word (BitVec.ofNat 128 b.toNat)] }

def specs : SpecsV2 :=
  { safety := fun _ _ => True
    property := fun p => ∃ body, p.bodies = [body] ∧ covers body ∧
      ∀ q, ValidEntryArgsV2 body q → correct p q }
end Spec
end
