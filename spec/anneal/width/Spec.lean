module
prelude
public import Trusted.MirSemantics

/-! Closed-interval membership for three signed 64-bit integers. -/

@[expose] public section
namespace Spec
open Trusted.MirAst Trusted.MirSemantics

def word (bits : BitVec 128) : Val := .scalar ⟨.i64, true, bits⟩

/-- Two's-complement interpretation, independent of the MIR comparison operator. -/
def signed (bits : BitVec 128) : Int :=
  if bits.toNat < 9223372036854775808 then Int.ofNat bits.toNat
  else Int.negSucc (18446744073709551616 - bits.toNat - 1)

def output (v lo hi : BitVec 128) : Val :=
  .bool (decide (signed lo ≤ signed v) && decide (signed v ≤ signed hi))

def correct (p : Program) (args : List Val) : Prop :=
  ∃ v lo hi : BitVec 128, args = [word v, word lo, word hi] ∧
    let entry := entryProgForBody p 0
    let ret := TerminalOut.returned ⟨output v lo hi, ⟨[]⟩⟩
    SatisfiesPost entry { args := args } (fun out => out = ret) ∧
      (¬ Diverges entry { args := args }) ∧ Behavior entry { args := args } ret

def covers (body : Body) : Prop :=
  ∀ v lo hi : BitVec 64, ValidEntryArgs body
    [word (BitVec.ofNat 128 v.toNat), word (BitVec.ofNat 128 lo.toNat),
               word (BitVec.ofNat 128 hi.toNat)]

def specs : Specs :=
  { safety := fun _ _ => True
    property := fun p => ∃ body, p.bodies = [body] ∧ covers body ∧
      ∀ args, ValidEntryArgs body args → correct p args }
end Spec
end
